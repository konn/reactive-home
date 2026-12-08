# Reactive Home Architecture

`Home.Reactive.App` composes the MQTT input clock with a 500 ms Rhine heartbeat.
The MQTT stage parses ESPresense and Sesame events and tracks configured MQTT
switch states. Resampling buffers carry pending device events and the latest
switch snapshot into the heartbeat stage, which drives expiry, autolock, room
unlock rules, and scheduled switches. Mackerel reporting runs concurrently with
this network; see [Mackerel reporting](#mackerel-reporting) and
[Diagnostic logging](#diagnostic-logging) for their cost contracts, which matter
on the Raspberry Pi target.

An optional SwitchBot sensor network runs alongside this MQTT network on its own
finite-scan Rhine clock. It starts even while the broker is connecting. Its
named readings and expiring snapshots feed independent local Hometrics REST and
optional MQTT relay workers. Each sensor may select its Hometrics device name
and measurement fields without changing its Rhine identity or readings; see
[SwitchBot sensors](switchbot.md) for the full
contract. MQTT relay is enabled per sensor with `mqtt_topic`. `host` is required
only when MQTT inputs or at least one sensor relay are enabled; `port` defaults
to 1883. A sensor-only configuration without relays does not initialize
an MQTT client. MQTT clients can also start with no subscriptions when used only
for relaying sensor data.

## Room Unlock and Dismissal

`Home.Reactive.Unlock` starts in `Waiting`. When the configured room stays empty
for `unlock.delay` with no approach detected, it can qualify as `Vacant` only if
every configured `unlock.dismiss` switch is off or absent. A switch such as
`do-not-disturb` therefore prevents new vacancy qualification while it is on.
When the last active dismissal switch turns off, both timers restart: auto-unlock
first rechecks room absence for `espresense.rooms.<unlock.room>.timeout`, then
requires a fresh `unlock.delay` of continuous vacancy with no approach or
dismissal. With a three-minute room timeout and a 30-second unlock delay, the
earliest new qualification is three minutes and 30 seconds after DND turns off.
Room presence returning during the delay restarts that delay. A later room
expiry can therefore postpone qualification further.

This recheck is local to auto-unlock. ESPresense snapshots and device `lastSeen`
timestamps remain actual observations; an empty snapshot during the recheck
cannot qualify a vacancy. `UnlockFeedback.rechecking` reports this interval,
`occupied` continues to report observed room presence, and `duration` counts
only eligible vacancy after the recheck. The app supplies the configured room
timeout to `unlockFeedbackS`/`unlockEventS`; an unknown unlock room is a startup
error. An off or absent switch at startup does not itself trigger a recheck.
Repeated off messages do not restart either timer, and with multiple dismissal
switches the reset occurs only when all are off or absent.

Once qualified, vacancy survives dismissal switches turning on. Clearing the
last active switch revokes that qualification before processing an approach on
the same heartbeat and starts the fresh timers above. Otherwise, room presence
without an approach moves `Vacant` to `ReadyForUnlock`; losing that presence
returns to `Vacant` without requiring another delay. An approach in either state,
with all optional `unlock.confirm` conditions satisfied, emits one `Unlock`
regardless of dismissal switches and moves to `Occupied`.
Further approaches cannot unlock again until a new vacancy qualifies, which
still requires dismissal switches to be off. These rules apply only to room
unlock: Sesame `autolock_dismiss` continues to suppress both timer start and
firing.

`unlock.approach` remains an OR of sensor/device distance checks. `unlock.confirm`
is an optional list of additional AND conditions with `sensor`, `device`,
`distance`, and `max_age`. Names and IDs reference the existing ESPresense
configuration, and startup validation rejects unknown references before any
automation starts. Distances and durations must be finite and positive. Each
confirmation uses the latest per-sensor distance (not the room moving average),
with an inclusive distance threshold and observation age in `[0, max_age)`;
missing observations fail the check. Heartbeats never refresh observation times.
The sensor snapshot's own timeout may expire an observation sooner than `max_age`.
Omitting `confirm` or setting it to `[]` restores the previous behavior in both
TOML and JSON. There are no sensor-specific names or thresholds in the algorithm.

An unconfirmed approach preserves qualification (`ReadyForUnlock` with room
presence, otherwise `Vacant`), so later confirmation can unlock on a heartbeat
while an approach is still present. Confirmation alone cannot unlock, and the
raw approach still prevents qualifying a new vacancy. Dismissal release continues
to revoke qualification even while waiting for confirmation. `UnlockFeedback`
reports the raw `near` flag and the independent `confirmed` flag (true for an
empty list). Configuration changes require a service restart.

## Mackerel Reporting

`Home.Reactive.Metrics.Mackerel` holds the configuration surface and the HTTP
details; `Home.Reactive.App.reportMackerelMetrics` owns the reporting thread.
The MQTT stage enqueues metrics on an unbounded `TQueue`, and the reporter
flushes and posts the whole queue on each pass.

Two properties of this path are load contracts, not implementation details,
because the production target is a Raspberry Pi 3B+ whose power budget is tight
enough that CPU shows up as under-voltage throttling:

- **One shared HTTP manager.** `mackerelOptions` sets the manager from
  `Network.HTTP.Client.TLS.getGlobalManager`. `wreq`'s `defaults` leaves the
  manager unset, which makes every request build its own; and because
  `tlsManagerSettings` carries no connection context, every new connection then
  re-reads and re-parses the whole system certificate store before the TLS
  handshake. Measured on the Pi, posting with `defaults` cost about two thirds
  of the process's total CPU. Any new outbound HTTP must share a manager the
  same way.
- **`mackerel.interval` governs the posting rate**, defaulting to
  `defaultMackerelInterval` (30 s) and clamped below by
  `minimumMackerelInterval` (1 s), because the duration codec accepts zero and
  a zero delay between passes would spin. Mackerel stores service metrics at
  one-minute resolution, so a shorter interval buys no detail and only repeats
  the round trip.

Failure handling is bounded on both axes. `postMackerelBatch` makes at most
`mackerelMaxAttempts` attempts with jittered backoff and then drops the batch,
so an outage cannot pin the reporter on a stale batch while the queue grows.
Consecutive failures are logged on the first failure and then every
`mackerelFailureLogEvery` batches, with a single recovery line afterwards.
`renderMackerelError` renders the failure in one line and never includes the
`Request`: `show` on an `HttpException` prints the request headers, which carry
the API key, so the old behaviour wrote the credential into the system log on
every failure. The configured key is also scrubbed from the rendered text in
case a transport error quotes a header back.

## Diagnostic Logging

`logLevel` selects the minimum level for `Home.Reactive.App.display`, defaulting
to `Info`. `Info` is expected to be quiet in steady state: a successful metric
post logs at `Debug`, not `Info`.

The heartbeat ticks twice a second, so anything it logs unconditionally is
written tens of thousands of times a day. Per-tick diagnostics of state that
usually does not change — the MQTT switch snapshot and the unlock feedback —
are routed through `Home.Reactive.Utils.changesS`, which passes a value only on
the first tick and whenever it differs from the previous tick. New heartbeat
diagnostics should follow that pattern rather than logging on every tick.

Output goes to stdout, which on the deployment target means journald and,
through it, `/var/log/syslog` as well, both on the USB SSD. Log volume is
therefore disk writes on the power-constrained bus, not just disk space.

## Scheduled MQTT Switches

`Home.Reactive.MQTT.MqttDevices` accepts optional `switches` and
`scheduled_switches` table arrays. A scheduled switch has `name`, `topic`,
`interval`, and `on_duration` fields. `Home.Reactive.Duration` supplies the shared
duration codec; ESPresense re-exports its previous duration API. Scheduled switch
decoding requires finite positive durations with `on_duration < interval`.

`Home.Reactive.ScheduledSwitch` separates heartbeat-driven state transitions
from MQTT publishing. Each configured switch has its own timer. The first tick
announces OFF; the first ON is due one interval after clock initialization.
Subsequent activations stay on that interval cadence, and the OFF deadline is
measured from publication completion, so waiting for the broker cannot shorten
the ON duration. A publishing callback supplies the completion timestamp; pure
timer tests use the tick timestamp instead. Late ticks skip missed
activations rather than replaying them. If OFF is processed after another
activation was due, the next ON waits for the next future cadence boundary.
Schedules reset with the process and use the existing heartbeat's time base and
500 ms resolution. Durations or OFF gaps shorter than the heartbeat resolution
can be stretched or cause an activation to be skipped.

Transitions publish UTF-8 `true` or `false` to the configured topic, at QoS 1
with retention enabled, using the existing reconnecting MQTT effect. The
heartbeat runs independently of incoming MQTT messages. Scheduled topics are
included in subscriptions, allowing an application with only scheduled switches
to start. These subscriptions set `noLocal = False` so the application receives
its own announcements. The MQTT snapshot treats scheduled topics as ordinary
boolean switches, allowing their names in dismissal conditions; other
subscriptions retain their existing no-local behavior.

Publication runs in the heartbeat stage like the existing autolock commands.
Broker unavailability can delay publication and heartbeat processing; the timers
do not provide a delivery deadline while disconnected. A broker rejection raises
`ScheduledSwitchPublishError` rather than being treated as a successful state
announcement. Retained states describe
the last published value and are reset to OFF when the scheduler starts again.
