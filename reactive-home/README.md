# reactive-home

## SwitchBot BLE sensors and Hometrics

Hub 2, CO₂センサー (Meter Pro CO2), and 防水温湿度計 (Indoor/Outdoor Meter)
can supply temperature, humidity, CO₂, battery percentage and Hub 2 light level
where available. On Raspberry Pi/Linux, run `cabal run switchbot-scan-bluez` to
discover their stable device IDs without pairing. On macOS/SimpleBLE, use
`cabal run switchbot-scan`. Use [switchbot.example.toml](switchbot.example.toml) as a
starting point:

```toml
[hometrics]
endpoint = "http://localhost:8080/temperatures"

[switchbot]
[switchbot.sensors]
room = "AA:BB:CC:DD:EE:01"
co2 = "AA:BB:CC:DD:EE:02"
outdoor = "AA:BB:CC:DD:EE:03"
```

Run `cabal run reactive-home -- --config reactive-home/switchbot.example.toml`
after replacing the example IDs. The Hometrics endpoint is a configurable full
URL, including its port and path; no cloud credentials are needed in
reactive-home. The local Hometrics server must be running. **CO₂ requires the
updated Hometrics server and Worker**; an older server silently ignores CO₂ in
mixed requests.

The Linux build selects BlueZ automatically and does **not** require SimpleBLE.
It needs a running system D-Bus/BlueZ service and a powered BLE adapter. Set
`adapter = "hci0"` under `[switchbot]` to select one explicitly. Other platforms
use SimpleBLE. To select SimpleBLE on Linux, build/run with `-fsimpleble`.

BlueZ discovery stays open across sampling windows. If discovery repeatedly fails
for 60 seconds, reactive-home power-cycles the selected adapter, with at least
five minutes between attempts. This briefly disconnects other BLE devices on
that adapter, including Sesame, which reconnects through its existing supervisor.
Set `bluez_recovery = false` under `[switchbot]` to disable adapter resets. Missing
sensor advertisements and manually switched-off adapters never trigger a reset.
Look for `SwitchBot scanner unhealthy`, `SwitchBot scanner recovery`, and
`SwitchBot scanner healthy again` in the service log. SimpleBLE retains its
normal scan retries without BlueZ adapter resets.

BlueZ can also stall silently while reporting that discovery is active. After
60 seconds with no advertising activity, reactive-home renews its discovery
session without resetting the adapter, including when `bluez_recovery = false`.
The log says `SwitchBot discovery silent for 60 seconds; renewing discovery session`.
`SwitchBot scanner healthy again` is logged only when fresh sensor readings resume.

Each sensor can choose its **Hometrics device name and measurement fields**:

```toml
[switchbot]
[switchbot.sensors]
hub2 = { id = "AA:BB:CC:DD:EE:01", hometrics_name = "living-room", hometrics_fields = ["temperature", "humidity"] }
co2 = { id = "AA:BB:CC:DD:EE:02", hometrics_name = "living-room", hometrics_fields = ["co2"] }
outdoor = { id = "AA:BB:CC:DD:EE:03", hometrics_name = "garden", hometrics_fields = ["temperature"] }
```

Here Hub 2 supplies living-room temperature/humidity, and the CO₂ sensor supplies
living-room CO₂. Names can be shared when selected fields do not overlap.
Omitting `hometrics_name` uses the configuration key; omitting `hometrics_fields`
sends all available temperature, humidity and CO₂ readings. Set
`hometrics_fields = []` to disable Hometrics
for that sensor. Rhine and MQTT still receive the complete sensor readings.
The supported field names are `temperature`, `humidity`, and `co2`.

Scanning defaults to a five-second window, reporting to once a minute and
freshness to two minutes. Override `scan_window`, `report_interval` or
`stale_after` under `[switchbot]`. Destination workers retain the latest pending
reading per sensor and retry failures without blocking scanning. Expired pending
readings are discarded. This is current-state sampling, not a durable history
queue.

Enable MQTT relaying **per sensor** by replacing its ID string with an inline
table containing `id` and `mqtt_topic`. Put the shared broker `host` and optional
`port` before any table headers:

```toml
host = "localhost"
port = 1883

[hometrics]
endpoint = "http://localhost:8080/temperatures"

[switchbot]
[switchbot.sensors]
hub2 = "AA:BB:CC:DD:EE:01"
co2 = { id = "AA:BB:CC:DD:EE:02", mqtt_topic = "switchbot/co2/state" }
outdoor = { id = "AA:BB:CC:DD:EE:03", mqtt_topic = "garden/climate" }
```

This sends all three sensors to Hometrics and relays only `co2` and `outdoor`
to their exact MQTT topics. Omitting `mqtt_topic` disables MQTT delivery for
that sensor; the plain ID string remains the shortest form. Add the same
`hometrics_name = "...", hometrics_fields = [...]` options alongside `mqtt_topic`
to combine both destinations. JSON messages
include observation timestamps and use QoS 1 without retention. Remove
`[hometrics]` to disable Hometrics delivery. BLE with Hometrics alone needs no
MQTT broker.

For custom reactive processing, compose `Home.Reactive.SwitchBot.switchBotS`
with your Rhine signal functions. It yields newly observed named samples and a
snapshot that expires inactive sensors, even on empty scan ticks. See the
[sensor architecture](../ARCHITECTURES/switchbot.md) for APIs and wire formats.

## Configuration

`clientId` is optional. When omitted, `reactive-home` asks the MQTT broker to
assign a unique client identifier, which avoids client-id takeover conflicts if a
previous interrupted process is still disconnecting or reconnecting. Set
`clientId = "..."` only when a stable MQTT client identity is required.

### Logging

`logLevel` is one of `Debug`, `Info`, `Warning` and `Error`, and defaults to
`Info`. Keep `Info` on constrained hosts: it is quiet in steady state, whereas
`Debug` reports every MQTT message and every ESPresense delta.

Output goes to stdout. Under a systemd unit that means journald, and on a
typical Debian or Ubuntu host rsyslog then copies the same lines into
`/var/log/syslog`, so each line is written to disk twice. If the host logs to
the same storage it is powered from — a Raspberry Pi with a bus-powered USB SSD,
say — cap the journal before log volume turns into current draw:

```
# /etc/systemd/journald.conf
SystemMaxUse=200M
```

### Mackerel metrics

```toml
[mackerel]
service = "Home"
apiKey = "..."
interval = "30s"
```

`interval` is how often queued metrics are posted, defaulting to 30 s and never
shorter than 1 s. Mackerel stores service metrics at one-minute resolution, so a
shorter interval buys no detail and only repeats the HTTPS round trip — which is
not free on a Raspberry Pi. A batch that cannot be delivered after three
attempts is dropped, and the metrics queued since then go out on the next pass.

### Auto-unlock confirmation

`unlock.approach` retains its existing OR semantics. Optional `unlock.confirm`
conditions must **all** hold at the same heartbeat as an approach before a
qualified return can unlock. They reference the existing `espresense.sensors`
names and `espresense.devices` IDs; no sensor name or distance is hard-coded.
For example, add this line inside the existing `[unlock]` table:

```toml
confirm = [{ sensor = "bedroom", device = "watch:", distance = 5.8, max_age = "5s" }]
```

With an existing entrance approach threshold of 5 m, this requires entrance
distance ≤ 5 m **and** bedroom distance ≤ 5.8 m. Change `distance` to tune the
confirmation threshold. Set `confirm = []` or remove the `confirm` setting to
restore entrance-only operation. This does not remove the sensor or change room
presence detection. `[[unlock.confirm]]` table arrays are also supported; remove
all of those tables when disabling confirmation instead of mixing both forms.

`max_age` is the maximum age of the confirmation observation: it must be strictly
younger than this duration. Missing, expired, or future-dated observations cannot
confirm an unlock. Both distance and duration must be finite and positive.
Unknown confirmation sensor names or device IDs are rejected at startup.
The check uses the latest per-sensor distance, like `approach`, independently of
the moving average used for room presence.

When an approach arrives before confirmation, the qualified vacancy is preserved
and reevaluated on each 500 ms heartbeat. Confirmation alone cannot unlock; an
approach must still be present. The debug `ESP feedback` log includes `confirmed`
alongside the existing `near` and `status` fields. No confirmations means
`confirmed = True` and preserves the existing behavior.

Configuration is read at startup. After editing `~/.config/reactive-home.toml`
on the service host, run `systemctl --user restart reactive-home.service`.
Restarting starts the unlock state in `Waiting`, so a new vacancy must qualify
before the next automatic unlock.

### Scheduled MQTT switches

Declare recurring switches under `mqtt.scheduled_switches`:

```toml
[mqtt]

[[mqtt.scheduled_switches]]
name = "Homepod Bump"
topic = "delay/homepod-bump/state"
interval = "5m"
on_duration = "10s"
```

Each switch publishes `false` when its scheduler starts, then `true` after the
first `interval` and `false` after `on_duration`. Activations repeat every
`interval`, measured from scheduler startup: this example turns on at 5, 10,
15, ... minutes, for 10 seconds each time. Multiple switches run independently.
Both states are retained MQTT messages published at QoS 1, so new subscribers
receive the latest state. Scheduled switches also appear by `name` in the MQTT
switch snapshot and can be used in unlock/autolock dismissal conditions.

Durations accept the existing `ms`, `s`, `m`, `h`, and `d` suffixes (or bare
seconds). Both durations must be finite and positive, and `on_duration` must be
shorter than `interval`. Scheduling uses the app's 500 ms heartbeat and does not
require incoming MQTT traffic or any other configured devices. Deadlines are
handled on the first heartbeat at or after they expire. A delayed activation
still gets its full on duration after publishing completes; missed activations
are skipped without replaying a burst of old pulses. Durations or OFF gaps
shorter than 500 ms can be stretched or skip activations. Restarting the app
resets the schedule.

## Copyright

(c) Hiromi ISHII 2026- present
