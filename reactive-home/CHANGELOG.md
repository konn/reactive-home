# Changelog for `reactive-home`

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to the
[Haskell Package Versioning Policy](https://pvp.haskell.org/).

## Unreleased

- Post Mackerel metrics through one shared HTTP manager
  (`Network.HTTP.Client.TLS.getGlobalManager`) instead of `wreq`'s `defaults`,
  which built a manager — and re-parsed the whole system certificate store —
  for every request. On the Raspberry Pi 3B+ target this accounted for about
  two thirds of the process's CPU time.
- Add `mackerel.interval`, defaulting to 30 s, in place of the fixed 1.5 s
  posting rate. Mackerel stores service metrics at one-minute resolution, so
  the old rate repeated the round trip forty times per stored point. The
  configured value is clamped to at least 1 s, since the duration codec accepts
  zero and a zero delay would spin.
- Stop writing the Mackerel API key to the log. A failed post used to `show`
  the whole `HttpException`, including the request headers that carry the key,
  across some thirty lines; failures now render in one line without the
  request, with the configured key scrubbed.
- Bound Mackerel failure handling: at most three attempts per batch before it
  is dropped, instead of retrying one batch forever while the queue grows, and
  repeated failures are logged periodically rather than per attempt. Log a
  single line on recovery.
- Log a successful metric post at `Debug` rather than `Info`, so `Info` stays
  quiet in steady state.
- Report the MQTT switch snapshot and the unlock feedback only when they
  change, via the new `Home.Reactive.Utils.changesS`. The 500 ms heartbeat used
  to log both unconditionally, which was most of the application's log volume.
- Add optional `unlock.confirm` sensor/device distance and freshness conditions,
  configurable in TOML with an empty list restoring approach-only auto-unlock.
  Preserve qualified vacancy while waiting for confirmation and report the
  confirmation result in unlock feedback.

## 0.1.0.0 - YYYY-MM-DD
