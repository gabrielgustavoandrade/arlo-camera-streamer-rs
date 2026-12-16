# ADR 0012 — Arm modes over the admin API, and manual wakes held for a set length

- **Status:** accepted
- **Date:** 2026-12-16
- **Deciders:** Gabriel
- **Supersedes:** —
- **Superseded by:** —

## Context

The web viewer needs the Arlo app's Arm Away / Arm Home / Standby switch,
and only this daemon may hold an Arlo session (a second login breaks it).

A manual wake went through the motion debouncer, so the session ended
`debounce_secs` (60 s) after the last wake. The viewer counts down five
minutes and repeats the wake only while its video is on screen, so a
locked phone or a closed page ended the session after about a minute.

## Decision

- A new port, `ModeControl`, implemented in `streamer-infra-arlo` and
  served as `GET`/`POST /admin/mode`. Writes use arlo-rs
  `set_mode_by_name`; the read of `automation/v3/activeMode` is ours. The
  location is the one listing the first served camera's gateway
  (`parent_id`, the camera itself when self-hosted).
- One change at a time, 5 s apart, 20 s bound; one retry on a stale
  revision.
- A session started by a wake is held `manual_live_secs` (300) from the
  attach, never past `max_continuous_live`. A wake during a running motion
  session still only refreshes its debounce.

## Consequences

- Positive: the session lasts what the viewer says it does.
- Negative: a woken camera streams the full five minutes even if nobody
  watches, unless `idle` is called. This costs battery. MQTT wakes behave
  the same.
- Risk: the mode endpoints follow arlo-rs and pyaarlo's payload shapes;
  they have not run against this account yet (see `docs/VALIDATION.md`
  once they have).
- Only one location is switched.

## Alternatives considered

- Keeping the session alive from the sidecar: the daemon would still end
  it on any missed request.
- A mode method on `AdminControl`: it would force camera orchestration and
  account-wide Arlo calls into one port.
