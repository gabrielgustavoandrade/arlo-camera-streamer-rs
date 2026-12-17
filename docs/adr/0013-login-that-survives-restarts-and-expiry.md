# ADR 0013 — A login that survives restarts and expiry

- **Status:** accepted
- **Date:** 2026-12-17
- **Deciders:** Gabriel
- **Supersedes:** —
- **Superseded by:** —

## Context

Arlo ended the session every two to three hours (2026-12-17). The daemon
logged in only at boot, so a call failed with 401 / 2015, the container
restarted the daemon, and the motion event or wake behind the call was
lost.

The login after a restart should skip the one-time code: arlo-rs keeps the
paired device id and cookies in the session cache. Of six restarts, two
did and four cost the owner a code by e-mail. The one thing Arlo sees that
changed between processes is the User-Agent (with the client hints and the
TLS fingerprint derived from it): the daemon left it unset and arlo-rs
0.3.4 then picks one of three at random. That Arlo ties the trust to it is
an inference from this, not proven.

## Decision

- **Identity file** (`identity_path`, by default `identity.json` beside
  the session cache, 0600, replaced atomically): the User-Agent and the
  device id. Written once and kept. The device id of an existing session
  cache wins, since its cookies belong to it. `user_agent` overrides the
  stored value and sticks.
- **One shared `ArloSession`** for all adapters, in place of the client.
  A call Arlo refuses because the session is gone waits for one login and
  is sent once more. Calls refused together share that login, which runs
  to its end even when the caller gives up.
- **Refresh ahead of time**, `session_refresh_mins` (90) after the last
  login, sooner if Arlo announces an earlier end, never within 30 minutes.
  Only while no camera is live or activating.
- **The same client is kept**, so the event bus finds the new token at its
  next connection. The login is made of arlo-rs's public steps: its
  `authenticate*` returns early while the token works, and logs the phrase
  the container restarts on when it does not.
- **Limits:** no on-demand login within 5 minutes of the last one; the
  persisted login back-off applies; only Arlo's own "unknown browser"
  leads to a code, not an outage or a block; a scheduled refresh that cost
  a code is the last one until Arlo recognises the browser again.
- **When the login fails** the call returns Arlo's refusal, so the
  container's restart still works as the last resort.

## Consequences

- Positive: an expiry delays a wake by one login instead of losing it.
- Positive: if the inference holds, one code at most after the upgrade,
  and then none while Arlo keeps trusting the browser.
- Negative: while a login runs, all other Arlo calls wait for it.
- Risk: an activation is given up after 50 s (ADR 0011). A login that has
  to wait long for a mailed code can exceed that; the login still
  completes, the wake does not.
- Risk: the User-Agent ages. After an arlo-rs upgrade it still says Chrome
  153 until `user_agent` is set, which may cost one code.
- arlo-rs writes cookies to disk only in login steps: one that Arlo sets
  in between is kept in memory and stored at the next login.
- Before an on-demand login the dead token is dropped with arlo-rs's
  `logout`, its only public way. That sends `DELETE .../smart/devices/logout`
  with our device id, so it is done only once `session/v3` has said the
  token is dead, and Arlo should refuse it. One exception: if Arlo refuses
  a scheduled login with a 401 because a token came with the password, the
  token is logged out although it may still work.
- Tested against a local fake only, not yet against Arlo.

## Alternatives considered

- Restarting the daemon faster: the event that met the 401 is still lost.
- A new client per login: the event bus lives in the client and would
  keep the old token.
- Pinning the rest of arlo-rs's browser profile (viewport, WebGL): it has
  no setting for it, and its HTTP transport does not send it.
