# Changelog

All notable changes to `arlo-camera-streamer-rs` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- `GET` / `POST /admin/mode`: read and switch the Arlo mode (`armAway`,
  `armHome`, `standby`) of the cameras' location (ADR 0012).
- `cooldown.manual_live_secs` (default 300).
- The Arlo session is renewed without a restart: on demand when Arlo
  refuses a call, which is then repeated, and ahead of time while no
  camera is in use (`arlo.session_refresh_mins`, default 90, 0 = off)
  (ADR 0013).
- `arlo.identity_path` and `arlo.user_agent`. These, the session cache
  path and the refresh interval can also be set with `ARLO_IDENTITY_PATH`,
  `ARLO_USER_AGENT`, `ARLO_SESSION_CACHE_PATH` and
  `ARLO_SESSION_REFRESH_MINS`.

### Fixed
- The daemon presented one of three browsers at random at each start, and
  Arlo often asked for a new one-time code. It now keeps one, in
  `identity.json` beside the session cache. The first start after the
  upgrade may ask for one more code.

### Changed
- A session started by `wake` is held for `manual_live_secs` instead of
  ending `debounce_secs` after the last wake.

## [0.3.0] - 2026-10-24

The GPU encoder on Intel's free driver, an idle stream cheap enough to
leave Frigate attached to every camera (three of them: about 0.22 core
on the GPU encoder, against about 2 cores in 0.2), Home Assistant over
MQTT, a video doorbell's ring as a trigger, and the watch-along relay
bound to Arlo's domain.

**Upgrading:** remove any `[output.dash]` table from the configuration;
the daemon now refuses to start with one (it never wrote DASH). Clients
that ask for RTP over UDP are refused and switch to TCP on their own.

### Removed
- `[output.dash]`, parsed and ignored since 0.1 (GStreamer cannot write
  DASH that browsers play without gst-plugins-rs, ADR 0006). A config that
  still has the table is refused at boot with a message saying to delete
  it.

### Added
- A video doorbell's ring starts the live stream like motion (same
  cooldown and budget): `buttonPressed` under `doorbells/<id>`. On an
  account the doorbell is shared with, the ring is the only trigger:
  Arlo never sends a shared account the doorbell's motion (README,
  "Which Arlo account").
- `[mqtt]`: each camera's state published to an MQTT broker with Home
  Assistant discovery (ADR 0009): state, live, app view and live time
  per camera, the Arlo connection, and the idle picture when
  `thumbnails = true`. Publish only: nothing on the broker can act on a
  camera. TLS with the system roots or a `ca_file`; a broker that is down
  is retried with a growing pause and never stops the daemon; a camera
  removed from the configuration is removed from Home Assistant.
- `docs/arlo-protocol-notes.md`: what this project learned about Arlo's
  undocumented cloud, in one place (login, devices, the MQTT bus, the
  WebRTC leg, the app's watch-along stream, snapshots).
- With no `[[cameras]]` block, the daemon serves every camera on the
  account, each named as `list-devices` suggests (unique, `-2` on a
  collision), and logs them; the configured-cameras gauge follows.
- `output.bitrate_kbps` (default 2048, as before) and, per camera,
  `video_encoder` and `bitrate_kbps` overriding the output's. Each encoder
  setting in use is probed once at boot; the log names each camera that
  differs.
- `--log-format json` (or `STREAMER_LOG_FORMAT=json`): one JSON object per
  log line, the event's fields at the top level and the enclosing spans
  (the camera among them) in `spans`, for log pipelines.
- `GET /admin/cameras/{id}/thumbnail.jpg`: the JPEG the camera's idle
  frame shows, behind the admin bearer token; `404` before Arlo provided
  one. It reads the daemon's copy and reaches neither Arlo nor the camera.
- An opt-in web server for the HLS output in the Compose file:
  `docker compose --profile hls up -d` serves
  `http://<host>:8080/hls/<stream_name>/index.m3u8` (unprivileged nginx,
  read-only, playlists and segments only). Any page a LAN browser opens
  can reach that port, so it answers local host names only (IP literals,
  bare names, `.local`, `.lan`, `.home.arpa`, `.internal`: no DNS
  rebinding), lets no other origin read the files unless listed, and
  `HLS_PUBLISH` binds it to one address.
- `va` falls back to Intel's low-power encoder (`vah264lpenc`), the only
  H.264 encoder Debian's free driver offers from Skylake on: with bitrate
  control when the GPU's HuC firmware is loaded, at constant quality
  (QP 26) otherwise. Before, such a box always encoded on the CPU.

### Security
- Release CI: Trivy is a pinned, checksum-verified binary run as plain
  steps, so the scanner is never handed the image job's package-push
  token (trivy-action fetched Trivy at run time with it in reach); the
  Docker Hub token moves to a `release` environment only `main` may use;
  a leftover tag on another commit stops the release instead of getting
  a release whose image is built from `main`; and the published image is
  scanned weekly, since its Debian packages change only with a release.
- The watch-along relay dials a raw IP, so it waived the certificate's
  name and any publicly trusted certificate passed, whatever it named.
  The certificate must now be valid for a host of Arlo's watch-along
  tier (`*.wowza.arlo.com`, the name Arlo's certificate carries);
  anything else is refused and logged with the names it presented (ADR
  0007).
- A query string on an RTSP URL (`/front_door?x`) built a second media
  for the camera on a bare DESCRIBE: it took the camera's live wiring,
  left the viewers' media without live video once it went, and each
  distinct query built another encoder pipeline. A mount has one media
  now, whatever the query.
- The admin API turns a peer away (429, connection closed, token not
  compared) after 10 wrong tokens in a minute; wrong tokens used to be
  limited in the log only. Connection slots count an IPv6 peer per /64
  and treat `::ffff:127.0.0.1` as loopback.
- The MQTT adapter encodes and decodes its few packets itself instead of
  through mqttbytes (unmaintained since 2021; now test-only), and builds
  the CONNECT carrying the password in a buffer zeroed on drop.
- Snapshot fetches ignore HTTPS_PROXY / ALL_PROXY (a proxy would resolve
  the host past the private-address check), and NAT64 addresses of a
  private host, the local-use NAT64 prefix and the benchmarking, IETF
  and reserved IPv4 ranges count as private.
- The HLS directory and its root must belong to the daemon and not be
  writable by others (a planted symlink would otherwise be followed by
  the segment writer); the daemon creates them with mode 0750.
- rustls-webpki 0.103.16 (RUSTSEC-2026-0382: certificate verification
  could accept distrusted intermediates) and webpki-roots 1.0.10
  (RUSTSEC-2026-0381: distrusted emSign intermediates were still
  trusted), for every TLS connection: Arlo, the watch-along relay, the
  MQTT broker. rustls 0.23.46 (RUSTSEC-2026-0346: `Debug` of a client
  session value printed TLS secrets; nothing here formats one).
- tokio 1.54.1 (RUSTSEC-2026-0386: `AsyncFd::new` and related
  constructors violate I/O safety; the streamer does not call them).

### Fixed
- The RTSP port and the relay's TLS policy are set up before the Arlo
  login: a taken port 8554 (or a bad certificate pin) failed the boot
  only after a successful login, so a restart policy logged in to Arlo
  at every restart.
- A `*password_env` that is no environment variable name (a password
  pasted in the wrong place) is refused at load, naming the key only; it
  used to be printed in the "not set" error.
- The continuous-live cap did not hold the camera idle: the next motion
  pulse, about 10 s later, woke it again, and a source lost right after
  the attach was renegotiated at every pulse. Motion now waits
  `debounce_secs` after a session cut by the cap or lost within 15 s of
  its start (`motion_events_total{outcome="suppressed-cooldown"}`).
- A camera that failed to attach and then reported itself available
  skipped its failure backoff; only a camera that went offline ends the
  backoff early when it comes back.
- The MQTT published record forgets a removed camera only once the broker
  answered a ping after the removals: a connection lost before it read
  them left the camera's topics for good.
- A login back-off file holding a timestamp past what the clock can
  hold crashed every boot; it reads as a full pause.
- A failure to create the WebRTC bus-watch thread failed the live attach
  with an error instead of panicking in the middle of it.
- A video doorbell's snapshot after a motion (`fullFrameSnapshotAvailable`,
  owner account) refreshes its idle picture: it carries
  `presignedFullFrameSnapshotUrl`, not `presignedLastImageUrl`.
- Changing `mqtt.base_topic` or `mqtt.discovery_prefix` left what the
  previous one published on the broker, and the old bridge device in Home
  Assistant: the record now keeps the layout, and the next connection
  clears everything published under the old one first.
- The MQTT bridge gives up on a write after 30 s: a broker whose host
  vanished without closing the connection blocked it until the kernel
  dropped the connection, about 15 minutes with no keep-alive and nothing
  published.
- `streamer_camera_state` reported a camera in no state at all until its
  first state change: every row started at 0. A camera's `idle` row
  starts at 1 now (every camera starts idle).
- In the container, VLC showed the stream 10 s late (GStreamer clients
  5 s): it asked for RTP over UDP first, which the TCP-only port mapping
  never carried back, and waited for it before retrying over TCP. The
  RTSP server offers TCP only now, so a client asking for UDP is refused
  and switches at once. The first frame arrives in under 0.4 s.
- The idle picture's caption (STANDBY, LIVE IN ARLO APP) was hidden under
  the snapshot, which is scaled to the whole frame and was drawn after
  it: it is drawn over the snapshot now.
- The watch-along relay waives the TLS hostname check only for an IP
  host, as Arlo's URLs use; a DNS host must match its certificate. The
  certificate's SHA-256 is logged when the waiver applies, and the
  certificate itself at `debug`, to bind the relay to Arlo's names next.
- RTSP sessions of clients that disconnected without a TEARDOWN (a crash,
  a network cut, an NVR restart) were never removed, so the 64-session
  pool slowly filled up until every new client was refused. Sessions now
  expire 30 s after their client's last keep-alive; the timeout is
  announced in the `Session` header (go2rtc, ffmpeg and VLC keep alive
  within it).
- The HLS segmenters connect to a second RTSP server on `127.0.0.1` with
  its own session pool, so LAN clients cannot use up their sessions. A
  camera still runs one pipeline whichever server a client uses.

### Changed
- `streamer_motion_events_total` gains a `trigger` label (`motion`,
  `audio`, `ring`, `admin-wake`), and the `state transition` log line
  names the trigger: a ring read as motion in both. Queries summed by
  `outcome` are unchanged.
- arlo-rs 0.3.1: the MQTT subscription log states the device counts and
  names the devices without an xCloudId, instead of always ending in
  "no xCloud ⇒ legacy get_devices, no camera events".
- arlo-rs 0.3.4 (mailparse 0.18 for the mailbox second factor;
  stealthscraper-rs 1.0.1, whose brotli 9 removes the duplicate brotli 8
  chain), which requires Rust 1.99.1: the toolchain, the image's builder
  and CI move from 1.99.0 to 1.99.1.
- CI gates a change once, on its pull request: a `plan` job decides what
  each run deserves from the trigger and the files changed. A merge to
  `main` no longer re-runs the gates (coverage included); a new version's
  merge runs format, clippy, tests and cargo-deny before the release; a
  pull request changing the `Dockerfile` builds and scans the image. A
  manual run releases only from `main`; a renamed file counts by both of
  its paths. Codecov gates on the pull request's own lines (patch) and
  only reports the project total, whose base is now the weekly run.
- Dependencies refreshed within their versions (29 crates, among them
  tokio 1.53.2, hyper 1.12.0, aws-lc-rs 1.18.2, serde_json 1.0.154);
  every direct dependency is on its latest major.
- The idle picture is drawn once a second and repeated up to 15 fps
  (`imagefreeze`, ADR 0010) instead of being drawn 15 times a second:
  its branch costs about 3 % of a core instead of 37–56 % per connected
  camera on the reference box (14 % instead of 45 % with x264). A new
  caption shows within a second. The unused JPEG-still idle kind is gone.
- The `fatal error` log line carries the whole cause chain
  (`GStreamer plugins: missing GStreamer element(s): textoverlay`), not
  only the outer context.
- Text log lines carry colour escape codes only on a terminal; container
  logs and files showed them as `\x1b[2m…`.
- The boot log names the encoder element and its rate control
  (`element=vah264lpenc rate-control=cqp`), and warns when a GPU render
  node is present but `auto` falls back to x264, with each reason.
- A hardware plugin that is installed but registered no encoder is
  reported as a device or driver problem, not as a missing element.
- The encoder probe runs off the async runtime's worker threads.
- The Compose file no longer enables a VA-API device with a fixed group
  id: machine-specific settings go in a gitignored
  `docker-compose.override.yml`. The README explains `keep-groups` for a
  GPU under rootless podman.

## [0.2.1] - 2026-10-09

The first published 0.2 image: 0.2.0 was tagged but its image never
passed the release scan, and would have streamed no idle picture.

### Fixed
- The image installs `gstreamer1.0-x`, the Debian package of the pango
  plugin. Without its `textoverlay` (the idle caption), every image so far
  tore the idle stream down at each client connection; the binary built
  on a desktop host was unaffected.
- The daemon checks, before the Arlo login, that every GStreamer element
  its pipelines use is installed, and refuses to start naming the missing
  ones (the HLS segmenter's only with `[output.hls]`). The encoder probe
  also runs before the login now.
- The release pipeline scans the image from an OCI layout directory:
  Trivy cannot open an OCI tarball, which failed the 0.2.0 image job.

## [0.2.0] - 2026-10-09

A Debian 13 image, the rest of the second security sweep, and a boot that
cannot get the Arlo account rate-limited. Stricter defaults (admin token
format, quota floor, config ceilings) make it a minor release.

### Changed
- The image is built on Debian 13 (trixie) with GStreamer 1.26 and Mesa
  25, the versions development and the live gates use; Debian 12 left
  regular security support on 2026-07-12. It holds no setuid or setgid
  binary any more.
- An activation needs the 15 s surcharge plus 15 s of session left in the
  daily quota; with less, the camera is not woken.
- A failed activation starts the 30 s manual-wake interval like a session.
- `kind = "sms"` refuses stray keys; HLS `segment_secs` (<= 60) and
  `playlist_length` (<= 1000) have ceilings; the three listen addresses
  are checked when the config loads.
- The ops and admin listeners are bound before the Arlo login, so a port
  in use fails the boot; `/healthz` answers during the login.
- An admin token with whitespace or characters a Bearer header cannot
  carry is refused at boot (a trailing newline used to boot and never
  match).
- Release pipeline: the image is built from the version's tag, scanned
  before it is pushed, and a fixable HIGH finding stops it too; secret
  scanning runs on every push, docs-only included.
- The state directory is checked for writing before the Arlo login: an
  unwritable volume used to fail only after a successful login, once per
  restart.
- Failed Arlo logins are paced across restarts (`login-backoff.json` in
  the state directory): 1, 5, 15, then 60 minutes, at least 15 after an
  HTTP 429. A restart loop got an address blocked by Arlo's Cloudflare
  edge (error 1015).

### Added
- Podman notes in the README, the Compose file and the Docker Hub
  overview: rootless ownership with `podman unshare chown`, `:Z` on
  SELinux hosts.
- `scripts/measure.sh`: CPU, memory, threads and RTSP clients of the
  running daemon over time, per number of live cameras, for the
  multi-camera performance check.
- `streamer_events_dropped_total{camera}`: bus events dropped because a
  camera's mailbox was full (warned about once a minute).

### Security
- Snapshot fetches stay off the LAN: a presigned URL must name a public
  host (no IP literal or local name), the resolver drops private
  addresses, every redirect hop is re-checked, and no `Referer` carries
  the presigned URL.
- Ops/admin listeners: a connection lives at most 30 s, a remote peer
  holds at most 8 of the 64 slots, and 4 are kept for loopback (the
  container health check). Admin authentication is one layer over every
  route; rejections log the peer, rate-limited.
- Cloud strings no longer forge log lines or config: raw bus values are
  logged escaped, `sanitize_reason` drops bidi and invisible characters,
  watch-along URLs refuse control characters, `list-devices` sanitises
  device names and skips malformed ids, ICE TURN is kept over UDP only.
- Secrets stay out of output: a non-UTF-8 admin token, a config parse
  error and `SignalingAnswer`'s `Debug` no longer print the value; media
  errors are sanitised before they reach the log and `/admin`.
- The relay's certificate verifier is unit-tested (trusted chain, unknown
  issuer, self-signed, expired, pin); a crafted short RTCP header no
  longer panics the relay's read task; SDP AAC numbers are range-checked;
  every RTSP header line counts against the limit.

### Fixed
- Live time is billed by the monotonic clock; a clock step used to bill
  hours (or nothing). Battery-protect keeps the reset instant it entered
  with and leaves on a pulse once the quota is back.
- A panicking camera task releases its camera; a panic during the drain
  is logged and makes the exit non-zero. The runtime exits within 10 s
  even if a blocking teardown hangs. An RTSP server stopped right after
  it started no longer hangs the exit.
- An invalid `RUST_LOG` falls back to `info` with a warning, not silently
  to the debug default.
- The HLS stop-time cleanup re-checks its directory (a swapped symlink
  was followed).
- A camera re-paired to another base station is refetched after a failed
  call instead of failing until a restart.
- The container image applies Debian's pending security updates when it
  is built. The pinned base only gains them when Docker rebuilds it, and
  the release gate refused the 0.1.1 image for a critical `perl-base`
  vulnerability already fixed in `bookworm-security`. The `v0.1.1` image
  is the first built this way.

## [0.1.1] - 2026-10-06

Fixes for long-running and battery behaviour found by the second security
sweep, and a Compose deployment.

### Added
- `docker-compose.yml`: the published image with a 30 s stop grace period,
  `restart: on-failure`, a named state volume, a read-only root filesystem
  (caches on a tmpfs), all capabilities dropped, `no-new-privileges`,
  rotated logs, and commented blocks for the VA-API, V4L2 and NVENC
  encoders and the ops ports.

### Security
- A thumbnail whose JPEG header declares more than 4096 pixels on a side
  is refused at the fetch and again before it is stored: gdk-pixbuf
  decodes at the declared size, and a 2.6 KB file could take about 1 GB.
  A stored still that fails the check is removed when the camera
  registers.

### Fixed
- Every live session leaked its `webrtcbin` and ICE thread: the
  negotiation callback held a strong reference to its own element.
- The idle → live switch probe kept the selector and the encoder alive,
  and one armed for a session that never sent a frame stayed on the pad;
  it now holds weak references and a detach removes it.
- The webrtcbin bus is no longer flushed on shutdown, which could drop
  the stop message before the bus-watch thread read it and leave that
  thread waiting forever.
- A failed or cancelled live start stops its pipeline on the blocking
  pool instead of an async worker thread.
- Loading the idle thumbnail no longer holds the registry lock (every
  camera's attach and detach waited on the decode) nor the RTSP server
  thread that configures a new client's media.
- SIGTERM (`docker stop`, `compose down`, systemd) now runs the graceful
  drain like Ctrl-C; it used to kill the process with the camera's live
  session still open, so the camera kept streaming on battery until Arlo
  timed it out. The handlers are installed before the Arlo boot.
- A stop requested while a camera negotiates its session no longer waits
  for the negotiation (up to 40 s, longer than the drain): the attempt is
  abandoned, detached and torn down.
- The failure backoff grows across repeated activation failures (1 s, 5 s,
  30 s, then 60 s) instead of restarting at 1 s on every motion pulse; it
  resets once a session comes up.
- A motion pulse refused by the daily budget no longer primes the motion
  debouncer, which cut the next session at the hard cap right after the
  budget reset; entering and leaving battery-protect clears it too.
- A motion pulse during a relayed app view no longer goes through the
  budget, which cut the viewers' picture once the quota was spent.
- An admin wake or force-idle whose caller already gave up (503 after the
  2 s timeout) is dropped instead of being applied later; the per-camera
  admin mailbox holds 2 commands instead of 32.

## [0.1.0] - 2026-10-03

First release: the daemon as validated on the owner's camera and box.

### Security
- The app-view relay verifies the watch-along host's certificate chain
  against the system roots (hostname check waived, since the host is a
  raw IP) or pins a configured fingerprint (`arlo.watch_along_cert_sha256`);
  it used to accept any certificate. Its RTSP parser bounds every text
  line, header count and `Content-Length` from the server.
- A failing thumbnail fetch no longer puts the presigned URL into the
  error text and the warning log.
- The relay accepts the SDP's AAC `config` only as hex, builds the
  appsrc caps with the typed builder rather than from text, refuses
  interleaved channel pairs that overlap, bounds every write to the
  server by the request timeout, and takes its read task down with it
  when the writer is aborted.
- The container image is scanned per platform before any digest is
  tagged; the base images and the BuildKit frontend are pinned by digest.
- The thumbnail fetch treats the storage endpoint as untrusted: `https`
  only (the device-list URL is checked like the bus URL), 10 s request
  and 5 s connect timeouts, at most two redirects, a 2 MiB body cap read
  chunk by chunk, and the bytes must start with the JPEG magic before
  they reach the image loader.
- Idle thumbnails are written to a `thumbnails/` directory beside the
  session cache (created owner-only at boot) instead of the shared
  system temp directory, through a freshly created temp file; another
  user on the host can no longer plant or block them.
- A rejected `/admin/*` request is logged (route only, never the token);
  the WebRTC session id is no longer logged in full.
- Camera ids are validated (`[A-Za-z0-9_-]{1,64}`) wherever they enter:
  the configuration, the `/admin/cameras/{id}` path (`400` otherwise) and
  the event bus, so an id can neither escape the thumbnail directory nor
  forge a log line. Text that arrives from the cloud or a library is
  stripped of control characters and bounded at 256 bytes before it
  reaches the `Failed` state, the admin API or the logs.
- The ops and admin listeners speak HTTP/1 only, with a 10 s header-read
  timeout and a cap of 64 open connections each; the RTSP server keeps at
  most 64 sessions. `STREAMER_ADMIN_TOKEN` must be at least 16 bytes, is held as
  a secret zeroed on drop and compared with `subtle`. The Arlo and IMAP
  passwords are moved into the client, never copied.
- The app-view relay refuses a plaintext `rtsp://` URL (the egress token
  would travel in clear); the redacted URL no longer
  shows user info and the scheme error no longer echoes the input. The
  TURN credential is redacted from `Debug` output.
- The session cache directory is created owner-only (`0700`) and the boot
  fails when that mode cannot be applied; an HLS stream directory must be
  a real directory directly under the configured HLS root.
- The container runs as `10001:10001` (numeric), without `wget` or the
  GStreamer tools; the health check is the binary's own `healthcheck`
  subcommand. Every image digest carries SLSA provenance and an SPDX
  SBOM; the security job scans the repository history with gitleaks.

### Changed
- The configuration is validated at boot: unknown keys are errors
  (`deny_unknown_fields` on every table), duplicate `arlo_device_id` or
  `stream_name` entries are refused, and the cooldown values must be in
  range (1 to 86400 s for `debounce_secs` and `max_continuous_live`, 0 to
  86400 s for `daily_live_budget` and `user_view_probe_secs`).
- A live session is cut the moment the daily budget runs out (the quota
  used to be checked only when motion arrived), and every activation
  charges 15 s of quota on top of the live time. `POST /admin/cameras/{id}/wake`
  answers `429` within 30 s of the previous session's end.

### Fixed
- A camera reported `Offline` while idle entered `Failed` without a
  backoff deadline and stayed there until a restart; every entry into
  `Failed` now arms the backoff, and an `Online` report ends it early.
- `[webrtc] ice_address_family = "ipv4"` panicked on the first activation
  (webrtcbin's property is `ice-agent`, not `ice`).
- A second push to `main` during a release could cancel the image build
  after the tag existed; pushes to `main` are no longer cancelled, the
  image jobs key on "no image for this version yet" so a re-run
  publishes it, and every CI job has a timeout.
- The daemon no longer runs as a zombie: when the Arlo event bus ends, or
  a camera task ends or panics, the system cancels itself, every camera
  releases its session, and the process exits non-zero after the drain
  so a restart policy takes over. A closed event mailbox now runs the
  same release as a shutdown.
- `GET /admin/state` and `GET /admin/cameras/{id}` read a snapshot the
  camera task publishes after every step, instead of asking the task and
  timing out at 2 s with a synthetic `unresponsive` entry while it was
  negotiating WebRTC.
- A failing update of the "live in the Arlo app" notice after the view's
  hold ran out re-fired the loop at CPU speed; it is retried every 30 s.
- A clock stepped backwards across the budget's reset time left the
  quota exhausted for good; the budget now refills on any date change.
- A `%` in `output.hls.dir` reached `splitmuxsink`'s printf pattern
  (`%s` crashed the daemon); it is escaped in the segment pattern.
- A registration that failed after the RTSP mount was installed left the
  mount published and unknown to the registry; it is removed again.
- The live appsrcs queued without bound while the live branch did not
  consume; they now drop past 4 MiB or 2048 packets (`leaky-type`).
- An answer webrtcbin rejects is reported at once with its reason instead
  of as a splice timeout 20 s later; a failed local description is logged.
- The live leg's teardown (the pipeline's `Null` transition) runs off the
  async runtime and outside the multiplexer's lock. Registering a camera
  holds its lock from the check to the insert.
- An admin command no longer waits on a full mailbox; the request is
  answered `503` at once, as documented. The admin snapshot reports the
  configured `stream_name` (it used to echo the camera id).
- ICE servers are filtered case-insensitively (`TURNS`, `TCP`), the admin
  `WWW-Authenticate` header is a constant, the configuration file is read
  without blocking the runtime, and a poisoned device-cache lock is
  tolerated instead of panicking.

### Added
- The container image is published to GitHub's registry and to Docker Hub
  on every release (`ghcr.io/ypno/arlo-camera-streamer-rs` and
  `docker.io/ypno/arlo-camera-streamer-rs`, tags `v<version>`, `latest`,
  `sha-<commit>`), built per platform on native runners, scanned with
  Trivy before it is tagged, for `linux/amd64` and `linux/arm64` (the
  platforms are the `IMAGE_PLATFORMS` repository variable; a version whose
  published manifest lacks one is rebuilt without a version bump). No
  crate is published (the workspace is `publish = false`).
- Per-camera bridge from Arlo's event-driven live stream to a persistent
  local RTSP output: idle still frame (last thumbnail over a STANDBY
  overlay), motion-triggered WebRTC ingest through `webrtcbin`, and a
  seamless `input-selector` / `audiomixer` splice so clients never
  reconnect (ADR 0003).
- Per-camera state machine (`Idle`, `Activating`, `Live`,
  `BatteryProtect`, `Failed`) with debounce, continuous-live cap, daily
  live budget and exponential backoff.
- Arlo adapter on `arlo-rs` 0.2.0: MQTT-over-WebSocket event bus, email /
  push / SMS multi-factor login with a persisted session, `sipInfo` +
  `hmswebsocketproxy` WebRTC signaling, thumbnail fetch.
- Ops surface: Prometheus `/metrics`, `/healthz`, `/readyz`, and a
  bearer-authenticated `/admin` API (state snapshot, manual wake, force
  idle).
- Configurable H.264 encoder (`x264` software, `vaapi` hardware) and ICE
  address-family policy (`dual`, `ipv4`).
- Multi-stage Docker image running as a non-root user.
- Live-loss feedback (ADR 0004): `attach_live` returns a `LiveSession`
  handle; a stall watchdog, the pipeline bus and the WebRTC connection
  state report a dead source and the camera returns to idle within
  `webrtc.live_stall_timeout_secs` (default 10) instead of waiting for
  the debounce or the continuous-live cap. The reason is visible as the
  `live-lost-<reason>` signal on the state-transition metric.
- User views in the Arlo app are observed (ADR 0005): while the camera
  reports `activityState == "userStreamActive"`, motion does not start a
  session (Arlo would refuse it) and is counted as `suppressed-user-view`;
  a session already running continues. An attach refused with Arlo error
  14001 returns to idle as `camera-busy` instead of failing into backoff.
  The admin camera snapshot gains `user_view`.
- `list-devices` subcommand: signs in, lists the account's cameras and
  doorbells with their device ids, marks the configured ones, warns about
  configured ids the account does not have, and prints a `[[cameras]]`
  block with a suggested stream name for each unconfigured device. It
  starts no server and completes the MFA pairing for the daemon. `run`
  is the default subcommand, so existing invocations are unchanged.
- The idle still follows Arlo's snapshots: a `presignedLastImageUrl`
  announced on the event bus is cached (in memory, never logged, https
  only, trusted 10 minutes) and used by the thumbnail fetch before the
  device-list query. While the idle image is on screen (idle,
  battery-protect, failed) each new snapshot refreshes it at once; at the
  end of a session the refresh uses the cached snapshot and saves a cloud
  round-trip.
- `output.video_encoder = "auto"` (new default) probes the host at boot
  and keeps the first working H.264 encoder: NVIDIA (`nvenc`), Intel/AMD
  (`va`, then `vaapi`), Raspberry Pi 4 family (`v4l2`), then software
  `x264`. Explicit names fail the boot when the encoder does not work on
  that host (ADR 0008). The Docker image carries the VA plugin and drivers.
- A live view you start in the Arlo app is relayed, picture and sound,
  to the RTSP and HLS outputs (ADR 0007; the relay's RTSP client tolerates the unframed
  RTCP and keep-alive packets Arlo's server sends between interleaved
  frames by resynchronising on the next frame header, and reports any
  other framing surprise with a hex dump; since the relay keeps the
  camera streaming after the app closes its view, it lets go every
  `cameras.cooldown.user_view_probe_secs` for a few seconds so the
  camera can report `idle`, and resumes otherwise): the daemon fetches the
  view's own RTSPS stream as
  the app identity (`arlo.app_version`) and splices it in like a motion
  session, picture and sound, with no cooldown and no daily-budget charge. It
  ends with the view; a view that cannot be relayed leaves the idle
  frame reading `LIVE IN ARLO APP · <stream>` (ADR 0005) and is retried
  30 s later. The admin snapshot gains `live_source`
  (`motion` / `user-view`).
- HLS output (ADR 0006): with `[output.hls]` set, each camera's RTSP
  output is repackaged without re-encoding into
  `<dir>/<stream_name>/index.m3u8` and segments by a loopback segmenter.
  Retention is bounded (`playlist_length` + 2 segments on disk), the
  directory is cleared of stale files at start and stop, and the
  segmenter restarts with backoff. `[output.dash]` is still parsed but
  ignored with a warning that explains why.
- GStreamer integration tests (`streamer-infra-media/tests/live_session.rs`):
  real live sessions through the production media stack against a local
  `webrtcbin` gateway and an RTSP client, covering the idle → live → idle
  splice on one connection, a client joining mid-session, a stalled
  source and a call lost during setup. CI installs the runtime plugins
  and requires them (`STREAMER_REQUIRE_GST_IT=1`). `RtspServer::bound_port`
  reports the port of an ephemeral bind.
- Capture aid for the Arlo bus: `RUST_LOG=streamer_infra_arlo::events=debug`
  logs unmapped camera events with their property keys (never values);
  `trace` logs every event the same way.

### Removed
- The Phase-4 factory-rebind launch builders (`idle_launch_string`,
  `live_launch_string`, `idle_video_desc`, `idle_video_jpeg_desc`,
  `idle_video_synthetic_desc`, `idle_audio_desc`, `live_video_desc`,
  `live_audio_desc`), unused since the persistent splice pipeline.

### Changed
- `WebrtcSignaler` is one call per attempt: `negotiate(camera, &mut dyn
  OfferBuilder)` fetches the call's coordinates, hands the ICE servers
  to the media adapter to build the offer, and carries it to Arlo. The
  separate `ice_servers` step and the per-camera `SipInfo` cache it
  needed are gone.
- Every motion / audio pulse is logged at `debug`, on the bus
  (`camera trigger pulse kind=motion`) and in the orchestrator (`trigger pulse` with
  its outcome and when the session will end), so a capture shows how a
  long motion keeps a session alive. The `idle` report Arlo sends after
  every motion snapshot is logged at `trace` while our session runs.
- `CameraState::Live` no longer carries `since_secs`, which was never
  updated (logs showed `since_secs: 0` after minutes of live); the
  debouncer has always timed the session.
- The `Cooling` camera state is gone: it was declared but never entered.
  The admin snapshot loses `cooling_remaining` (never serialized, it was
  always empty) and `streamer_camera_state` loses its always-zero
  `cooling` series.
- Logs go to stderr (stdout is reserved for command output such as
  `list-devices`). Containers and systemd capture both unchanged.
- Toolchain and MSRV raised to 1.98.1 to follow `arlo-rs` 0.2.0, which is
  now consumed from crates.io instead of a sibling checkout.
- `arlo-rs` 0.2.1: Arlo error codes stay structured (error 14001 is read
  from the code, not the message) and `mediaUploadNotification` events are
  decoded instead of logged as dropped.
- `arlo-rs` 0.2.2: `get_stream_url_as` and the iOS-app identity the
  app-view relay (ADR 0007) queries the stream with.
- `arlo-rs` 0.2.3: Arlo's error 9261 ("Invalid factor data"), which a
  fresh install's device id gets from the trusted-browser probe, is
  classified as an untrusted browser like 9204 rather than falling
  through as an unknown code.
- `arlo-rs` 0.3.0 (tokio-tungstenite 0.30, base64 0.23, mailparse 0.17);
  its MSRV moves to 1.99.0 and so do this workspace's `rust-version`,
  the pinned toolchain, CI and the builder image. The breaking part of
  that release (the re-exported WebSocket types) is not used here.

### Fixed
- A failed attach (no RTP within 20 s, a loss during setup, a refused
  call) left the camera's live sinks armed, so every later attach
  failed with "already in live mode" until a restart. A failed attach
  now releases them.
- A live session started while no RTSP client was connected sent its
  video to a discard sink for its whole duration, even after a client
  connected; a client reconnecting mid-session lost the live video the
  same way (the pumps stopped at the first push into the torn-down
  media). The live video now follows the media that currently exists and
  is spliced in within one keyframe interval of a client connecting.
- Admin wake and force-idle are acknowledged when dequeued instead of after
  the WebRTC negotiation completed, which exceeded the 2 s reply timeout
  and reported a healthy wake as "orchestrator unavailable".
- The session cache directory is created at boot; a missing directory
  silently cost a new OTP on every restart.
- The WebRTC bus-watch thread now exits with its session instead of
  leaking one blocked thread per live session.
- An attach whose WebRTC leg dies before the first video packet (ICE
  failed, pipeline error) fails at once with the detector's reason
  (`live source lost during setup: peer-disconnected`) instead of after
  the 20 s first-RTP timeout. A failed or abandoned attach now stops its
  `webrtcbin` pipeline; it used to stay in `PLAYING` with its bus-watch
  thread blocked.
- A motion pulse during battery-protect or a failure backoff no longer
  primes a stale hard-cap deadline that cut the next session short.
- The battery-protect wake-up is rounded up to the reset boundary.
- `config/streamer.example.toml` used an MFA kind (`imap`) the parser never
  accepted; the example now parses and a test keeps it that way.
- Docker image: the build stage lacked the BoringSSL toolchain (cmake,
  libclang, nasm) and the runtime lacked `wget`, so the `HEALTHCHECK`
  could never succeed.
- Documentation still described the retired SSE bus and a Chromium
  requirement; both are gone since the move to `arlo-rs` 0.2.0.

[Unreleased]: https://github.com/YpNo/arlo-camera-streamer-rs/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/YpNo/arlo-camera-streamer-rs/compare/v0.2.1...v0.3.0
[0.2.1]: https://github.com/YpNo/arlo-camera-streamer-rs/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/YpNo/arlo-camera-streamer-rs/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/YpNo/arlo-camera-streamer-rs/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/YpNo/arlo-camera-streamer-rs/releases/tag/v0.1.0
