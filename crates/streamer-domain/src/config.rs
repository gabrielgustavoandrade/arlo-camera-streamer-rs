//! Configuration types deserialized from `streamer.toml`.
//!
//! This module is **purely declarative**. Loading from disk, secret
//! resolution from env vars, and cross-field validation live in
//! `streamer-bin` and `streamer-app` respectively.

use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::camera::{CameraId, DiscoveredDevice, StreamName};
use crate::error::DomainError;
use crate::stream::{Codec, IceAddressFamily};

/// Top-level streamer configuration.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StreamerConfig {
    /// Arlo cloud / session settings.
    pub arlo: ArloConfig,
    /// Output endpoints (RTSP / HLS / DASH) and ops sockets.
    pub output: OutputConfig,
    /// WebRTC ingestion knobs (ICE address family, …). Absent in the
    /// TOML means `WebrtcConfig::default()` — dual-stack ICE.
    #[serde(default)]
    pub webrtc: WebrtcConfig,
    /// Cameras to expose. An empty list serves every camera on the
    /// account (filled after the login, in `streamer-bin`).
    #[serde(default)]
    pub cameras: Vec<CameraConfig>,
    /// Camera state published to an MQTT broker for Home Assistant
    /// (ADR 0009); off when absent.
    #[serde(default)]
    pub mqtt: Option<MqttConfig>,
}

/// The MQTT adapter's settings (ADR 0009).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MqttConfig {
    /// `mqtt://host[:port]` (1883) or `mqtts://host[:port]` (8883); no
    /// credentials, path or query.
    pub url: String,
    /// Login name, when the broker wants one.
    #[serde(default)]
    pub username: Option<String>,
    /// Name of the env var holding the password (never the password).
    #[serde(default)]
    pub password_env: Option<String>,
    /// PEM file of the CA that signed the broker's certificate, for a
    /// private CA; the system roots otherwise.
    #[serde(default)]
    pub ca_file: Option<PathBuf>,
    /// Prefix of every topic the daemon publishes.
    #[serde(default = "default_mqtt_base_topic")]
    pub base_topic: String,
    /// Home Assistant's discovery prefix; empty turns discovery off.
    #[serde(default = "default_mqtt_discovery_prefix")]
    pub discovery_prefix: String,
    /// Publish each camera's idle JPEG (readable by every client of the
    /// broker): off by default.
    #[serde(default)]
    pub thumbnails: bool,
}

/// Where the broker is, from [`MqttConfig::url`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MqttEndpoint {
    /// `mqtts://`: TLS to the broker.
    pub tls: bool,
    /// Host name or IP literal (no brackets).
    pub host: String,
    /// TCP port.
    pub port: u16,
}

/// Default MQTT port, plain and over TLS.
const MQTT_PORT: u16 = 1883;
const MQTTS_PORT: u16 = 8883;

impl MqttConfig {
    /// The broker's address.
    ///
    /// # Errors
    ///
    /// [`DomainError::InvalidConfig`] for another scheme, a missing host,
    /// a bad port, or credentials, a path or a query in the URL.
    pub fn endpoint(&self) -> Result<MqttEndpoint, DomainError> {
        let bad = |why: &str| DomainError::InvalidConfig(format!("mqtt.url: {why}"));
        let (tls, rest) = if let Some(rest) = self.url.strip_prefix("mqtts://") {
            (true, rest)
        } else if let Some(rest) = self.url.strip_prefix("mqtt://") {
            (false, rest)
        } else {
            return Err(bad("must start with mqtt:// or mqtts://"));
        };
        let authority = rest.strip_suffix('/').unwrap_or(rest);
        if authority.contains('@') {
            return Err(bad("no user:password@ (use username and password_env)"));
        }
        if authority.contains(['/', '?', '#']) {
            return Err(bad("no path or query"));
        }
        let (host, port) = split_host_port(authority).ok_or_else(|| bad("bad host or port"))?;
        if host.is_empty() {
            return Err(bad("missing host"));
        }
        Ok(MqttEndpoint {
            tls,
            host: host.to_string(),
            port: port.unwrap_or(if tls { MQTTS_PORT } else { MQTT_PORT }),
        })
    }

    fn validate(&self) -> Result<(), DomainError> {
        self.endpoint()?;
        if self.password_env.is_some() && self.username.is_none() {
            return Err(DomainError::InvalidConfig(
                "mqtt.password_env needs mqtt.username (MQTT sends no password alone)".to_string(),
            ));
        }
        validate_topic_prefix("mqtt.base_topic", &self.base_topic, false)?;
        validate_topic_prefix("mqtt.discovery_prefix", &self.discovery_prefix, true)
    }
}

/// `host[:port]`, `[v6]` or `[v6]:port`; `None` when the port is not a
/// number or the brackets do not close.
fn split_host_port(authority: &str) -> Option<(&str, Option<u16>)> {
    if let Some(rest) = authority.strip_prefix('[') {
        let (host, after) = rest.split_once(']')?;
        return match after {
            "" => Some((host, None)),
            port => Some((host, Some(port.strip_prefix(':')?.parse().ok()?))),
        };
    }
    match authority.rsplit_once(':') {
        Some((host, port)) => Some((host, Some(port.parse().ok()?))),
        None => Some((authority, None)),
    }
}

/// Topic levels of `[A-Za-z0-9_-]`, `/`-separated, none empty: never a
/// wildcard (`+`, `#`) or a `$` system topic. Empty only if `may_be_empty`.
/// An environment variable name: letters, digits and `_`, not starting
/// with a digit, at most 128 bytes. The value of a `*password_env` that is
/// not one is never echoed: it is likely the password itself, pasted in
/// the wrong place (third sweep, S3-L8).
fn validate_env_name(key: &str, value: &str) -> Result<(), DomainError> {
    let mut chars = value.chars();
    let ok = value.len() <= 128
        && chars
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if ok {
        Ok(())
    } else {
        Err(DomainError::InvalidConfig(format!(
            "{key} is not an environment variable name (letters, digits and _, not starting \
             with a digit): put the variable's name there and the secret in the environment"
        )))
    }
}

fn validate_topic_prefix(name: &str, value: &str, may_be_empty: bool) -> Result<(), DomainError> {
    if value.is_empty() && may_be_empty {
        return Ok(());
    }
    let ok = !value.is_empty()
        && value.split('/').all(|level| {
            !level.is_empty()
                && level
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        });
    if ok {
        Ok(())
    } else {
        Err(DomainError::InvalidConfig(format!(
            "{name} = '{value}': topic levels of letters, digits, '-' and '_', separated by '/'"
        )))
    }
}

fn default_mqtt_base_topic() -> String {
    "arlo-camera-streamer".to_string()
}
fn default_mqtt_discovery_prefix() -> String {
    "homeassistant".to_string()
}

/// Default for [`WebrtcConfig::live_stall_timeout_secs`]: about three
/// keyframe-request cycles of silence — a source quiet that long is
/// dead from the NVR's point of view.
pub const DEFAULT_LIVE_STALL_TIMEOUT_SECS: u64 = 10;
/// Floor applied to [`WebrtcConfig::live_stall_timeout_secs`] so a single
/// lost keyframe-request cycle (3 s) can never be mistaken for a dead
/// source.
pub const MIN_LIVE_STALL_TIMEOUT_SECS: u64 = 4;

/// WebRTC-ingestion knobs applied to every camera's `webrtcbin`.
///
/// Kept separate from [`OutputConfig`] because these settings feed the
/// **ingestion** side (offer generation, ICE gathering, source-loss
/// detection) rather than an output sink.
///
/// `#[serde(default)]` on the struct makes a `[webrtc]` table with any
/// subset of keys valid; an absent table is the same as an empty one.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct WebrtcConfig {
    /// Address-family policy for local ICE candidate gathering.
    /// Default is dual-stack (IPv4 + IPv6).
    pub ice_address_family: IceAddressFamily,
    /// Seconds without inbound video RTP (counted after the first
    /// packet) before the live source is declared lost and the camera
    /// returns to idle. Values below [`MIN_LIVE_STALL_TIMEOUT_SECS`]
    /// are raised to it by [`Self::live_stall_timeout`].
    pub live_stall_timeout_secs: u64,
}

impl Default for WebrtcConfig {
    fn default() -> Self {
        Self {
            ice_address_family: IceAddressFamily::default(),
            live_stall_timeout_secs: DEFAULT_LIVE_STALL_TIMEOUT_SECS,
        }
    }
}

impl WebrtcConfig {
    /// The stall timeout as a [`Duration`], never below
    /// [`MIN_LIVE_STALL_TIMEOUT_SECS`].
    #[must_use]
    pub fn live_stall_timeout(&self) -> Duration {
        Duration::from_secs(
            self.live_stall_timeout_secs
                .max(MIN_LIVE_STALL_TIMEOUT_SECS),
        )
    }
}

/// Arlo cloud authentication and session-cache configuration.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArloConfig {
    /// Arlo cloud account email (the address used to log into the
    /// Arlo iOS / Android app).
    pub email: String,
    /// Name of the env var that holds the Arlo cloud account password.
    /// The streamer reads `std::env::var(password_env)` at boot; the
    /// password is **never** written to TOML.
    pub password_env: String,
    /// Filesystem path where the arlo-rs session token snapshot is
    /// persisted across restarts. Must be readable + writable by the
    /// streamer process.
    pub session_cache_path: PathBuf,
    /// Version of the Arlo mobile app the stream query identifies as
    /// when relaying the user's own live view (ADR 0007): Arlo hands the
    /// app identity the view's RTSPS stream, a browser gets DASH.
    #[serde(default = "default_app_version")]
    pub app_version: String,
    /// SHA-256 fingerprint (64 hex digits) of the certificate Arlo's
    /// watch-along host presents, to pin it instead of verifying its
    /// chain against the system roots (ADR 0007). Only needed when the
    /// log says `watch-along certificate chain not trusted`; that line
    /// prints the fingerprint to copy here. Unset: chain verification
    /// with the hostname check waived (the host is a raw IP).
    #[serde(default)]
    pub watch_along_cert_sha256: Option<String>,
    /// File holding the browser identity presented to Arlo (User-Agent
    /// and device id), kept for ever so Arlo goes on trusting it
    /// (ADR 0013). Unset: `identity.json` beside `session_cache_path`.
    /// Env override: [`ENV_IDENTITY_PATH`].
    #[serde(default)]
    pub identity_path: Option<PathBuf>,
    /// User-Agent to present to Arlo instead of the stored one. Arlo asks
    /// for one more code after a change. Env override:
    /// [`ENV_USER_AGENT`].
    #[serde(default)]
    pub user_agent: Option<String>,
    /// Minutes between renewals of the Arlo login while every camera is
    /// idle; sooner when Arlo announces a shorter session. `0` turns them
    /// off (a rejected session is still renewed on demand). Env override:
    /// [`ENV_SESSION_REFRESH_MINS`].
    #[serde(default = "default_session_refresh_mins")]
    pub session_refresh_mins: u32,
    /// MFA strategy for cold-start (when session cache is missing or
    /// expired).
    pub mfa: MfaConfig,
}

/// MFA strategy. `email` is the preferred headless choice; `push`
/// approves on the Arlo mobile app (also headless); `sms` requires an
/// interactive stdin prompt.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MfaConfig {
    /// Email MFA. Uses IMAP polling when a mailbox is locatable
    /// (`host` or `provider`) and credentials are set; otherwise
    /// prompts for the OTP on stdin.
    Email(EmailMfaConfig),
    /// SMS MFA. Prompts via stdin. Not suitable for headless environments.
    Sms(SmsMfaConfig),
    /// Push MFA. Arlo sends an approval prompt to the account's Arlo
    /// mobile app; the streamer polls until the user taps "Approve".
    /// Fully headless once the app is installed and signed in.
    Push(PushMfaConfig),
}

/// SMS MFA takes no settings. A struct rather than a unit variant so a
/// stray key (an IMAP setting left behind after switching to `sms`) is
/// refused like everywhere else instead of silently ignored.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SmsMfaConfig {}

/// Email MFA configuration. Password is **never** stored in the TOML
/// file — only the name of the env var holding it.
///
/// IMAP auto-retrieval kicks in when the mailbox is locatable (an
/// explicit `host` *or* a known `provider`) **and** `user` **and**
/// `password_env` are all set. Any other shape falls back to a stdin
/// OTP prompt.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EmailMfaConfig {
    /// Explicit IMAP server host (e.g. `imap.gmail.com`). Optional when
    /// `provider` is set; an explicit host always wins over `provider`.
    pub host: Option<String>,
    /// Well-known IMAP provider shortcut — one of `gmail`, `outlook`,
    /// `hotmail`, `yahoo`. Expands to that provider's IMAP host when
    /// `host` is omitted. Optional.
    pub provider: Option<String>,
    /// IMAP user / mailbox. Optional.
    pub user: Option<String>,
    /// Name of the env var that holds the password. Optional.
    pub password_env: Option<String>,
    /// IMAP port (defaults to 993 for IMAPS).
    #[serde(default = "default_imap_port")]
    pub port: u16,
}

const fn default_imap_port() -> u16 {
    993
}

/// Push MFA timing. Both fields are optional in TOML and fall back to
/// the documented defaults — `[arlo.mfa] kind = "push"` alone is valid.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PushMfaConfig {
    /// Seconds between `finishAuth` polls while waiting for the user to
    /// approve the prompt in the Arlo app.
    #[serde(default = "default_push_poll_interval_secs")]
    pub poll_interval_secs: u64,
    /// Hard ceiling, in seconds, on the whole push-approval wait before
    /// boot fails. Long enough for the user to reach their phone.
    #[serde(default = "default_push_timeout_secs")]
    pub timeout_secs: u64,
}

impl Default for PushMfaConfig {
    fn default() -> Self {
        Self {
            poll_interval_secs: default_push_poll_interval_secs(),
            timeout_secs: default_push_timeout_secs(),
        }
    }
}

const fn default_push_poll_interval_secs() -> u64 {
    3
}
const fn default_push_timeout_secs() -> u64 {
    120
}

/// H.264 encoder for the unified splice pipeline (ADR 0008).
///
/// The encoder runs continuously per connected camera (see the README
/// "Performance" section), so it dominates CPU. `auto` probes the host
/// at boot and takes the first working backend, hardware first; the
/// explicit names pin one and fail the boot when it does not work.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum VideoEncoder {
    /// Probe at boot: NVIDIA, Intel/AMD (`va`, then `vaapi`), V4L2, x264.
    #[default]
    Auto,
    /// Software `x264enc`; works everywhere (the Raspberry Pi 5 has no
    /// H.264 hardware encoder and ends up here).
    X264,
    /// Intel/AMD GPU through the `va` plugin (`vah264enc`).
    Va,
    /// Intel/AMD GPU through the older `vaapi` plugin (`vaapih264enc`).
    Vaapi,
    /// V4L2 memory-to-memory (`v4l2h264enc`): Raspberry Pi 4 / Zero 2 / CM4.
    V4l2,
    /// NVIDIA GPU (`nvh264enc`).
    Nvenc,
}

/// All output-side configuration: stream endpoints + ops sockets.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OutputConfig {
    /// RTSP server (always enabled — primary output).
    pub rtsp: RtspOutput,
    /// HLS sink — optional secondary output.
    #[serde(default)]
    pub hls: Option<HlsOutput>,
    /// The removed `[output.dash]` table, read only so that
    /// [`StreamerConfig::validate`] can say what to do about it.
    #[serde(default, skip_serializing)]
    pub dash: Option<serde::de::IgnoredAny>,
    /// H.264 encoder for the live/idle pipeline (software or GPU).
    #[serde(default)]
    pub video_encoder: VideoEncoder,
    /// Bitrate of the output stream, in kbit/s ([`DEFAULT_VIDEO_BITRATE_KBPS`]).
    /// A constant-quality encoder (Intel low power without `HuC`) has no
    /// bitrate to set and ignores it.
    #[serde(default = "default_video_bitrate_kbps")]
    pub bitrate_kbps: u32,
    /// Bind address for the Prometheus `/metrics` endpoint.
    #[serde(default = "default_metrics_bind")]
    pub metrics_bind: String,
    /// Bind address for the operational `/admin` HTTP endpoint
    /// (manual wake / force-idle / state snapshot).
    #[serde(default = "default_admin_bind")]
    pub admin_bind: String,
}

/// RTSP output configuration.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RtspOutput {
    /// Bind address for the embedded RTSP server.
    #[serde(default = "default_rtsp_bind")]
    pub bind: String,
}

/// HLS sink configuration. Files are written to `dir/<stream_name>/…`.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HlsOutput {
    /// Filesystem directory for HLS segments and playlists.
    pub dir: PathBuf,
    /// Target segment duration in seconds.
    #[serde(default = "default_segment_secs")]
    pub segment_secs: u32,
    /// Number of segments retained in the playlist.
    #[serde(default = "default_playlist_length")]
    pub playlist_length: u32,
}

/// Bitrate of the output stream when nothing else is set, in kbit/s.
pub const DEFAULT_VIDEO_BITRATE_KBPS: u32 = 2048;
/// Lowest bitrate accepted: below it 720p H.264 is a smear.
pub const MIN_VIDEO_BITRATE_KBPS: u32 = 256;
/// Highest bitrate accepted: above it a typo (an extra zero) floods the
/// LAN and the NVR's disk.
pub const MAX_VIDEO_BITRATE_KBPS: u32 = 20_000;

/// Shortest HLS segment accepted; `0` would disable splitting.
pub const MIN_HLS_SEGMENT_SECS: u32 = 1;
/// Shortest HLS playlist accepted: RFC 8216 §6.3.3 wants a client to
/// find at least three segments.
pub const MIN_HLS_PLAYLIST_LENGTH: u32 = 3;
/// Longest HLS segment accepted: past a minute a viewer waits that long
/// for the first picture.
pub const MAX_HLS_SEGMENT_SECS: u32 = 60;
/// Longest HLS playlist accepted. Retention is computed from it, and a
/// value near `u32::MAX` wrapped to "keep every segment" (a full disk).
pub const MAX_HLS_PLAYLIST_LENGTH: u32 = 1000;

impl HlsOutput {
    /// Target segment duration, within
    /// [`MIN_HLS_SEGMENT_SECS`]..=[`MAX_HLS_SEGMENT_SECS`].
    #[must_use]
    pub fn effective_segment_secs(&self) -> u32 {
        self.segment_secs
            .clamp(MIN_HLS_SEGMENT_SECS, MAX_HLS_SEGMENT_SECS)
    }

    /// Playlist window, within
    /// [`MIN_HLS_PLAYLIST_LENGTH`]..=[`MAX_HLS_PLAYLIST_LENGTH`].
    #[must_use]
    pub fn effective_playlist_length(&self) -> u32 {
        self.playlist_length
            .clamp(MIN_HLS_PLAYLIST_LENGTH, MAX_HLS_PLAYLIST_LENGTH)
    }

    /// Refuse a segment duration or playlist length above its ceiling,
    /// so a typo fails the boot instead of being clamped unnoticed.
    ///
    /// # Errors
    ///
    /// [`DomainError::InvalidConfig`] naming the value and its ceiling.
    pub fn validate(&self) -> Result<(), DomainError> {
        if self.segment_secs > MAX_HLS_SEGMENT_SECS {
            return Err(DomainError::InvalidConfig(format!(
                "output.hls.segment_secs = {} is above {MAX_HLS_SEGMENT_SECS}",
                self.segment_secs
            )));
        }
        if self.playlist_length > MAX_HLS_PLAYLIST_LENGTH {
            return Err(DomainError::InvalidConfig(format!(
                "output.hls.playlist_length = {} is above {MAX_HLS_PLAYLIST_LENGTH}",
                self.playlist_length
            )));
        }
        Ok(())
    }
}

/// Env var overriding [`ArloConfig::session_cache_path`].
pub const ENV_SESSION_CACHE_PATH: &str = "ARLO_SESSION_CACHE_PATH";
/// Env var overriding [`ArloConfig::identity_path`].
pub const ENV_IDENTITY_PATH: &str = "ARLO_IDENTITY_PATH";
/// Env var overriding [`ArloConfig::user_agent`].
pub const ENV_USER_AGENT: &str = "ARLO_USER_AGENT";
/// Env var overriding [`ArloConfig::session_refresh_mins`].
pub const ENV_SESSION_REFRESH_MINS: &str = "ARLO_SESSION_REFRESH_MINS";

/// Default [`ArloConfig::session_refresh_mins`]: Arlo was seen to end
/// sessions after two to three hours (2026-12-17).
pub const DEFAULT_SESSION_REFRESH_MINS: u32 = 90;
/// Shortest refresh interval accepted: each refresh is a login.
pub const MIN_SESSION_REFRESH_MINS: u32 = 10;
/// Longest refresh interval accepted: a day.
pub const MAX_SESSION_REFRESH_MINS: u32 = 1440;
/// Longest User-Agent accepted.
const MAX_USER_AGENT_LEN: usize = 512;

const fn default_session_refresh_mins() -> u32 {
    DEFAULT_SESSION_REFRESH_MINS
}

/// Whether `user_agent` can be presented to Arlo: one line of printable
/// ASCII naming a Chrome version, from which the HTTP client derives the
/// client hints and the TLS fingerprint that go with it.
#[must_use]
pub fn is_usable_user_agent(user_agent: &str) -> bool {
    user_agent.len() <= MAX_USER_AGENT_LEN
        && user_agent.bytes().all(|b| (b' '..=b'~').contains(&b))
        && user_agent
            .split_once("Chrome/")
            .is_some_and(|(_, rest)| rest.starts_with(|c: char| c.is_ascii_digit()))
}

impl ArloConfig {
    /// Apply the `ARLO_*` overrides found through `lookup` (the process
    /// environment in production). Blank values count as unset.
    ///
    /// # Errors
    ///
    /// [`DomainError::InvalidConfig`] when the refresh interval is not a
    /// number. Ranges are checked by [`StreamerConfig::validate`].
    pub fn apply_env(
        &mut self,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Result<(), DomainError> {
        let value = |name: &str| {
            lookup(name)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        if let Some(path) = value(ENV_SESSION_CACHE_PATH) {
            self.session_cache_path = PathBuf::from(path);
        }
        if let Some(path) = value(ENV_IDENTITY_PATH) {
            self.identity_path = Some(PathBuf::from(path));
        }
        if let Some(user_agent) = value(ENV_USER_AGENT) {
            self.user_agent = Some(user_agent);
        }
        if let Some(mins) = value(ENV_SESSION_REFRESH_MINS) {
            self.session_refresh_mins = mins.parse().map_err(|_| {
                DomainError::InvalidConfig(format!(
                    "{ENV_SESSION_REFRESH_MINS} is not a number of minutes"
                ))
            })?;
        }
        Ok(())
    }

    /// Where the browser identity is kept.
    #[must_use]
    pub fn identity_file(&self) -> PathBuf {
        self.identity_path
            .clone()
            .unwrap_or_else(|| self.session_cache_path.with_file_name("identity.json"))
    }

    /// The pause between scheduled login renewals; `None` when off.
    #[must_use]
    pub fn session_refresh(&self) -> Option<Duration> {
        (self.session_refresh_mins > 0)
            .then(|| Duration::from_secs(u64::from(self.session_refresh_mins) * 60))
    }

    fn validate_identity(&self) -> Result<(), DomainError> {
        if self.identity_file() == self.session_cache_path {
            return Err(DomainError::InvalidConfig(
                "arlo.identity_path and arlo.session_cache_path must be different files"
                    .to_string(),
            ));
        }
        if self
            .user_agent
            .as_deref()
            .is_some_and(|ua| !is_usable_user_agent(ua))
        {
            return Err(DomainError::InvalidConfig(
                "arlo.user_agent must be a desktop Chrome User-Agent in printable ASCII \
                 (it names `Chrome/<version>`)"
                    .to_string(),
            ));
        }
        let mins = self.session_refresh_mins;
        if mins != 0 && !(MIN_SESSION_REFRESH_MINS..=MAX_SESSION_REFRESH_MINS).contains(&mins) {
            return Err(DomainError::InvalidConfig(format!(
                "arlo.session_refresh_mins = {mins}: 0 (off) or \
                 {MIN_SESSION_REFRESH_MINS} to {MAX_SESSION_REFRESH_MINS}"
            )));
        }
        Ok(())
    }
}

fn default_app_version() -> String {
    "6.46.0".to_string()
}
fn default_rtsp_bind() -> String {
    "0.0.0.0:8554".to_string()
}
const fn default_video_bitrate_kbps() -> u32 {
    DEFAULT_VIDEO_BITRATE_KBPS
}
fn default_metrics_bind() -> String {
    "127.0.0.1:9090".to_string()
}
fn default_admin_bind() -> String {
    "127.0.0.1:9091".to_string()
}
const fn default_segment_secs() -> u32 {
    2
}
const fn default_playlist_length() -> u32 {
    10
}

/// Per-camera mapping from an Arlo device to an output stream.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CameraConfig {
    /// Arlo cloud device id (opaque, copied from the Arlo app).
    pub arlo_device_id: CameraId,
    /// Output stream name (URL path component).
    pub stream_name: StreamName,
    /// Codec hint to skip first-stream auto-detection. The media adapter
    /// caches this on disk after the first attach.
    #[serde(default)]
    pub codec_hint: Option<Codec>,
    /// Cooldown / battery-protection knobs.
    #[serde(default)]
    pub cooldown: CooldownConfig,
    /// This camera's H.264 encoder, in place of `output.video_encoder`.
    #[serde(default)]
    pub video_encoder: Option<VideoEncoder>,
    /// This camera's bitrate in kbit/s, in place of `output.bitrate_kbps`.
    #[serde(default)]
    pub bitrate_kbps: Option<u32>,
}

impl CameraConfig {
    /// One entry per discovered device, as `[[cameras]]` would list them:
    /// a stream name from the device's name (unique among them), default
    /// cooldown, the output's encoder and bitrate. What an empty
    /// `[[cameras]]` serves.
    #[must_use]
    pub fn for_devices(devices: &[DiscoveredDevice]) -> Vec<Self> {
        let mut taken = std::collections::HashSet::new();
        devices
            .iter()
            .map(|device| Self {
                arlo_device_id: device.id.clone(),
                stream_name: StreamName::suggest_unique(&device.name, &device.id, &mut taken),
                codec_hint: None,
                cooldown: CooldownConfig::default(),
                video_encoder: None,
                bitrate_kbps: None,
            })
            .collect()
    }

    /// The encoder this camera uses: its own, else the output's.
    #[must_use]
    pub fn video_encoder_or(&self, output: &OutputConfig) -> VideoEncoder {
        self.video_encoder.unwrap_or(output.video_encoder)
    }

    /// The bitrate this camera uses: its own, else the output's.
    #[must_use]
    pub fn bitrate_kbps_or(&self, output: &OutputConfig) -> u32 {
        self.bitrate_kbps.unwrap_or(output.bitrate_kbps)
    }
}

/// Cooldown and battery-protection knobs per camera.
///
/// See architecture doc §"Refined cooldown" for the trade-off
/// rationale behind the three caps.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CooldownConfig {
    /// Hold-live debounce after the last motion event, in seconds.
    /// A new motion within this window resets the timer.
    #[serde(default = "default_debounce")]
    pub debounce_secs: u64,
    /// Hard cap on continuous live duration, in seconds. Forces a
    /// return to idle even under sustained motion (battery protection).
    #[serde(default = "default_max_continuous_live")]
    pub max_continuous_live: u64,
    /// Total live-stream seconds allowed per day. `0` disables the
    /// quota. Once exhausted the camera enters `BatteryProtect` until
    /// `budget_reset`.
    #[serde(default)]
    pub daily_live_budget: u64,
    /// Local-time clock at which `daily_live_budget` resets. Format is
    /// `HH:MM`, parsed and validated in `streamer-app`.
    #[serde(default = "default_budget_reset")]
    pub budget_reset: String,
    /// How often, in seconds, a relay of the user's app view (ADR 0007)
    /// lets go of the stream to learn whether the app still views: our
    /// session keeps the camera streaming, so the camera can only report
    /// `idle` once we release it. No report within a few seconds means
    /// the view goes on and the relay resumes. `0` never probes and caps
    /// the relay at `max_continuous_live` instead.
    #[serde(default = "default_user_view_probe")]
    pub user_view_probe_secs: u64,
    /// How long a session started by a manual wake (`POST
    /// /admin/cameras/{id}/wake`, MQTT) is held, in seconds, counted from
    /// the moment the live picture is attached. Motion silence
    /// (`debounce_secs`) does not end such a session; `idle`, the daily
    /// budget and a lost source still do. Never longer than
    /// `max_continuous_live`. The default is the session length the web
    /// viewer counts down (5 minutes).
    #[serde(default = "default_manual_live")]
    pub manual_live_secs: u64,
}

impl Default for CooldownConfig {
    fn default() -> Self {
        Self {
            debounce_secs: default_debounce(),
            max_continuous_live: default_max_continuous_live(),
            daily_live_budget: 0,
            budget_reset: default_budget_reset(),
            user_view_probe_secs: default_user_view_probe(),
            manual_live_secs: default_manual_live(),
        }
    }
}

/// Longest value accepted for any cooldown duration or quota: one day.
pub const MAX_COOLDOWN_SECS: u64 = 86_400;

impl CooldownConfig {
    /// Range-check the cooldown values. `debounce_secs` and
    /// `max_continuous_live` must be `1..=MAX_COOLDOWN_SECS` (zero would
    /// tear every session down right after attach, the churn the cap
    /// exists to prevent); `daily_live_budget` and `user_view_probe_secs`
    /// may be `0` (disabled) up to the same ceiling.
    ///
    /// # Errors
    ///
    /// [`DomainError::InvalidConfig`] naming the camera and the field.
    pub fn validate(&self, camera: &CameraId) -> Result<(), DomainError> {
        let bounded = |name: &str, value: u64, min: u64| {
            if (min..=MAX_COOLDOWN_SECS).contains(&value) {
                Ok(())
            } else {
                Err(DomainError::InvalidConfig(format!(
                    "camera {camera}: cooldown.{name} = {value} is outside {min}..={MAX_COOLDOWN_SECS} seconds"
                )))
            }
        };
        bounded("debounce_secs", self.debounce_secs, 1)?;
        bounded("max_continuous_live", self.max_continuous_live, 1)?;
        bounded("manual_live_secs", self.manual_live_secs, 1)?;
        bounded("daily_live_budget", self.daily_live_budget, 0)?;
        bounded("user_view_probe_secs", self.user_view_probe_secs, 0)
    }
}

impl StreamerConfig {
    /// Every `*password_env` names an environment variable.
    fn validate_password_envs(&self) -> Result<(), DomainError> {
        validate_env_name("arlo.password_env", &self.arlo.password_env)?;
        self.arlo.validate_identity()?;
        if let MfaConfig::Email(EmailMfaConfig {
            password_env: Some(name),
            ..
        }) = &self.arlo.mfa
        {
            validate_env_name("arlo.mfa.password_env", name)?;
        }
        if let Some(name) = self.mqtt.as_ref().and_then(|m| m.password_env.as_deref()) {
            validate_env_name("mqtt.password_env", name)?;
        }
        Ok(())
    }

    /// Cross-field checks the parser cannot express: no two cameras may
    /// share an `arlo_device_id` (the second would replace the first's
    /// routes) or a `stream_name` (the second would replace the first's
    /// RTSP mount and share its HLS directory), every cooldown and HLS
    /// value must be in range, and the three listen addresses must parse.
    /// Called by the loader so a bad file fails the boot before anything
    /// is spawned (or any Arlo login).
    ///
    /// # Errors
    ///
    /// [`DomainError::InvalidConfig`] describing the first problem found.
    pub fn validate(&self) -> Result<(), DomainError> {
        let mut ids = std::collections::HashSet::new();
        let mut names = std::collections::HashSet::new();
        for camera in &self.cameras {
            if !ids.insert(&camera.arlo_device_id) {
                return Err(DomainError::InvalidConfig(format!(
                    "duplicate [[cameras]] arlo_device_id {}",
                    camera.arlo_device_id
                )));
            }
            if !names.insert(camera.stream_name.as_str()) {
                return Err(DomainError::InvalidConfig(format!(
                    "duplicate [[cameras]] stream_name {} (camera {})",
                    camera.stream_name.as_str(),
                    camera.arlo_device_id
                )));
            }
            camera.cooldown.validate(&camera.arlo_device_id)?;
            if let Some(kbps) = camera.bitrate_kbps {
                validate_bitrate(
                    &format!("cameras.{}.bitrate_kbps", camera.arlo_device_id),
                    kbps,
                )?;
            }
        }
        validate_bitrate("output.bitrate_kbps", self.output.bitrate_kbps)?;
        self.validate_password_envs()?;
        if let Some(mqtt) = &self.mqtt {
            mqtt.validate()?;
        }
        if let Some(hls) = &self.output.hls {
            hls.validate()?;
        }
        if self.output.dash.is_some() {
            return Err(DomainError::InvalidConfig(
                "[output.dash] was removed in 0.3.0: GStreamer cannot write DASH that \
                 browsers play without gst-plugins-rs (ADR 0006). Delete the table; \
                 [output.hls] serves browsers and Home Assistant"
                    .to_string(),
            ));
        }
        for (name, bind) in [
            ("output.rtsp.bind", &self.output.rtsp.bind),
            ("output.metrics_bind", &self.output.metrics_bind),
            ("output.admin_bind", &self.output.admin_bind),
        ] {
            bind.parse::<std::net::SocketAddr>().map_err(|_| {
                DomainError::InvalidConfig(format!(
                    "{name} = '{bind}' is not an address:port (e.g. 127.0.0.1:9090)"
                ))
            })?;
        }
        Ok(())
    }
}

/// A bitrate inside [`MIN_VIDEO_BITRATE_KBPS`]..=[`MAX_VIDEO_BITRATE_KBPS`].
fn validate_bitrate(name: &str, kbps: u32) -> Result<(), DomainError> {
    if (MIN_VIDEO_BITRATE_KBPS..=MAX_VIDEO_BITRATE_KBPS).contains(&kbps) {
        return Ok(());
    }
    Err(DomainError::InvalidConfig(format!(
        "{name} = {kbps} is outside {MIN_VIDEO_BITRATE_KBPS}..={MAX_VIDEO_BITRATE_KBPS} kbit/s"
    )))
}

const fn default_debounce() -> u64 {
    60
}
const fn default_max_continuous_live() -> u64 {
    300
}
const fn default_manual_live() -> u64 {
    300
}
const fn default_user_view_probe() -> u64 {
    60
}
fn default_budget_reset() -> String {
    "00:00".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The shipped example must always parse: it is the first thing a new
    /// user runs, and a stale key there is a boot failure in production.
    /// A password pasted where its variable's name goes was echoed in the
    /// boot error (third sweep, S3-L8): refused without the value.
    #[test]
    fn a_password_env_that_is_no_variable_name_is_refused_without_its_value() {
        let raw = include_str!("../../../config/streamer.example.toml");
        let mut cfg: StreamerConfig = toml::from_str(raw).expect("parses");
        cfg.validate().expect("the example validates");
        for bad in ["hunter2 pass!", "9STARTS_WITH_DIGIT", ""] {
            cfg.arlo.password_env = bad.to_string();
            let err = cfg.validate().unwrap_err().to_string();
            assert!(err.contains("arlo.password_env"), "{err}");
            assert!(
                bad.is_empty() || !err.contains(bad),
                "the value is not echoed: {err}"
            );
        }
        cfg.arlo.password_env = "ARLO_PASSWORD".to_string();
        cfg.mqtt = Some(
            toml::from_str(
                "url = \"mqtt://broker\"\nusername = \"arlo\"\npassword_env = \"s3cret value\"",
            )
            .expect("mqtt"),
        );
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("mqtt.password_env") && !err.contains("s3cret"),
            "{err}"
        );
    }

    fn example_arlo() -> ArloConfig {
        let raw = include_str!("../../../config/streamer.example.toml");
        let cfg: StreamerConfig = toml::from_str(raw).expect("parses");
        cfg.arlo
    }

    #[test]
    fn the_identity_file_defaults_to_a_neighbour_of_the_session_cache() {
        let arlo = example_arlo();
        assert_eq!(
            arlo.identity_file(),
            PathBuf::from("/var/lib/arlo-streamer/identity.json")
        );
        assert_eq!(arlo.session_refresh(), Some(Duration::from_secs(90 * 60)));
    }

    #[test]
    fn the_environment_overrides_the_arlo_paths_agent_and_refresh() {
        let mut arlo = example_arlo();
        arlo.apply_env(|name| {
            Some(
                match name {
                    ENV_SESSION_CACHE_PATH => "/data/state/session.json",
                    ENV_IDENTITY_PATH => "/data/id/identity.json",
                    ENV_USER_AGENT => " Mozilla/5.0 Chrome/150.0.0.0 ",
                    ENV_SESSION_REFRESH_MINS => "0",
                    other => panic!("unexpected lookup: {other}"),
                }
                .to_string(),
            )
        })
        .expect("applies");
        assert_eq!(
            arlo.session_cache_path,
            PathBuf::from("/data/state/session.json")
        );
        assert_eq!(
            arlo.identity_file(),
            PathBuf::from("/data/id/identity.json")
        );
        assert_eq!(
            arlo.user_agent.as_deref(),
            Some("Mozilla/5.0 Chrome/150.0.0.0")
        );
        assert_eq!(arlo.session_refresh(), None, "0 turns the refresh off");
    }

    #[test]
    fn blank_overrides_are_ignored_and_a_bad_number_is_refused() {
        let mut arlo = example_arlo();
        arlo.apply_env(|_| Some("  ".to_string())).expect("applies");
        assert_eq!(
            arlo.session_cache_path,
            PathBuf::from("/var/lib/arlo-streamer/session.json")
        );
        assert_eq!(arlo.user_agent, None);
        let err = arlo
            .apply_env(|name| (name == ENV_SESSION_REFRESH_MINS).then(|| "soon".to_string()))
            .unwrap_err();
        assert!(err.to_string().contains(ENV_SESSION_REFRESH_MINS));
    }

    #[test]
    fn an_unusable_identity_setting_is_refused_at_load() {
        let raw = include_str!("../../../config/streamer.example.toml");
        let good: StreamerConfig = toml::from_str(raw).expect("parses");
        for ua in ["", "curl/8.0", "Chrome/x", "Chrome/153\r\nX-Evil: 1"] {
            let mut cfg = good.clone();
            cfg.arlo.user_agent = Some(ua.to_string());
            assert!(cfg.validate().is_err(), "{ua:?}");
        }
        let mut cfg = good.clone();
        cfg.arlo.identity_path = Some(cfg.arlo.session_cache_path.clone());
        assert!(cfg.validate().is_err(), "one file cannot be both");
        for (mins, ok) in [
            (0, true),
            (9, false),
            (10, true),
            (1440, true),
            (1441, false),
        ] {
            let mut cfg = good.clone();
            cfg.arlo.session_refresh_mins = mins;
            assert_eq!(cfg.validate().is_ok(), ok, "{mins}");
        }
    }

    #[test]
    fn example_config_file_parses_matching_documented_defaults() {
        let raw = include_str!("../../../config/streamer.example.toml");
        let cfg: StreamerConfig = toml::from_str(raw).expect("example config must parse");

        assert_eq!(cfg.arlo.email, "owner@example.com");
        assert_eq!(cfg.arlo.password_env, "ARLO_PASSWORD");
        match &cfg.arlo.mfa {
            MfaConfig::Email(email) => {
                assert_eq!(email.host.as_deref(), Some("imap.example.com"));
                assert_eq!(email.password_env.as_deref(), Some("ARLO_IMAP_PASSWORD"));
                assert_eq!(email.port, default_imap_port());
            }
            other => panic!("example should ship email MFA, got {other:?}"),
        }
        assert_eq!(cfg.webrtc.ice_address_family, IceAddressFamily::default());
        assert_eq!(
            cfg.webrtc.live_stall_timeout_secs,
            DEFAULT_LIVE_STALL_TIMEOUT_SECS
        );
        assert_eq!(cfg.output.video_encoder, VideoEncoder::default());
        assert_eq!(cfg.output.rtsp.bind, default_rtsp_bind());
        assert_eq!(cfg.output.metrics_bind, default_metrics_bind());
        assert_eq!(cfg.output.admin_bind, default_admin_bind());
        assert!(cfg.output.hls.is_none() && cfg.output.dash.is_none());

        assert_eq!(cfg.cameras.len(), 1);
        let cam = &cfg.cameras[0];
        assert_eq!(cam.stream_name.as_str(), "front_door");
        assert!(cam.codec_hint.is_none());
        assert_eq!(cam.cooldown.debounce_secs, default_debounce());
        assert_eq!(
            cam.cooldown.max_continuous_live,
            default_max_continuous_live()
        );
        assert_eq!(cam.cooldown.daily_live_budget, 0);
        assert_eq!(cam.cooldown.budget_reset, default_budget_reset());
    }

    #[test]
    fn video_encoder_parses_lowercase_and_defaults_to_auto() {
        #[derive(Deserialize)]
        struct W {
            #[serde(default)]
            e: VideoEncoder,
        }
        assert_eq!(VideoEncoder::default(), VideoEncoder::Auto);
        assert_eq!(toml::from_str::<W>("").unwrap().e, VideoEncoder::Auto);
        for (name, want) in [
            ("auto", VideoEncoder::Auto),
            ("x264", VideoEncoder::X264),
            ("va", VideoEncoder::Va),
            ("vaapi", VideoEncoder::Vaapi),
            ("v4l2", VideoEncoder::V4l2),
            ("nvenc", VideoEncoder::Nvenc),
        ] {
            assert_eq!(
                toml::from_str::<W>(&format!("e = \"{name}\"")).unwrap().e,
                want
            );
        }
        assert!(toml::from_str::<W>("e = \"qsv\"").is_err());
        assert!(toml::from_str::<W>("e = \"X264\"").is_err());
    }

    #[test]
    fn unknown_keys_are_rejected_in_every_table() {
        for (table, key) in [
            ("[arlo]", "emial"),
            ("[arlo.mfa]", "pasword_env"),
            ("[webrtc]", "live_stall_timeout_sec"),
            ("[output]", "video_encodr"),
            ("[output.rtsp]", "bindd"),
            ("[cameras.cooldown]", "daily_live_budgetx"),
        ] {
            let raw = include_str!("../../../config/streamer.example.toml").to_string();
            let patched = raw.replacen(table, &format!("{table}\n{key} = \"x\""), 1);
            let err = toml::from_str::<StreamerConfig>(&patched).expect_err(key);
            assert!(err.to_string().contains(key), "{key}: {err}");
        }
    }

    #[test]
    fn validate_accepts_the_example_and_refuses_duplicates_and_ranges() {
        let raw = include_str!("../../../config/streamer.example.toml").to_string();
        let cfg: StreamerConfig = toml::from_str(&raw).expect("parses");
        cfg.validate().expect("the example validates");

        let mut dup_id = cfg.clone();
        dup_id.cameras.push(cfg.cameras[0].clone());
        assert!(
            dup_id
                .validate()
                .unwrap_err()
                .to_string()
                .contains("arlo_device_id")
        );

        let mut dup_name = cfg.clone();
        let mut second = cfg.cameras[0].clone();
        second.arlo_device_id = CameraId::new("OTHER");
        dup_name.cameras.push(second);
        assert!(
            dup_name
                .validate()
                .unwrap_err()
                .to_string()
                .contains("stream_name")
        );

        let mut zero_cap = cfg.clone();
        zero_cap.cameras[0].cooldown.max_continuous_live = 0;
        assert!(
            zero_cap
                .validate()
                .unwrap_err()
                .to_string()
                .contains("max_continuous_live")
        );

        let mut huge_budget = cfg.clone();
        huge_budget.cameras[0].cooldown.daily_live_budget = MAX_COOLDOWN_SECS + 1;
        assert!(
            huge_budget
                .validate()
                .unwrap_err()
                .to_string()
                .contains("daily_live_budget")
        );

        let mut probe_off = cfg;
        probe_off.cameras[0].cooldown.user_view_probe_secs = 0;
        probe_off
            .validate()
            .expect("0 disables the probe and is allowed");
    }

    #[test]
    fn cooldown_default_matches_documented_values() {
        let c = CooldownConfig::default();
        assert_eq!(c.debounce_secs, 60);
        assert_eq!(c.max_continuous_live, 300);
        assert_eq!(c.manual_live_secs, 300);
        assert_eq!(c.daily_live_budget, 0);
        assert_eq!(c.budget_reset, "00:00");
        assert_eq!(c.user_view_probe_secs, 60);
    }

    #[test]
    fn parses_minimal_streamer_config() {
        // Only required fields; everything else uses defaults.
        let toml_input = r#"
            [arlo]
            email              = "owner@example.com"
            password_env       = "ARLO_PASSWORD"
            session_cache_path = "/tmp/session.json"

            [arlo.mfa]
            kind         = "email"
            host         = "imap.example.com"
            user         = "u@example.com"
            password_env = "ARLO_IMAP_PW"

            [output.rtsp]

            [[cameras]]
            arlo_device_id = "ABCD"
            stream_name    = "front_door"
        "#;
        let cfg: StreamerConfig = toml::from_str(toml_input).expect("valid minimal config");
        assert_eq!(cfg.cameras.len(), 1);
        assert_eq!(cfg.cameras[0].stream_name.as_str(), "front_door");
        assert_eq!(cfg.output.rtsp.bind, "0.0.0.0:8554");
        assert!(cfg.output.hls.is_none());
        assert!(cfg.output.dash.is_none());
        match &cfg.arlo.mfa {
            MfaConfig::Email(email_cfg) => {
                assert_eq!(email_cfg.host.as_deref(), Some("imap.example.com"));
                assert_eq!(email_cfg.port, 993);
            }
            MfaConfig::Sms(_) | MfaConfig::Push(_) => panic!("expected email mfa"),
        }
    }

    #[test]
    fn parses_email_mfa_with_provider_shortcut() {
        let toml_input = r#"
            [arlo]
            email              = "owner@example.com"
            password_env       = "ARLO_PASSWORD"
            session_cache_path = "/tmp/session.json"

            [arlo.mfa]
            kind         = "email"
            provider     = "gmail"
            user         = "u@example.com"
            password_env = "ARLO_IMAP_PW"

            [output.rtsp]
        "#;
        let cfg: StreamerConfig = toml::from_str(toml_input).expect("valid provider config");
        match &cfg.arlo.mfa {
            MfaConfig::Email(email_cfg) => {
                assert_eq!(email_cfg.provider.as_deref(), Some("gmail"));
                assert_eq!(email_cfg.host, None);
                assert_eq!(email_cfg.user.as_deref(), Some("u@example.com"));
                assert_eq!(email_cfg.port, 993);
            }
            MfaConfig::Sms(_) | MfaConfig::Push(_) => panic!("expected email mfa"),
        }
    }

    #[test]
    fn parses_push_mfa_with_default_timing() {
        let toml_input = r#"
            [arlo]
            email              = "owner@example.com"
            password_env       = "ARLO_PASSWORD"
            session_cache_path = "/tmp/session.json"

            [arlo.mfa]
            kind = "push"

            [output.rtsp]
        "#;
        let cfg: StreamerConfig = toml::from_str(toml_input).expect("valid push config");
        match &cfg.arlo.mfa {
            MfaConfig::Push(push) => {
                assert_eq!(push.poll_interval_secs, 3);
                assert_eq!(push.timeout_secs, 120);
            }
            MfaConfig::Email(_) | MfaConfig::Sms(_) => panic!("expected push mfa"),
        }
    }

    #[test]
    fn parses_push_mfa_with_explicit_timing() {
        let toml_input = r#"
            [arlo]
            email              = "owner@example.com"
            password_env       = "ARLO_PASSWORD"
            session_cache_path = "/tmp/session.json"

            [arlo.mfa]
            kind              = "push"
            poll_interval_secs = 5
            timeout_secs       = 90

            [output.rtsp]
        "#;
        let cfg: StreamerConfig = toml::from_str(toml_input).expect("valid push config");
        match &cfg.arlo.mfa {
            MfaConfig::Push(push) => {
                assert_eq!(push.poll_interval_secs, 5);
                assert_eq!(push.timeout_secs, 90);
            }
            MfaConfig::Email(_) | MfaConfig::Sms(_) => panic!("expected push mfa"),
        }
    }

    #[test]
    fn webrtc_defaults_to_dual_stack_when_absent() {
        // Config with no [webrtc] section falls back to the default
        // (dual-stack ICE) — this is the migration path for existing
        // deployments.
        let toml_input = r#"
            [arlo]
            email              = "u@example.com"
            password_env       = "ARLO_PW"
            session_cache_path = "/tmp/session.json"

            [arlo.mfa]
            kind = "sms"

            [output.rtsp]

            [[cameras]]
            arlo_device_id = "X"
            stream_name    = "front_door"
        "#;
        let cfg: StreamerConfig = toml::from_str(toml_input).expect("valid config");
        assert_eq!(cfg.webrtc.ice_address_family, IceAddressFamily::Dual);
        assert_eq!(
            cfg.webrtc.live_stall_timeout_secs,
            DEFAULT_LIVE_STALL_TIMEOUT_SECS
        );
    }

    #[test]
    fn webrtc_table_without_stall_key_uses_default_timeout() {
        // A `[webrtc]` table that predates the key (every config written
        // before ADR 0004) must keep booting with the default.
        let toml_input = r#"
            [arlo]
            email              = "u@example.com"
            password_env       = "ARLO_PW"
            session_cache_path = "/tmp/session.json"

            [arlo.mfa]
            kind = "sms"

            [output.rtsp]

            [webrtc]
            ice_address_family = "ipv4"

            [[cameras]]
            arlo_device_id = "X"
            stream_name    = "front_door"
        "#;
        let cfg: StreamerConfig = toml::from_str(toml_input).expect("valid config");
        assert_eq!(cfg.webrtc.ice_address_family, IceAddressFamily::Ipv4);
        assert_eq!(cfg.webrtc.live_stall_timeout(), Duration::from_secs(10));
    }

    #[test]
    fn webrtc_parses_live_stall_timeout_override() {
        #[derive(Deserialize)]
        struct W {
            webrtc: WebrtcConfig,
        }
        let w: W = toml::from_str("[webrtc]\nlive_stall_timeout_secs = 30").unwrap();
        assert_eq!(w.webrtc.live_stall_timeout(), Duration::from_secs(30));
        assert_eq!(w.webrtc.ice_address_family, IceAddressFamily::Dual);
    }

    #[test]
    fn hls_output_values_below_floor_are_raised_and_others_kept() {
        let low = HlsOutput {
            dir: PathBuf::from("/tmp/hls"),
            segment_secs: 0,
            playlist_length: 1,
        };
        assert_eq!(low.effective_segment_secs(), MIN_HLS_SEGMENT_SECS);
        assert_eq!(low.effective_playlist_length(), MIN_HLS_PLAYLIST_LENGTH);
        let ok = HlsOutput {
            dir: PathBuf::from("/tmp/hls"),
            segment_secs: 4,
            playlist_length: 6,
        };
        assert_eq!(
            (ok.effective_segment_secs(), ok.effective_playlist_length()),
            (4, 6)
        );
    }

    #[test]
    fn live_stall_timeout_below_floor_is_raised_to_floor() {
        let cfg = WebrtcConfig {
            live_stall_timeout_secs: 0,
            ..WebrtcConfig::default()
        };
        assert_eq!(
            cfg.live_stall_timeout(),
            Duration::from_secs(MIN_LIVE_STALL_TIMEOUT_SECS)
        );
        let at_floor = WebrtcConfig {
            live_stall_timeout_secs: MIN_LIVE_STALL_TIMEOUT_SECS,
            ..WebrtcConfig::default()
        };
        assert_eq!(
            at_floor.live_stall_timeout(),
            Duration::from_secs(MIN_LIVE_STALL_TIMEOUT_SECS)
        );
    }

    #[test]
    fn parses_ipv4_only_webrtc_section() {
        let toml_input = r#"
            [arlo]
            email              = "u@example.com"
            password_env       = "ARLO_PW"
            session_cache_path = "/tmp/session.json"

            [arlo.mfa]
            kind = "sms"

            [output.rtsp]

            [webrtc]
            ice_address_family = "ipv4"

            [[cameras]]
            arlo_device_id = "X"
            stream_name    = "front_door"
        "#;
        let cfg: StreamerConfig = toml::from_str(toml_input).expect("valid config");
        assert_eq!(cfg.webrtc.ice_address_family, IceAddressFamily::Ipv4);
    }

    #[test]
    fn rejects_unknown_ice_address_family_value() {
        let toml_input = r#"
            [arlo]
            email              = "u@example.com"
            password_env       = "ARLO_PW"
            session_cache_path = "/tmp/session.json"

            [arlo.mfa]
            kind = "sms"

            [output.rtsp]

            [webrtc]
            ice_address_family = "ipv6"

            [[cameras]]
            arlo_device_id = "X"
            stream_name    = "front_door"
        "#;
        let err = toml::from_str::<StreamerConfig>(toml_input).unwrap_err();
        assert!(
            err.to_string().to_lowercase().contains("ipv6"),
            "expected the unknown variant to surface in the error, got: {err}"
        );
    }

    #[test]
    fn rejects_invalid_stream_name_in_config() {
        let toml_input = r#"
            [arlo]
            email              = "u@example.com"
            password_env       = "ARLO_PW"
            session_cache_path = "/tmp/session.json"

            [arlo.mfa]
            kind = "sms"

            [output.rtsp]

            [[cameras]]
            arlo_device_id = "X"
            stream_name    = "has spaces"
        "#;
        let err = toml::from_str::<StreamerConfig>(toml_input).unwrap_err();
        assert!(err.to_string().contains("invalid stream name"));
    }

    /// `kind = "sms"` was a unit variant: serde skipped any other key, so
    /// IMAP settings left behind looked active.
    #[test]
    fn sms_mfa_refuses_stray_keys() {
        #[derive(Debug, Deserialize)]
        struct M {
            mfa: MfaConfig,
        }
        let ok: M = toml::from_str("[mfa]\nkind = \"sms\"").unwrap();
        assert!(matches!(ok.mfa, MfaConfig::Sms(_)));
        let err = toml::from_str::<M>("[mfa]\nkind = \"sms\"\nhost = \"imap.example.com\"")
            .expect_err("a stray key must be refused");
        assert!(err.to_string().contains("host"), "{err}");
    }

    /// `playlist_length + 2` wrapped near `u32::MAX` to "keep every
    /// segment".
    #[test]
    fn hls_values_above_their_ceiling_are_refused_and_clamped() {
        let hls = |segment_secs, playlist_length| HlsOutput {
            dir: PathBuf::from("/tmp/hls"),
            segment_secs,
            playlist_length,
        };
        assert!(
            hls(MAX_HLS_SEGMENT_SECS, MAX_HLS_PLAYLIST_LENGTH)
                .validate()
                .is_ok()
        );
        assert!(hls(MAX_HLS_SEGMENT_SECS + 1, 6).validate().is_err());
        let wrap = hls(2, u32::MAX - 1);
        assert!(
            wrap.validate()
                .unwrap_err()
                .to_string()
                .contains("playlist_length")
        );
        assert_eq!(wrap.effective_playlist_length(), MAX_HLS_PLAYLIST_LENGTH);
        assert_eq!(
            hls(u32::MAX, 6).effective_segment_secs(),
            MAX_HLS_SEGMENT_SECS
        );
    }

    /// What an empty `[[cameras]]` serves: every device, unique names,
    /// defaults everywhere else, and a config that validates.
    #[test]
    fn cameras_for_devices_name_each_device_uniquely_with_defaults() {
        let device = |id: &str, name: &str| DiscoveredDevice {
            id: CameraId::new(id),
            name: name.to_string(),
            kind: "camera".to_string(),
            model: None,
        };
        let devices = [
            device("CAM1", "Living Room"),
            device("CAM2", "Living room"),
            device("DB1", "🔔"),
        ];

        let cameras = CameraConfig::for_devices(&devices);

        let names: Vec<&str> = cameras.iter().map(|c| c.stream_name.as_str()).collect();
        assert_eq!(names, ["living-room", "living-room-2", "camera-db1"]);
        assert_eq!(cameras[2].arlo_device_id.as_str(), "DB1");
        assert!(
            cameras
                .iter()
                .all(|c| c.video_encoder.is_none() && c.bitrate_kbps.is_none())
        );

        let raw = include_str!("../../../config/streamer.example.toml");
        let mut cfg: StreamerConfig = toml::from_str(raw).expect("parses");
        cfg.cameras = cameras;
        cfg.validate().expect("an auto-filled config validates");
    }

    #[test]
    fn a_cameras_own_encoder_and_bitrate_override_the_outputs() {
        let raw = include_str!("../../../config/streamer.example.toml").to_string();
        let mut cfg: StreamerConfig = toml::from_str(&raw).expect("parses");
        assert_eq!(cfg.output.bitrate_kbps, DEFAULT_VIDEO_BITRATE_KBPS);
        let camera = cfg.cameras[0].clone();
        assert_eq!(
            camera.video_encoder_or(&cfg.output),
            cfg.output.video_encoder
        );
        assert_eq!(
            camera.bitrate_kbps_or(&cfg.output),
            DEFAULT_VIDEO_BITRATE_KBPS
        );

        let own: CameraConfig = toml::from_str(
            "arlo_device_id = \"CAM2\"\nstream_name = \"yard\"\n\
             video_encoder = \"va\"\nbitrate_kbps = 1000\n",
        )
        .expect("parses");
        assert_eq!(own.video_encoder_or(&cfg.output), VideoEncoder::Va);
        assert_eq!(own.bitrate_kbps_or(&cfg.output), 1000);
        cfg.cameras.push(own);
        cfg.validate().expect("in range");
    }

    #[test]
    fn a_bitrate_outside_the_range_is_refused_with_its_name() {
        let raw = include_str!("../../../config/streamer.example.toml");
        let cfg: StreamerConfig = toml::from_str(raw).expect("parses");
        for kbps in [MIN_VIDEO_BITRATE_KBPS - 1, MAX_VIDEO_BITRATE_KBPS + 1] {
            let mut bad = cfg.clone();
            bad.output.bitrate_kbps = kbps;
            let err = bad.validate().unwrap_err().to_string();
            assert!(err.contains("output.bitrate_kbps"), "{err}");

            let mut bad = cfg.clone();
            bad.cameras[0].bitrate_kbps = Some(kbps);
            let err = bad.validate().unwrap_err().to_string();
            assert!(err.contains(".bitrate_kbps"), "{err}");
            assert!(
                err.contains(bad.cameras[0].arlo_device_id.as_str()),
                "{err}"
            );
        }
        for kbps in [MIN_VIDEO_BITRATE_KBPS, MAX_VIDEO_BITRATE_KBPS] {
            let mut ok = cfg.clone();
            ok.output.bitrate_kbps = kbps;
            ok.cameras[0].bitrate_kbps = Some(kbps);
            ok.validate().expect("bounds are inclusive");
        }
    }

    fn mqtt(url: &str) -> MqttConfig {
        toml::from_str(&format!("url = \"{url}\"")).expect("parses")
    }

    #[test]
    fn mqtt_endpoint_reads_scheme_host_and_port_with_defaults() {
        let cases = [
            ("mqtt://broker.lan", false, "broker.lan", 1883),
            ("mqtts://broker.lan", true, "broker.lan", 8883),
            ("mqtt://10.0.0.5:1884/", false, "10.0.0.5", 1884),
            ("mqtts://[fd00::5]:9000", true, "fd00::5", 9000),
            ("mqtt://[::1]", false, "::1", 1883),
        ];
        for (url, tls, host, port) in cases {
            let endpoint = mqtt(url).endpoint().unwrap();
            assert_eq!(
                (endpoint.tls, endpoint.host.as_str(), endpoint.port),
                (tls, host, port),
                "{url}"
            );
        }
    }

    /// Credentials belong in `username` / `password_env`, never in the URL.
    #[test]
    fn mqtt_endpoint_refuses_other_schemes_credentials_paths_and_bad_ports() {
        for url in [
            "http://broker",
            "tcp://broker:1883",
            "mqtt://user:secret@broker",
            "mqtt://broker/topic",
            "mqtt://broker?x=1",
            "mqtt://broker:notaport",
            "mqtt://broker:70000",
            "mqtt://",
            "mqtt://[fd00::5",
        ] {
            let err = mqtt(url).endpoint().unwrap_err().to_string();
            assert!(err.contains("mqtt.url"), "{url}: {err}");
            assert!(!err.contains("secret"), "{url}: {err}");
        }
    }

    #[test]
    fn mqtt_defaults_and_topic_rules() {
        let config = mqtt("mqtt://broker");
        assert_eq!(config.base_topic, "arlo-camera-streamer");
        assert_eq!(config.discovery_prefix, "homeassistant");
        assert!(!config.thumbnails, "thumbnails are opt-in");
        config.validate().expect("defaults validate");

        let off = MqttConfig {
            discovery_prefix: String::new(),
            ..config.clone()
        };
        off.validate().expect("an empty prefix turns discovery off");
        for (field, bad) in [
            ("base", "a/#"),
            ("base", "a/+/b"),
            ("base", "/a"),
            ("base", ""),
            ("disc", "ha/"),
        ] {
            let candidate = if field == "base" {
                MqttConfig {
                    base_topic: bad.to_string(),
                    ..config.clone()
                }
            } else {
                MqttConfig {
                    discovery_prefix: bad.to_string(),
                    ..config.clone()
                }
            };
            assert!(candidate.validate().is_err(), "{field} = {bad:?}");
        }
        let password_alone = MqttConfig {
            password_env: Some("PW".to_string()),
            ..config
        };
        assert!(password_alone.validate().is_err());
    }

    /// 0.3.0 removed DASH: a config that still has the table is told what
    /// to do, instead of serde's bare "unknown field".
    #[test]
    fn a_config_with_the_removed_dash_table_is_refused_with_the_way_out() {
        let raw = include_str!("../../../config/streamer.example.toml").to_string()
            + "\n[output.dash]\ndir = \"/var/dash\"\nsegment_secs = 2\n";
        let cfg: StreamerConfig = toml::from_str(&raw).expect("still parses");

        let err = cfg.validate().unwrap_err().to_string();

        assert!(err.contains("[output.dash] was removed"), "{err}");
        assert!(err.contains("Delete the table"), "{err}");
        assert!(
            !toml::to_string(&cfg).expect("serializes").contains("dash"),
            "never written back"
        );
    }

    /// The binds used to be parsed after the Arlo login, in the tasks that
    /// serve them; a typo surfaced late or not at all.
    #[test]
    fn validate_refuses_a_listen_address_that_does_not_parse() {
        let raw = include_str!("../../../config/streamer.example.toml");
        let cfg: StreamerConfig = toml::from_str(raw).expect("parses");
        for (patch, name) in [
            (|c: &mut StreamerConfig| c.output.metrics_bind = "localhost:9090".into())
                as fn(&mut StreamerConfig),
            |c: &mut StreamerConfig| c.output.admin_bind = "0.0.0.0".into(),
            |c: &mut StreamerConfig| c.output.rtsp.bind = "8554".into(),
        ]
        .into_iter()
        .zip(["metrics_bind", "admin_bind", "rtsp.bind"])
        {
            let mut bad = cfg.clone();
            patch(&mut bad);
            let err = bad.validate().expect_err(name).to_string();
            assert!(err.contains(name), "{err}");
        }
    }
}
