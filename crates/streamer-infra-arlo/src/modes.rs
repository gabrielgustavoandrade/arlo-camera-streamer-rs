//! [`ModeControl`] over the v3 automation API: the Arlo app's "Arm Away",
//! "Arm Home" and "Standby", on the daemon's one logged-in session.
//!
//! **Which device.** Modes belong to a *location*, found through its
//! gateway devices. The adapter takes the configured cameras in order,
//! uses each one's `parent_id` (the camera itself when it has no base
//! station, as self-hosted cameras do) and keeps the first that a
//! location lists. Owned locations are preferred; a shared one is used
//! only if it names the gateway. Only one location is switched.
//!
//! **Requests** are sent here through the client's `execute_request` (its
//! session, transport and rate-limit retry), because arlo-rs 0.3.4 reads
//! only one of the location shapes and ignores the body of the `PUT`.
//! The shapes and the write follow the reference clients:
//!
//! * locations: a bare array, `locations`, `userLocations` +
//!   `sharedLocations` (pyaarlo) or any other group of them (Scrypted),
//!   with `locationId` or `id`;
//! * write: `PUT activeMode?locationId=L&revision=R` with
//!   `{"mode": "armAway"}` (pyaarlo, Scrypted). `R` is the revision just
//!   read (pyaarlo, arlo-rs). Scrypted sends `R + 1`: that is tried only
//!   if Arlo rejects `R` as stale and a new read still shows `R`;
//! * headers: both reference clients also send `x-forwarded-user`, which
//!   arlo-rs has no public way to add. It is **not** sent.
//!
//! **Errors are fixed text plus numbers.** Arlo's own words never enter an
//! [`AdminError`]: errors are logged, and the bridge restarts the daemon
//! on some of Arlo's phrases ("Your session has expired").

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arlo_rs::client::{ArloClient, ArloEndpoints};
use arlo_rs::error::ArloError;
use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::time::Instant;
use tracing::{info, warn};

use streamer_domain::admin::{AdminError, ArmMode, ModeState};
use streamer_domain::camera::CameraId;
use streamer_domain::error::sanitize_reason;
use streamer_domain::port::ModeControl;

use crate::device_registry::DeviceRegistry;
use crate::session::ArloSession;

const ACTIVE_MODE_PATH: &str = "/hmsweb/automation/v3/activeMode";
/// `mode` value of an `activeMode` that selects per-device custom modes.
const CUSTOM: &str = "custom";
/// Bound of one read, or of one change up to the `PUT`'s answer.
const ARLO_TIMEOUT: Duration = Duration::from_secs(20);
/// Bound of the reads after a change.
const READ_BACK_TIMEOUT: Duration = Duration::from_secs(5);
/// Wait before the second read when the first still shows the old mode.
const READ_BACK_DELAY: Duration = Duration::from_secs(1);
/// A change is refused this soon after the previous one.
const MIN_CHANGE_INTERVAL: Duration = Duration::from_secs(5);
/// How long a read is answered from memory.
const READ_TTL: Duration = Duration::from_secs(12);
/// How long a first failed read is answered from memory; doubles with each
/// further failure.
const FAILURE_TTL: Duration = Duration::from_secs(15);
/// Longest memory of a failure; also the one after a rate limit.
const FAILURE_TTL_MAX: Duration = Duration::from_secs(300);

/// The Arlo calls the adapter makes. Bodies are raw responses.
#[async_trait]
pub(crate) trait ArloModeApi: Send + Sync {
    /// The account's locations.
    async fn locations_body(&self) -> Result<String, ArloError>;
    /// The `activeMode` of a location.
    async fn active_mode_body(&self, location_id: &str) -> Result<String, ArloError>;
    /// The display name of `gateway_id`'s custom mode `uuid`.
    async fn custom_mode_name(
        &self,
        location_id: &str,
        gateway_id: &str,
        uuid: &str,
    ) -> Result<Option<String>, ArloError>;
    /// `PUT` the location's active mode.
    async fn put_mode(
        &self,
        location_id: &str,
        revision: u64,
        mode: &str,
    ) -> Result<String, ArloError>;
}

/// The id goes into a URL: refuse anything but a plain one.
fn plain_id(id: &str) -> Result<&str, ArloError> {
    if is_plain_id(id) {
        Ok(id)
    } else {
        Err(ArloError::ParseError("unusable id".into()))
    }
}

fn is_plain_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn locations_url(host: &str, user_id: &str) -> String {
    format!("{host}/hmsdevicemanagement/users/{user_id}/locations")
}

fn active_mode_url(host: &str, location_id: &str) -> String {
    format!("{host}{ACTIVE_MODE_PATH}?locationId={location_id}")
}

#[async_trait]
impl ArloModeApi for ArloClient {
    async fn locations_body(&self) -> Result<String, ArloError> {
        let user_id = self
            .user_id()
            .ok_or_else(|| ArloError::AuthError("no session".into()))?;
        let url = locations_url(&ArloEndpoints::default().api_host, plain_id(user_id)?);
        self.execute_request::<()>(reqwest::Method::GET, &url, None)
            .await
    }

    async fn active_mode_body(&self, location_id: &str) -> Result<String, ArloError> {
        let url = active_mode_url(&ArloEndpoints::default().api_host, plain_id(location_id)?);
        self.execute_request::<()>(reqwest::Method::GET, &url, None)
            .await
    }

    async fn custom_mode_name(
        &self,
        location_id: &str,
        gateway_id: &str,
        uuid: &str,
    ) -> Result<Option<String>, ArloError> {
        let config = self.get_automation_config(location_id).await?;
        Ok(config
            .custom_mode_name(gateway_id, uuid)
            .map(str::to_string))
    }

    async fn put_mode(
        &self,
        location_id: &str,
        revision: u64,
        mode: &str,
    ) -> Result<String, ArloError> {
        let url = format!(
            "{}&revision={revision}",
            active_mode_url(&ArloEndpoints::default().api_host, plain_id(location_id)?)
        );
        self.execute_request(reqwest::Method::PUT, &url, Some(&json!({ "mode": mode })))
            .await
    }
}

/// A number, sent as a number or as digits.
fn number(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| value.as_str().and_then(|s| s.parse().ok()))
}

/// The response's JSON, or the failure it reports inside an HTTP 200
/// (`success: false`, or a `meta.code` other than 200).
fn envelope(body: &str) -> Result<Value, ArloError> {
    let value: Value = serde_json::from_str(body)
        .map_err(|_| ArloError::ParseError("response is not JSON".into()))?;
    let code = value.pointer("/meta/code").and_then(number);
    let failed = value.get("success").and_then(Value::as_bool) == Some(false)
        || code.is_some_and(|c| c != 200);
    if !failed {
        return Ok(value);
    }
    let error = value
        .pointer("/meta/error")
        .or_else(|| value.pointer("/data/error"))
        .and_then(number)
        .and_then(|n| u32::try_from(n).ok());
    let message = value
        .pointer("/meta/message")
        .or_else(|| value.pointer("/data/message"))
        .or_else(|| value.pointer("/data/reason"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    Err(ArloError::ApiError {
        code: code.and_then(|c| i32::try_from(c).ok()).unwrap_or(0),
        error,
        message,
    })
}

/// The refusal inside a response that came with an HTTP 200, if any.
pub(crate) fn refused_in_envelope(body: &str) -> Option<ArloError> {
    envelope(body)
        .err()
        .filter(|e| matches!(e, ArloError::ApiError { .. }))
}

/// One location of the account.
#[derive(Debug, PartialEq, Eq)]
struct Location {
    id: String,
    gateways: Vec<String>,
    shared: bool,
}

impl Location {
    /// Gateways are listed bare or as `"<userId>_<deviceId>"`.
    fn hosts(&self, device_id: &str) -> bool {
        let suffix = format!("_{device_id}");
        self.gateways
            .iter()
            .any(|g| g == device_id || g.ends_with(&suffix))
    }
}

/// Parse every location response shape the reference clients handle.
fn parse_locations(body: &str) -> Result<Vec<Location>, ArloError> {
    let value = envelope(body)?;
    let data = value.get("data").unwrap_or(&value);
    let groups: Vec<(bool, &Vec<Value>)> = match data {
        Value::Array(items) => vec![(false, items)],
        Value::Object(map) => map
            .iter()
            .filter_map(|(key, v)| {
                let shared = key.to_ascii_lowercase().contains("shared");
                v.as_array().map(|items| (shared, items))
            })
            .collect(),
        _ => Vec::new(),
    };
    if groups.is_empty() {
        return Err(ArloError::ParseError("no location list".into()));
    }
    let mut locations = Vec::new();
    for (shared, items) in groups {
        for item in items {
            let Some(id) = item
                .get("locationId")
                .or_else(|| item.get("id"))
                .and_then(Value::as_str)
                .filter(|id| is_plain_id(id))
            else {
                continue;
            };
            let gateways = item
                .get("gatewayDeviceIds")
                .and_then(Value::as_array)
                .map(|list| {
                    list.iter()
                        .filter_map(|g| g.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            locations.push(Location {
                id: id.to_string(),
                gateways,
                shared,
            });
        }
    }
    Ok(locations)
}

/// The location of `gateway_id`: one that names it (owned before shared),
/// or, only when Arlo lists no gateways anywhere, the first owned one.
/// Never "some other location".
fn pick_location<'a>(locations: &'a [Location], gateway_id: &str) -> Option<&'a Location> {
    let hosting = |shared: bool| {
        locations
            .iter()
            .find(|l| l.shared == shared && l.hosts(gateway_id))
    };
    hosting(false).or_else(|| hosting(true)).or_else(|| {
        locations
            .iter()
            .all(|l| l.gateways.is_empty())
            .then(|| locations.iter().find(|l| !l.shared))
            .flatten()
    })
}

/// What an `activeMode` response says.
#[derive(Debug, PartialEq, Eq)]
struct ActiveMode {
    /// `properties.mode`: a standard mode, a legacy id or `custom`.
    mode: Option<String>,
    /// The gateway's custom mode uuid when `mode` is `custom`.
    custom: Option<String>,
    revision: Option<u64>,
}

/// Parse both shapes seen in the wild: `data` keyed by automation id (the
/// location's own entry, or the only one), or `data` being the entry itself
/// (what pyaarlo reads).
fn parse_active_mode(
    body: &str,
    location_id: &str,
    gateway_id: &str,
) -> Result<ActiveMode, ArloError> {
    let unknown = || ArloError::ParseError("unrecognised active mode".into());
    let value = envelope(body)?;
    let data = value
        .get("data")
        .unwrap_or(&value)
        .as_object()
        .ok_or_else(unknown)?;
    let entry = if let Some(entry) = data.get(location_id) {
        entry.as_object().ok_or_else(unknown)?
    } else if data.contains_key("properties") {
        data
    } else if data.len() == 1 {
        data.values()
            .next()
            .and_then(Value::as_object)
            .ok_or_else(unknown)?
    } else {
        return Err(unknown());
    };
    let properties = entry.get("properties");
    let text = |v: &Value| v.as_str().map(str::to_string);
    let suffix = format!("_{gateway_id}");
    let custom = properties
        .and_then(|p| p.get("custom"))
        .and_then(Value::as_object)
        .and_then(|map| {
            map.iter()
                .find(|(key, _)| *key == gateway_id || key.ends_with(&suffix))
                .map(|(_, v)| v)
        })
        .and_then(text);
    Ok(ActiveMode {
        mode: properties.and_then(|p| p.get("mode")).and_then(text),
        custom,
        revision: entry.get("revision").and_then(number),
    })
}

/// The standard mode Arlo named, if it is one: any case, the legacy ids
/// (`mode0` disarmed, `mode1` armed) and names.
fn standard(name: &str) -> Option<ArmMode> {
    ArmMode::ALL
        .into_iter()
        .find(|m| m.as_str().eq_ignore_ascii_case(name))
        .or_else(|| match name.to_ascii_lowercase().as_str() {
            "mode1" | "armed" => Some(ArmMode::ArmAway),
            "mode0" | "disarmed" => Some(ArmMode::Standby),
            _ => None,
        })
}

/// The wire name for a mode Arlo named; an unknown one is passed on,
/// bounded and without control characters.
fn canonical(name: &str) -> String {
    standard(name).map_or_else(|| sanitize_reason(name), |m| m.as_str().to_string())
}

/// Our own words for a failed Arlo call: fixed text and numbers only.
fn describe(err: &ArloError) -> String {
    const REFUSED: &str = "Arlo refused the mode request";
    if is_rate_limit(err) {
        return "Arlo is rate limiting the mode request".to_string();
    }
    match err {
        ArloError::HttpError { status, body } => {
            let code = serde_json::from_str::<Value>(body).ok().and_then(|v| {
                v.pointer("/meta/error")
                    .or_else(|| v.pointer("/data/error"))
                    .and_then(number)
            });
            let code = code.map(|c| format!(", code {c}")).unwrap_or_default();
            format!("{REFUSED} (status {}{code})", status.as_u16())
        }
        ArloError::ApiError { code, error, .. } => {
            let error = error.map(|e| format!(", code {e}")).unwrap_or_default();
            format!("{REFUSED} (status {code}{error})")
        }
        ArloError::AuthError(_) => "no usable Arlo session for the mode request".to_string(),
        ArloError::NetworkError(_) | ArloError::Timeout(_) => {
            "Arlo could not be reached".to_string()
        }
        ArloError::DeviceNotFound(_) => "no Arlo location lists the camera".to_string(),
        _ => "Arlo's answer was not understood".to_string(),
    }
}

fn is_rate_limit(err: &ArloError) -> bool {
    matches!(err, ArloError::HttpError { status, body }
        if status.as_u16() == 429 || body.contains("error code: 1015"))
}

/// 409, or a refusal that names the revision.
fn is_stale_revision(err: &ArloError) -> bool {
    let names_it = |text: &str| text.to_ascii_lowercase().contains("revision");
    match err {
        ArloError::HttpError { status, body } => status.as_u16() == 409 || names_it(body),
        ArloError::ApiError { code, message, .. } => *code == 409 || names_it(message),
        _ => false,
    }
}

/// The location (or the camera behind it) is gone: look it up again.
fn is_gone(err: &ArloError) -> bool {
    matches!(err, ArloError::DeviceNotFound(_))
        || matches!(err, ArloError::HttpError { status, .. } if status.as_u16() == 404)
}

/// `MODES_WRITE_ENABLED`: on when unset or empty; an unrecognised value
/// turns writing off, since someone tried to set it.
#[must_use]
pub fn modes_write_enabled(value: Option<&str>) -> bool {
    let value = value.map(str::trim).unwrap_or_default();
    value.is_empty()
        || ["true", "1", "yes", "on"]
            .iter()
            .any(|on| value.eq_ignore_ascii_case(on))
}

/// Where the modes live: resolved once, forgotten when it stops existing.
#[derive(Debug, Clone)]
struct Target {
    gateway: String,
    location: String,
}

#[derive(Default)]
struct Memory {
    target: Option<Target>,
    /// The last read (or its failure text) and until when it answers.
    read: Option<(Instant, Result<ModeState, String>)>,
    failures: u32,
    /// Bumped by every change: a read that started before one is not kept.
    generation: u64,
}

impl Memory {
    fn forget_read(&mut self) {
        self.generation += 1;
        self.read = None;
        self.failures = 0;
    }
}

/// A mode read from Arlo, with what a change needs to know about it.
struct Current {
    state: ModeState,
    /// The standard mode in force; `None` for custom or unknown ones.
    standard: Option<ArmMode>,
}

/// [`ModeControl`] implementation on the shared Arlo client.
pub struct ArloModeAdapter {
    api: Arc<dyn ArloModeApi>,
    registry: Arc<DeviceRegistry>,
    cameras: Vec<CameraId>,
    writes_enabled: bool,
    memory: Mutex<Memory>,
    /// One read at a time; the others take its result.
    reading: tokio::sync::Mutex<()>,
    /// Held for a whole change; holds when the last `PUT` finished.
    change: tokio::sync::Mutex<Option<Instant>>,
}

impl std::fmt::Debug for ArloModeAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArloModeAdapter").finish_non_exhaustive()
    }
}

impl ArloModeAdapter {
    /// `cameras` are the served ones, in configuration order.
    #[must_use]
    pub fn new(
        client: Arc<ArloSession>,
        registry: Arc<DeviceRegistry>,
        cameras: Vec<CameraId>,
    ) -> Self {
        Self::with_api(client, registry, cameras)
    }

    /// Allow or refuse changes; reading works either way.
    #[must_use]
    pub fn with_writes_enabled(mut self, enabled: bool) -> Self {
        self.writes_enabled = enabled;
        self
    }

    pub(crate) fn with_api(
        api: Arc<dyn ArloModeApi>,
        registry: Arc<DeviceRegistry>,
        cameras: Vec<CameraId>,
    ) -> Self {
        Self {
            api,
            registry,
            cameras,
            writes_enabled: true,
            memory: Mutex::default(),
            reading: tokio::sync::Mutex::new(()),
            change: tokio::sync::Mutex::new(None),
        }
    }

    fn memory(&self) -> std::sync::MutexGuard<'_, Memory> {
        self.memory.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// One location request serves all the cameras.
    async fn target(&self) -> Result<Target, ArloError> {
        if let Some(target) = self.memory().target.clone() {
            return Ok(target);
        }
        let mut gateways = Vec::new();
        for camera in &self.cameras {
            if let Ok(device) = self.registry.resolve(camera).await {
                gateways.push(if device.parent_id.is_empty() {
                    device.device_id.clone()
                } else {
                    device.parent_id.clone()
                });
            }
        }
        if gateways.is_empty() {
            return Err(ArloError::DeviceNotFound("no camera".into()));
        }
        let locations = parse_locations(&self.api.locations_body().await?)?;
        let target = gateways
            .into_iter()
            .find_map(|gateway| {
                pick_location(&locations, &gateway).map(|l| Target {
                    location: l.id.clone(),
                    gateway,
                })
            })
            .ok_or_else(|| ArloError::DeviceNotFound("no location".into()))?;
        self.memory().target = Some(target.clone());
        Ok(target)
    }

    async fn active(&self, target: &Target) -> Result<ActiveMode, ArloError> {
        let result = match self.api.active_mode_body(&target.location).await {
            Ok(body) => parse_active_mode(&body, &target.location, &target.gateway),
            Err(e) => Err(e),
        };
        if matches!(&result, Err(e) if is_gone(e)) {
            self.memory().target = None;
        }
        result
    }

    async fn read(&self) -> Result<Current, ArloError> {
        let target = self.target().await?;
        let active = self.active(&target).await?;
        let (mode, standard) = match (active.mode, active.custom) {
            (Some(mode), custom) if mode == CUSTOM => {
                // Without its name the mode is still known to be custom. A
                // custom mode named like a standard one is not that one.
                let name = match custom {
                    Some(uuid) => self
                        .api
                        .custom_mode_name(&target.location, &target.gateway, &uuid)
                        .await
                        .ok()
                        .map(|name| name.unwrap_or(uuid)),
                    None => None,
                };
                let name = name
                    .filter(|n| standard(n).is_none())
                    .map_or_else(|| CUSTOM.to_string(), |n| sanitize_reason(&n));
                (Some(name), None)
            }
            (Some(mode), _) => (Some(canonical(&mode)), standard(&mode)),
            (None, _) => (None, None),
        };
        Ok(Current {
            state: ModeState {
                mode,
                revision: active.revision,
            },
            standard,
        })
    }

    /// Remember a read, unless a change started or ended since it began.
    fn remember(&self, generation: u64, result: &Result<Current, ArloError>) {
        let mut memory = self.memory();
        if memory.generation != generation {
            return;
        }
        let (ttl, kept) = match result {
            Ok(current) => {
                memory.failures = 0;
                (READ_TTL, Ok(current.state.clone()))
            }
            Err(e) => {
                let ttl = if is_rate_limit(e) {
                    FAILURE_TTL_MAX
                } else {
                    (FAILURE_TTL * (1 << memory.failures.min(5))).min(FAILURE_TTL_MAX)
                };
                memory.failures = memory.failures.saturating_add(1);
                (ttl, Err(describe(e)))
            }
        };
        memory.read = Some((Instant::now() + ttl, kept));
    }

    fn remembered(&self) -> Option<Result<ModeState, AdminError>> {
        let memory = self.memory();
        let (until, result) = memory.read.as_ref()?;
        (Instant::now() < *until).then(|| result.clone().map_err(AdminError::Unavailable))
    }

    /// Read, `PUT`, and retry once if the revision was stale. `Ok(None)`
    /// means the mode was already in force and nothing was sent.
    async fn write(&self, mode: ArmMode, sent: &mut bool) -> Result<Option<ModeState>, AdminError> {
        let failed = |e: ArloError| {
            if is_gone(&e) {
                self.memory().target = None;
            }
            AdminError::Unavailable(describe(&e))
        };
        let target = self.target().await.map_err(failed)?;
        let current = self.read().await.map_err(failed)?;
        let Some(active) = current.standard else {
            return Err(AdminError::Refused(
                "the current mode is custom or unknown and could not be restored from here; \
                 change it in the Arlo app"
                    .to_string(),
            ));
        };
        if active == mode {
            return Ok(Some(current.state));
        }
        let mut revision = current.state.revision.ok_or_else(|| {
            AdminError::Unavailable("Arlo's active mode has no revision".to_string())
        })?;
        let mut retried = false;
        loop {
            *sent = true;
            let answer = self
                .api
                .put_mode(&target.location, revision, mode.as_str())
                .await
                .and_then(|body| {
                    // An empty body is a plain success.
                    if body.trim().is_empty() {
                        Ok(())
                    } else {
                        envelope(&body).map(|_| ())
                    }
                });
            match answer {
                Ok(()) => return Ok(None),
                Err(e) if !retried && is_stale_revision(&e) => {
                    warn!("mode revision was stale; retrying once");
                    retried = true;
                    let fresh = self.read().await.map_err(failed)?;
                    let Some(active) = fresh.standard else {
                        return Err(failed(e));
                    };
                    if active == mode {
                        return Ok(Some(fresh.state));
                    }
                    revision = match fresh.state.revision {
                        Some(r) if r != revision => r,
                        // Arlo calls the current one stale: Scrypted's form.
                        _ => revision.saturating_add(1),
                    };
                }
                Err(e) => return Err(failed(e)),
            }
        }
    }

    /// Read until the new mode shows, at most twice.
    async fn confirm(&self, mode: ArmMode) -> Option<ModeState> {
        for attempt in 0..2 {
            if attempt > 0 {
                tokio::time::sleep(READ_BACK_DELAY).await;
            }
            match self.read().await {
                Ok(current) if current.standard == Some(mode) => return Some(current.state),
                _ => {}
            }
        }
        None
    }
}

#[async_trait]
impl ModeControl for ArloModeAdapter {
    async fn mode(&self) -> Result<ModeState, AdminError> {
        if let Some(result) = self.remembered() {
            return result;
        }
        let _one = self.reading.lock().await;
        // Whoever held the lock may just have answered this.
        if let Some(result) = self.remembered() {
            return result;
        }
        let generation = self.memory().generation;
        let result = tokio::time::timeout(ARLO_TIMEOUT, self.read())
            .await
            .unwrap_or_else(|_| Err(ArloError::Timeout("mode read".into())));
        self.remember(generation, &result);
        result
            .map(|current| current.state)
            .map_err(|e| AdminError::Unavailable(describe(&e)))
    }

    async fn set_mode(&self, mode: ArmMode) -> Result<ModeState, AdminError> {
        if !self.writes_enabled {
            return Err(AdminError::Refused(
                "mode changes are disabled on the bridge (MODES_WRITE_ENABLED)".to_string(),
            ));
        }
        let Ok(mut last) = self.change.try_lock() else {
            return Err(AdminError::RateLimited(
                "a mode change is already in progress; retry in 5 s".to_string(),
            ));
        };
        if let Some(wait) = last.and_then(|at| MIN_CHANGE_INTERVAL.checked_sub(at.elapsed()))
            && !wait.is_zero()
        {
            return Err(AdminError::RateLimited(format!(
                "the mode just changed; retry in {} s",
                wait.as_secs().max(1)
            )));
        }
        self.memory().forget_read();
        let mut sent = false;
        let written = tokio::time::timeout(ARLO_TIMEOUT, self.write(mode, &mut sent)).await;
        if sent {
            *last = Some(Instant::now());
        }
        self.memory().forget_read();
        let unconfirmed = || {
            AdminError::Unavailable(
                "mode change unconfirmed: check the mode in the Arlo app".to_string(),
            )
        };
        let state = match written {
            Ok(Ok(Some(state))) => state,
            Ok(Ok(None)) => {
                let confirmed = tokio::time::timeout(READ_BACK_TIMEOUT, self.confirm(mode))
                    .await
                    .ok()
                    .flatten();
                // Reads made meanwhile may hold the old mode.
                self.memory().forget_read();
                let state = confirmed.ok_or_else(unconfirmed)?;
                info!(mode = mode.as_str(), "Arlo mode changed");
                state
            }
            Ok(Err(e)) => return Err(e),
            Err(_) if sent => return Err(unconfirmed()),
            Err(_) => {
                return Err(AdminError::Unavailable(
                    "Arlo did not answer in time".to_string(),
                ));
            }
        };
        Ok(state)
    }
}

#[cfg(test)]
#[path = "modes_tests.rs"]
mod tests;
