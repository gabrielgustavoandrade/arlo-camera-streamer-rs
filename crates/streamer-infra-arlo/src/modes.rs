//! [`ModeControl`] over the v3 automation API: the Arlo app's "Arm Away",
//! "Arm Home" and "Standby", on the daemon's one logged-in session.
//!
//! **Which device.** Modes belong to a *location*, found through its
//! gateway devices. The adapter takes the configured cameras in order,
//! uses each one's `parent_id` (the camera itself when it has no base
//! station, as self-hosted cameras do) and keeps the first that a
//! location lists. All the served cameras are expected to share that
//! location; a second location is not switched.
//!
//! **Writing** goes through arlo-rs `set_mode_by_name`, which reads the
//! active mode's revision and sends it with the `PUT`. **Reading** is done
//! here (arlo-rs has no helper for it).

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arlo_rs::client::{ArloClient, ArloEndpoints};
use arlo_rs::error::ArloError;
use async_trait::async_trait;
use serde_json::Value;
use tokio::time::Instant;
use tracing::{info, warn};

use streamer_domain::admin::{AdminError, ArmMode, ModeState};
use streamer_domain::camera::CameraId;
use streamer_domain::error::sanitize_reason;
use streamer_domain::port::ModeControl;

use crate::device_registry::DeviceRegistry;

const ACTIVE_MODE_PATH: &str = "/hmsweb/automation/v3/activeMode";
/// `mode` value of an `activeMode` that selects per-device custom modes.
const CUSTOM: &str = "custom";
/// Bound of one read or one change, all its Arlo requests included.
const ARLO_TIMEOUT: Duration = Duration::from_secs(20);
/// Bound of the read after a change (the change itself already succeeded).
const READ_BACK_TIMEOUT: Duration = Duration::from_secs(5);
/// A change is refused this soon after the previous one.
const MIN_CHANGE_INTERVAL: Duration = Duration::from_secs(5);
/// How long a read is answered from memory.
const READ_TTL: Duration = Duration::from_secs(5);

/// The Arlo calls the adapter makes.
#[async_trait]
pub(crate) trait ArloModeApi: Send + Sync {
    /// The id of the location that lists `gateway_id`.
    async fn location_id(&self, gateway_id: &str) -> Result<String, ArloError>;
    /// The raw `activeMode` response of a location.
    async fn active_mode_body(&self, location_id: &str) -> Result<String, ArloError>;
    /// The display name of `gateway_id`'s custom mode `uuid`.
    async fn custom_mode_name(
        &self,
        location_id: &str,
        gateway_id: &str,
        uuid: &str,
    ) -> Result<Option<String>, ArloError>;
    /// Switch `gateway_id`'s location to the mode called `name`.
    async fn set_mode_by_name(&self, gateway_id: &str, name: &str) -> Result<(), ArloError>;
}

#[async_trait]
impl ArloModeApi for ArloClient {
    async fn location_id(&self, gateway_id: &str) -> Result<String, ArloError> {
        Ok(self.location_for_device(gateway_id).await?.id)
    }

    async fn active_mode_body(&self, location_id: &str) -> Result<String, ArloError> {
        // The id goes into a query string: refuse anything but a plain id.
        if !is_plain_id(location_id) {
            return Err(ArloError::ParseError("unusable location id".into()));
        }
        let url = format!(
            "{}{ACTIVE_MODE_PATH}?locationId={location_id}",
            ArloEndpoints::default().api_host
        );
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

    async fn set_mode_by_name(&self, gateway_id: &str, name: &str) -> Result<(), ArloError> {
        ArloClient::set_mode_by_name(self, gateway_id, name).await
    }
}

fn is_plain_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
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
fn parse_active_mode(body: &str, location_id: &str, gateway_id: &str) -> Option<ActiveMode> {
    let value: Value = serde_json::from_str(body).ok()?;
    if value.get("success").and_then(Value::as_bool) == Some(false) {
        return None;
    }
    let data = value.get("data").unwrap_or(&value).as_object()?;
    let entry = if let Some(entry) = data.get(location_id) {
        entry.as_object()?
    } else if data.contains_key("properties") {
        data
    } else if data.len() == 1 {
        data.values().next()?.as_object()?
    } else {
        return None;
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
    Some(ActiveMode {
        mode: properties.and_then(|p| p.get("mode")).and_then(text),
        custom,
        revision: entry.get("revision").and_then(Value::as_u64),
    })
}

/// The wire name for a mode Arlo named: the three standard modes in any
/// case, the legacy ids (`mode0` disarmed, `mode1` armed) and names; any
/// other name is passed on as it is (bounded and without control chars).
fn canonical(name: &str) -> String {
    if let Some(mode) = ArmMode::ALL
        .into_iter()
        .find(|m| m.as_str().eq_ignore_ascii_case(name))
    {
        return mode.as_str().to_string();
    }
    match name.to_ascii_lowercase().as_str() {
        "mode1" | "armed" => ArmMode::ArmAway.as_str().to_string(),
        "mode0" | "disarmed" => ArmMode::Standby.as_str().to_string(),
        _ => sanitize_reason(name),
    }
}

/// Where the modes live: resolved once, forgotten when a call fails.
#[derive(Debug, Clone)]
struct Target {
    gateway: String,
    location: String,
}

#[derive(Default)]
struct Memory {
    target: Option<Target>,
    read: Option<(Instant, ModeState)>,
}

/// [`ModeControl`] implementation on the shared Arlo client.
pub struct ArloModeAdapter {
    api: Arc<dyn ArloModeApi>,
    registry: Arc<DeviceRegistry>,
    cameras: Vec<CameraId>,
    memory: Mutex<Memory>,
    /// Held for a whole change; holds when the last one finished.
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
        client: Arc<ArloClient>,
        registry: Arc<DeviceRegistry>,
        cameras: Vec<CameraId>,
    ) -> Self {
        Self::with_api(client, registry, cameras)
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
            memory: Mutex::default(),
            change: tokio::sync::Mutex::new(None),
        }
    }

    fn memory(&self) -> std::sync::MutexGuard<'_, Memory> {
        self.memory.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn target(&self) -> Result<Target, AdminError> {
        if let Some(target) = self.memory().target.clone() {
            return Ok(target);
        }
        let mut failure = "no camera is configured".to_string();
        for camera in &self.cameras {
            let device = match self.registry.resolve(camera).await {
                Ok(device) => device,
                Err(e) => {
                    failure = e.to_string();
                    continue;
                }
            };
            let gateway = if device.parent_id.is_empty() {
                device.device_id.clone()
            } else {
                device.parent_id.clone()
            };
            match self.api.location_id(&gateway).await {
                Ok(location) => {
                    let target = Target { gateway, location };
                    self.memory().target = Some(target.clone());
                    return Ok(target);
                }
                Err(e) => failure = e.to_string(),
            }
        }
        Err(AdminError::Unavailable(sanitize_reason(&failure)))
    }

    async fn read(&self) -> Result<ModeState, AdminError> {
        let target = self.target().await?;
        let body = self
            .api
            .active_mode_body(&target.location)
            .await
            .map_err(|e| self.failed(&e))?;
        let active =
            parse_active_mode(&body, &target.location, &target.gateway).ok_or_else(|| {
                AdminError::Unavailable("Arlo's active mode answer was not understood".into())
            })?;
        let mode = match (active.mode, active.custom) {
            (Some(mode), Some(uuid)) if mode == CUSTOM => {
                let name = self
                    .api
                    .custom_mode_name(&target.location, &target.gateway, &uuid)
                    .await
                    .map_err(|e| self.failed(&e))?;
                Some(canonical(name.as_deref().unwrap_or(&uuid)))
            }
            (mode, _) => mode.as_deref().map(canonical),
        };
        Ok(ModeState {
            mode,
            revision: active.revision,
        })
    }

    /// A failed call may mean the camera moved: resolve the target again.
    fn failed(&self, err: &ArloError) -> AdminError {
        self.memory().target = None;
        AdminError::Unavailable(sanitize_reason(&err.to_string()))
    }

    async fn write(&self, mode: ArmMode) -> Result<(), AdminError> {
        let target = self.target().await?;
        let mut result = self
            .api
            .set_mode_by_name(&target.gateway, mode.as_str())
            .await;
        // Someone else changed the mode between the revision read and the
        // PUT: once more, with the new revision.
        if matches!(&result, Err(e) if is_stale_revision(e)) {
            warn!("mode revision was stale; retrying once");
            result = self
                .api
                .set_mode_by_name(&target.gateway, mode.as_str())
                .await;
        }
        result.map_err(|e| match e {
            ArloError::DeviceNotFound(msg) => {
                self.memory().target = None;
                AdminError::Internal(sanitize_reason(&msg))
            }
            other => self.failed(&other),
        })
    }
}

fn is_stale_revision(err: &ArloError) -> bool {
    match err {
        ArloError::HttpError { status, .. } => matches!(status.as_u16(), 400 | 409),
        ArloError::ApiError { code, message, .. } => {
            *code == 409 || message.to_ascii_lowercase().contains("revision")
        }
        _ => false,
    }
}

fn timed_out() -> AdminError {
    AdminError::Unavailable("Arlo did not answer in time".to_string())
}

#[async_trait]
impl ModeControl for ArloModeAdapter {
    async fn mode(&self) -> Result<ModeState, AdminError> {
        let cached = self.memory().read.clone();
        if let Some((at, state)) = cached
            && at.elapsed() < READ_TTL
        {
            return Ok(state);
        }
        let state = tokio::time::timeout(ARLO_TIMEOUT, self.read())
            .await
            .map_err(|_| timed_out())??;
        self.memory().read = Some((Instant::now(), state.clone()));
        Ok(state)
    }

    async fn set_mode(&self, mode: ArmMode) -> Result<ModeState, AdminError> {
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
        self.memory().read = None;
        let written = tokio::time::timeout(ARLO_TIMEOUT, self.write(mode)).await;
        *last = Some(Instant::now());
        // A read made while the change ran may hold the old mode.
        self.memory().read = None;
        written.map_err(|_| timed_out())??;
        info!(mode = mode.as_str(), "Arlo mode changed");

        // Arlo accepted the change. Read it back for the new revision; an
        // answer that still shows the old mode is only lag.
        let revision = match tokio::time::timeout(READ_BACK_TIMEOUT, self.read()).await {
            Ok(Ok(state)) if state.mode.as_deref() == Some(mode.as_str()) => state.revision,
            _ => None,
        };
        Ok(ModeState {
            mode: Some(mode.as_str().to_string()),
            revision,
        })
    }
}

#[cfg(test)]
#[path = "modes_tests.rs"]
mod tests;
