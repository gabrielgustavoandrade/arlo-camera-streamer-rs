//! The browser identity this daemon presents to Arlo, kept for ever.
//!
//! Arlo's "trust this browser" lets a login skip the one-time code. What
//! identifies the browser on the wire is the device id
//! (`x-user-device-id`), the cookies set at pairing, and the User-Agent
//! with the `Sec-CH-UA*` hints and TLS fingerprint derived from it.
//! arlo-rs keeps the first two in the session cache but picks one of three
//! User-Agents at random in each process, so a restart could come back as
//! another browser. This file pins the User-Agent and a second copy of the
//! device id, which also survives a lost or replaced session cache
//! (ADR 0013).
//!
//! The device id is half of the trust: it is never logged.

use std::path::Path;

use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use streamer_domain::config::{ArloConfig, is_usable_user_agent};
use streamer_domain::error::DomainError;

/// The User-Agent of an identity created here: one of the three arlo-rs
/// 0.3.4 picks from, so the client hints and the TLS fingerprint match a
/// browser it can really imitate. Changing this constant does not change
/// an identity already on disk.
pub(crate) const DEFAULT_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36";

/// Longest device id accepted from a file (arlo-rs makes 36-character ones).
const MAX_DEVICE_ID_LEN: usize = 128;

/// What this daemon looks like to Arlo.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Identity {
    /// The User-Agent of every browser-like request.
    pub user_agent: String,
    /// The device id Arlo paired; `None` until arlo-rs has made one.
    #[serde(default)]
    pub device_id: Option<String>,
}

impl std::fmt::Debug for Identity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Identity")
            .field("user_agent", &self.user_agent)
            .field("device_id", &self.device_id.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

/// The parts of arlo-rs's session cache read here. The secrets are only
/// tested for presence.
#[derive(Deserialize)]
struct CachedSession {
    device_id: String,
    #[serde(default)]
    access_token: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    cookies: Option<serde::de::IgnoredAny>,
}

/// Load the identity, or create it on the first start, and make the
/// session cache agree with it.
///
/// The device id of an existing session cache wins: it is the one the
/// cookies beside it belong to. Without a usable cache the stored device
/// id is written into a fresh one, so arlo-rs does not make up another.
///
/// # Errors
///
/// [`DomainError::InvalidConfig`] when the identity cannot be written:
/// going on would mean a new browser, and a one-time code, per restart.
pub(crate) async fn load_or_create(config: &ArloConfig) -> Result<Identity, DomainError> {
    let path = config.identity_file();
    let stored = read_identity(&path).await;
    let cached = read_cached_session(&config.session_cache_path).await;

    let cached_device = cached.as_ref().map(|c| c.device_id.clone());
    let mut identity = Identity {
        user_agent: stored
            .as_ref()
            .map_or_else(|| DEFAULT_USER_AGENT.to_string(), |s| s.user_agent.clone()),
        device_id: cached_device
            .clone()
            .or_else(|| stored.as_ref().and_then(|s| s.device_id.clone())),
    };
    if let Some(wanted) = &config.user_agent
        && *wanted != identity.user_agent
    {
        if stored.is_some() {
            warn!("the configured User-Agent replaces the stored one; Arlo may ask for one code");
        }
        identity.user_agent.clone_from(wanted);
    }

    if stored.as_ref() != Some(&identity) {
        save(&path, &identity).await?;
    }
    if let (None, Some(device_id)) = (&cached_device, &identity.device_id) {
        seed_session_cache(&config.session_cache_path, device_id).await?;
    }
    info!(
        origin = if stored.is_some() { "loaded" } else { "created" },
        browser = %browser_family(&identity.user_agent),
        device_id = identity.device_id.is_some(),
        cached_token = cached.as_ref().is_some_and(|c| c.access_token.is_some()),
        cached_cookies = cached.as_ref().is_some_and(|c| c.cookies.is_some()),
        path = %path.display(),
        "Arlo browser identity"
    );
    Ok(identity)
}

/// Record the device id the client uses when it is not the stored one:
/// the first start, where arlo-rs makes it.
pub(crate) async fn record_device_id(
    config: &ArloConfig,
    mut identity: Identity,
    device_id: &str,
) -> Result<(), DomainError> {
    if identity.device_id.as_deref() == Some(device_id) {
        return Ok(());
    }
    identity.device_id = Some(device_id.to_string());
    save(&config.identity_file(), &identity).await
}

/// `Chrome 153 on Windows`: enough to see which identity is in use.
fn browser_family(user_agent: &str) -> String {
    let version: String = user_agent
        .split_once("Chrome/")
        .map(|(_, rest)| rest.chars().take_while(char::is_ascii_digit).collect())
        .unwrap_or_default();
    let system = [
        ("Windows", "Windows"),
        ("Macintosh", "macOS"),
        ("Linux", "Linux"),
    ]
    .into_iter()
    .find(|(token, _)| user_agent.contains(token))
    .map_or("another system", |(_, name)| name);
    format!("Chrome {version} on {system}")
}

fn is_usable_device_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_DEVICE_ID_LEN
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Read a JSON state file. `None` when it is missing, unreadable or not
/// what is expected; the error text of `serde_json` can quote the file, so
/// only its position is logged.
async fn read_json<T: serde::de::DeserializeOwned>(path: &Path, what: &str) -> Option<T> {
    let bytes = match tokio::fs::read(path).await {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
        Err(e) => {
            warn!(path = %path.display(), error = %e, "{what} unreadable");
            return None;
        }
    };
    match serde_json::from_slice(&bytes) {
        Ok(value) => {
            restrict(path).await;
            Some(value)
        }
        Err(e) => {
            warn!(
                path = %path.display(),
                line = e.line(),
                column = e.column(),
                "{what} is corrupt; replacing it"
            );
            None
        }
    }
}

async fn read_identity(path: &Path) -> Option<Identity> {
    let mut identity: Identity = read_json(path, "Arlo identity file").await?;
    if !is_usable_user_agent(&identity.user_agent) {
        warn!(path = %path.display(), "Arlo identity file has no usable User-Agent");
        identity.user_agent = DEFAULT_USER_AGENT.to_string();
    }
    identity.device_id = identity.device_id.filter(|id| is_usable_device_id(id));
    Some(identity)
}

async fn read_cached_session(path: &Path) -> Option<CachedSession> {
    read_json::<CachedSession>(path, "Arlo session cache")
        .await
        .filter(|cached| is_usable_device_id(&cached.device_id))
}

/// Take group and world access away from a state file that has it.
async fn restrict(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let Ok(meta) = tokio::fs::metadata(path).await else {
            return;
        };
        let for_others = meta.permissions().mode() & 0o077;
        if for_others == 0 {
            return;
        }
        match tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).await {
            Ok(()) => info!(path = %path.display(), "state file restricted to its owner"),
            Err(e) => {
                warn!(path = %path.display(), error = %e, "state file is open to other users");
            }
        }
    }
}

async fn save(path: &Path, identity: &Identity) -> Result<(), DomainError> {
    write_state(path, identity).await
}

/// A session cache holding only the device id, in arlo-rs's own format:
/// it reads this as "a known browser without a token".
async fn seed_session_cache(path: &Path, device_id: &str) -> Result<(), DomainError> {
    write_state(
        path,
        &serde_json::json!({
            "access_token": null,
            "user_id": null,
            "device_id": device_id,
            "cookies": null,
        }),
    )
    .await
}

async fn write_state<T: Serialize>(path: &Path, value: &T) -> Result<(), DomainError> {
    let refused = |e: std::io::Error| {
        DomainError::InvalidConfig(format!(
            "Arlo state file {} cannot be written: {e}",
            path.display()
        ))
    };
    let json = serde_json::to_vec_pretty(value).map_err(|e| refused(e.into()))?;
    write_owner_only(path, &json).await.map_err(refused)
}

/// Write `bytes` to `path` so that it holds either the old or the new
/// content, whatever happens: a `0600` file beside it, synced, renamed
/// over it, and the rename synced. A symlink is refused, as arlo-rs does.
async fn write_owner_only(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;

    if tokio::fs::symlink_metadata(path)
        .await
        .is_ok_and(|meta| meta.file_type().is_symlink())
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "it is a symlink",
        ));
    }
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = std::path::PathBuf::from(tmp);
    let mut options = tokio::fs::OpenOptions::new();
    options.create(true).write(true).truncate(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = options.open(&tmp).await?;
    #[cfg(unix)]
    {
        // The mode above applies only to a new file, not a leftover one.
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .await?;
    }
    file.write_all(bytes).await?;
    file.sync_all().await?;
    drop(file);
    tokio::fs::rename(&tmp, path).await?;
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty())
        && let Ok(dir) = tokio::fs::File::open(parent).await
    {
        // Not every filesystem syncs a directory; the rename stands.
        let _ = dir.sync_all().await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fake_cloud::{StateDir, config_in};

    async fn file_json(path: &Path) -> serde_json::Value {
        serde_json::from_slice(&tokio::fs::read(path).await.expect("read")).expect("json")
    }

    #[cfg(unix)]
    fn mode(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).expect("meta").permissions().mode() & 0o777
    }

    #[tokio::test]
    async fn the_first_start_creates_the_identity_and_the_next_keeps_it() {
        let dir = StateDir::new();
        let config = config_in(&dir);
        let first = load_or_create(&config).await.expect("created");
        assert_eq!(first.user_agent, DEFAULT_USER_AGENT);
        assert_eq!(first.device_id, None, "arlo-rs makes the first one");
        record_device_id(&config, first, "dev-1").await.expect("ok");

        let second = load_or_create(&config).await.expect("loaded");
        assert_eq!(second.device_id.as_deref(), Some("dev-1"));
        #[cfg(unix)]
        {
            assert_eq!(mode(&config.identity_file()), 0o600);
            assert_eq!(mode(&config.session_cache_path), 0o600);
        }
        let seeded = file_json(&config.session_cache_path).await;
        assert_eq!(seeded["device_id"], "dev-1", "arlo-rs gets the same id");
        assert!(seeded["access_token"].is_null());
    }

    #[tokio::test]
    async fn the_device_id_of_an_existing_session_cache_wins() {
        let dir = StateDir::new();
        let config = config_in(&dir);
        let cache = r#"{"access_token":"T","user_id":"U","device_id":"paired","cookies":"C"}"#;
        tokio::fs::write(&config.session_cache_path, cache)
            .await
            .expect("write");
        save(
            &config.identity_file(),
            &Identity {
                user_agent: DEFAULT_USER_AGENT.to_string(),
                device_id: Some("older".to_string()),
            },
        )
        .await
        .expect("saved");

        let identity = load_or_create(&config).await.expect("loaded");

        assert_eq!(identity.device_id.as_deref(), Some("paired"));
        assert_eq!(
            file_json(&config.identity_file()).await["device_id"],
            "paired"
        );
        assert_eq!(
            tokio::fs::read_to_string(&config.session_cache_path)
                .await
                .expect("read"),
            cache,
            "a usable session cache is not touched"
        );
        #[cfg(unix)]
        assert_eq!(mode(&config.session_cache_path), 0o600, "tightened");
    }

    #[tokio::test]
    async fn corrupt_files_cost_neither_the_start_nor_the_device_id() {
        let dir = StateDir::new();
        let config = config_in(&dir);
        tokio::fs::write(&config.identity_file(), "{oops")
            .await
            .expect("write");
        tokio::fs::write(
            &config.session_cache_path,
            r#"{"access_token":null,"user_id":null,"device_id":"kept"}"#,
        )
        .await
        .expect("write");
        let identity = load_or_create(&config).await.expect("replaced");
        assert_eq!(identity.device_id.as_deref(), Some("kept"));

        tokio::fs::write(&config.session_cache_path, "")
            .await
            .expect("write");
        let identity = load_or_create(&config).await.expect("loaded");
        assert_eq!(identity.device_id.as_deref(), Some("kept"));
        let seeded = file_json(&config.session_cache_path).await;
        assert_eq!(seeded["device_id"], "kept");
    }

    #[tokio::test]
    async fn a_configured_user_agent_replaces_the_stored_one_and_stays() {
        let dir = StateDir::new();
        let mut config = config_in(&dir);
        load_or_create(&config).await.expect("created");
        let wanted = "Mozilla/5.0 (X11; Linux x86_64) Chrome/150.0.0.0";
        config.user_agent = Some(wanted.to_string());
        load_or_create(&config).await.expect("overridden");
        config.user_agent = None;
        let identity = load_or_create(&config).await.expect("loaded");
        assert_eq!(identity.user_agent, wanted);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_identity_path_that_is_a_symlink_is_refused() {
        let dir = StateDir::new();
        let config = config_in(&dir);
        std::os::unix::fs::symlink("/nonexistent/target", config.identity_file()).expect("link");
        let err = load_or_create(&config).await.unwrap_err();
        assert!(matches!(err, DomainError::InvalidConfig(_)), "{err}");
    }

    #[test]
    fn logs_name_the_browser_family_only() {
        assert_eq!(browser_family(DEFAULT_USER_AGENT), "Chrome 153 on Windows");
        assert_eq!(
            browser_family("(Macintosh; Intel) Chrome/140.0 Safari"),
            "Chrome 140 on macOS"
        );
        let shown = format!(
            "{:?}",
            Identity {
                user_agent: "ua".to_string(),
                device_id: Some("SECRET".to_string()),
            }
        );
        assert!(!shown.contains("SECRET"), "{shown}");
    }
}
