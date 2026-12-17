//! Helpers for the login tests.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use streamer_domain::config::{ArloConfig, EmailMfaConfig, MfaConfig};

/// A state directory of its own for one test, removed afterwards.
pub(crate) struct StateDir(PathBuf);

impl StateDir {
    pub(crate) fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "arlo-login-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).expect("state dir");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for StateDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A configuration that keeps its state in `dir`.
pub(crate) fn config_in(dir: &StateDir) -> ArloConfig {
    ArloConfig {
        email: "owner@example.com".to_string(),
        password_env: "UNUSED".to_string(),
        session_cache_path: dir.path().join("session.json"),
        app_version: "6.46.0".to_string(),
        watch_along_cert_sha256: None,
        identity_path: None,
        user_agent: None,
        session_refresh_mins: 90,
        mfa: MfaConfig::Email(EmailMfaConfig {
            host: None,
            provider: None,
            user: None,
            password_env: None,
            port: 993,
        }),
    }
}
