//! One login on a client that is already in use, from arlo-rs's public
//! steps.
//!
//! arlo-rs's own `authenticate*` cannot renew a running session as it is:
//! it returns at once while the held token still works, so nothing could
//! be renewed ahead of time, and when the token is dead it logs Arlo's
//! "session expired" text, which the container's log watcher takes as the
//! order to restart the daemon. The steps here are the same ones, in the
//! same order: password, trusted browser, and only if Arlo does not know
//! the browser, a one-time code.
//!
//! Nothing Arlo says is logged, only statuses and codes.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use arlo_rs::client::ArloClient;
use arlo_rs::client::mfa::{ImapMfaHandler, MfaChallenge, MfaHandler};
use arlo_rs::config as rs_config;
use arlo_rs::error::ArloError;
use arlo_rs::models::error_codes::ErrorAction;
use arlo_rs::secrecy::ExposeSecret;
use tracing::instrument::WithSubscriber;
use tracing::subscriber::NoSubscriber;
use tracing::{info, warn};

use crate::error::{is_expired, is_session_rejected, shape};

/// How Arlo let the login through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LoginPath {
    /// The password was enough.
    PasswordOnly,
    /// Arlo recognised the browser: no code, no e-mail.
    TrustedBrowser,
    /// Arlo sent a one-time code.
    OneTimeCode,
}

impl LoginPath {
    /// The label used in the logs.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::PasswordOnly => "password-only",
            Self::TrustedBrowser => "trusted-browser",
            Self::OneTimeCode => "one-time-code",
        }
    }
}

/// Where a login without a person gets its one-time code.
pub(crate) enum OtpReader {
    /// The mailbox of `[arlo.mfa]`.
    Mailbox(ImapMfaHandler),
    /// A code known beforehand.
    #[cfg(test)]
    Fixed(arlo_rs::client::mfa::StaticOtpHandler),
}

impl MfaHandler for OtpReader {
    async fn prepare(&mut self) -> Result<(), ArloError> {
        match self {
            Self::Mailbox(handler) => handler.prepare().await,
            #[cfg(test)]
            Self::Fixed(handler) => handler.prepare().await,
        }
    }

    async fn provide_otp(&mut self, challenge: &MfaChallenge) -> Result<String, ArloError> {
        match self {
            Self::Mailbox(handler) => handler.provide_otp(challenge).await,
            #[cfg(test)]
            Self::Fixed(handler) => handler.provide_otp(challenge).await,
        }
    }
}

/// Log `client` in again, keeping its device id and cookies. Returns how,
/// and how long Arlo says the session lasts, if it does.
///
/// `lost` says whether the client is without a working session, and is
/// kept up to date, also when this future is dropped half way.
///
/// Without an `otp` reader a browser Arlo does not know is an error, and
/// no code is requested.
///
/// # Errors
///
/// The [`ArloError`] of the step that failed. After the password step the
/// client holds a preliminary token Arlo accepts for nothing else, so a
/// later failure leaves it `lost`.
pub(crate) async fn log_in(
    client: &mut ArloClient,
    config: &rs_config::ArloConfig,
    otp: Option<OtpReader>,
    lost: &AtomicBool,
) -> Result<(LoginPath, Option<Duration>), ArloError> {
    let outcome = log_in_steps(client, config, otp, lost).await?;
    lost.store(false, Ordering::Release);
    Ok(outcome)
}

async fn log_in_steps(
    client: &mut ArloClient,
    config: &rs_config::ArloConfig,
    otp: Option<OtpReader>,
    lost: &AtomicBool,
) -> Result<(LoginPath, Option<Duration>), ArloError> {
    let credentials = config
        .credentials
        .as_ref()
        .and_then(|c| c.email.as_ref().zip(c.password.as_ref()));
    let Some((email, password)) = credentials else {
        return Err(ArloError::AuthError("no Arlo credentials".to_string()));
    };
    let password = password.expose_secret();
    // Only a token Arlo says is dead: an earlier login can have failed after
    // the new token was issued, and a logout with one that works is a real
    // one, with unknown effects on the pairing.
    if lost.load(Ordering::Acquire)
        && client.is_authenticated()
        && matches!(still_valid(client).await, Ok(false))
    {
        drop_token(client).await;
    }
    let login = match client.login(email, password).await {
        // The web client never sends a token with the password; arlo-rs
        // does when it still holds one, and Arlo may object to it.
        Err(e) if client.is_authenticated() && is_expired(&e) => {
            lost.store(true, Ordering::Release);
            drop_token(client).await;
            client.login(email, password).await?
        }
        other => other?,
    };
    lost.store(true, Ordering::Release);
    if login.auth_completed == Some(true) {
        return Ok((LoginPath::PasswordOnly, complete(client).await?));
    }
    if trusted_browser(client, &login.user_id).await? {
        return Ok((LoginPath::TrustedBrowser, complete(client).await?));
    }
    let Some(otp) = otp else {
        warn!(
            "a second factor is needed that this daemon cannot read by itself; none was requested"
        );
        return Err(ArloError::AuthError(
            "Arlo wants a second factor only a person can give".to_string(),
        ));
    };
    one_time_code(client, config, otp).await?;
    // The code is spent and the session stands: its length is a detail.
    Ok((
        LoginPath::OneTimeCode,
        session_length(client).await.ok().flatten(),
    ))
}

/// Make `client` forget its token, so the login that follows starts as the
/// one after a restart does. arlo-rs has no other public way than
/// `logout`; it keeps the device id and the cookies, and its request is
/// refused when the token is dead already. Its log lines quote Arlo, so
/// they are dropped.
async fn drop_token(client: &mut ArloClient) {
    if client.is_authenticated() {
        let _ = client
            .logout()
            .with_subscriber(NoSubscriber::default())
            .await;
    }
}

/// Log in as the browser Arlo paired earlier. `false` when Arlo says it
/// does not know it.
///
/// Only Arlo's own verdict counts: a network failure, a block page of the
/// CDN or a lockout is an error, not a reason to have a code mailed.
async fn trusted_browser(client: &mut ArloClient, user_id: &str) -> Result<bool, ArloError> {
    let attempt = match client.get_factor_id().await {
        Ok(factor_id) => client.start_auth_trusted(&factor_id, user_id).await,
        Err(e) => Err(e),
    };
    match attempt {
        Ok(()) => Ok(true),
        Err(e) if is_untrusted_verdict(&e) => {
            warn!(answer = %shape(&e), "Arlo does not recognise this browser");
            Ok(false)
        }
        Err(e) => Err(e),
    }
}

fn is_untrusted_verdict(e: &ArloError) -> bool {
    match e.action() {
        ErrorAction::Reauth => true,
        ErrorAction::Fatal | ErrorAction::Retry => false,
        _ => matches!(e, ArloError::ApiError { .. }),
    }
}

/// The checks the web client makes once it holds the final token.
async fn complete(client: &ArloClient) -> Result<Option<Duration>, ArloError> {
    client.validate_access_token().await?;
    let length = session_length(client).await?;
    // Telemetry of the web client; its answer does not matter.
    let _ = client.device_support().await;
    Ok(length)
}

/// Ask Arlo whether the session is good, and for how long.
pub(crate) async fn session_length(client: &ArloClient) -> Result<Option<Duration>, ArloError> {
    let session = client.validate_session_v3().await?;
    Ok(session.valid_for.map(Duration::from_secs))
}

async fn one_time_code(
    client: &mut ArloClient,
    config: &rs_config::ArloConfig,
    mut otp: OtpReader,
) -> Result<(), ArloError> {
    let preferred = config
        .mfa
        .as_ref()
        .and_then(|m| m.preferred_method.as_deref())
        .unwrap_or("email");
    // What is in the mailbox already is not the new code.
    otp.prepare().await?;
    let factor = client
        .get_factors()
        .await?
        .into_iter()
        .find(|f| f.factor_type.eq_ignore_ascii_case(preferred))
        .ok_or_else(|| ArloError::AuthError("second factor not on the account".to_string()))?;
    let factor_auth_code = client.start_auth(&factor.factor_id).await?;
    info!(
        factor = preferred,
        "Arlo is sending a one-time code; waiting for it"
    );
    let challenge = MfaChallenge {
        factor_id: factor.factor_id,
        factor_auth_code,
        provider: factor.factor_type,
    };
    let code = otp.provide_otp(&challenge).await?;
    client.submit_mfa(&challenge.factor_auth_code, &code).await
}

/// Whether the held session still works, told apart from a failure to ask.
pub(crate) async fn still_valid(client: &ArloClient) -> Result<bool, ArloError> {
    match client.validate_session_v3().await {
        Ok(_) => Ok(true),
        Err(e) if is_session_rejected(&e) => Ok(false),
        Err(e) => Err(e),
    }
}
