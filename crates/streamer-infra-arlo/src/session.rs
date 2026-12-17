//! The daemon's one Arlo session, renewed without a restart (ADR 0013).
//!
//! Every adapter calls Arlo through [`ArloSession`]. Arlo ends a session
//! after a few hours, and the session is then renewed in place:
//!
//! - **On demand.** A call Arlo refuses because the session is gone waits
//!   for one new login and is sent once more, so the motion event or the
//!   wake behind it is served. Calls refused at the same time share that
//!   login.
//! - **Ahead of time.** [`ArloSession::keep_fresh`] logs in again before
//!   the session is due to end, while no camera is in use.
//!
//! The same [`ArloClient`] is kept throughout: its event bus reads the
//! token at each connection, so the bus carries on with the new one, and
//! open signaling sockets do not depend on it.
//!
//! When a login fails, the refused call returns Arlo's own error, as it
//! did before there was any renewal: the container's log watcher still
//! restarts the daemon on it.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use arlo_rs::client::ArloClient;
use arlo_rs::client::livestream::SignalingAnswer;
use arlo_rs::error::ArloError;
use arlo_rs::events::ConnectionState;
use arlo_rs::models::api::{Device, StreamUrl};
use arlo_rs::models::error_codes::ErrorAction;
use arlo_rs::models::events::ArloEvent;
use arlo_rs::models::sip::SipInfo;
use async_trait::async_trait;
use streamer_domain::config::ArloConfig;
use streamer_domain::error::DomainError;
use tokio::sync::{RwLock, RwLockReadGuard, broadcast, watch};
use tokio::time::Instant;
use tracing::{Instrument, info, warn};

use crate::arlo_api::{ArloApi, SignalingSession};
use crate::boot::{LoginSetup, build_arlo_rs_config, utf8_path};
use crate::error::{is_expired, is_rate_limited, is_session_rejected, session_expired, shape};
use crate::login::{LoginPath, log_in, session_length, still_valid};
use crate::login_backoff::{LoginBackoff, delay_after};
use crate::modes::{ArloModeApi, refused_in_envelope};

/// A session refused this soon after a login is not renewed again: the
/// cause is something a login does not cure (another program using the
/// account, say), and Arlo blocks an address that keeps logging in.
const MIN_LOGIN_INTERVAL: Duration = Duration::from_mins(5);
/// Longest one login may take, the wait for a mailed code included.
/// Nothing else can use the session meanwhile.
const LOGIN_TIMEOUT: Duration = Duration::from_mins(3);
/// How often a due refresh looks whether the cameras are idle by now.
const IDLE_RECHECK: Duration = Duration::from_secs(30);
/// Shortest refresh interval taken from the length Arlo announces. Its
/// unit is not documented: read wrongly, it must not cause a login every
/// few minutes.
const MIN_ANNOUNCED_INTERVAL: Duration = Duration::from_mins(30);

/// What is known about the login in use.
#[derive(Debug, Clone, Copy)]
struct Login {
    /// Counts the logins of this process; tells a caller whether the
    /// session it was refused with has been replaced since.
    generation: u64,
    /// When Arlo issued the session, as far as known.
    issued: Instant,
    /// When Arlo says the session ends.
    ends: Option<Instant>,
    /// A scheduled refresh cost a one-time code: no more of them until
    /// Arlo recognises this browser again.
    refresh_paused: bool,
}

/// Why the session is being renewed.
#[derive(Debug, Clone, Copy)]
enum Reason {
    /// Arlo refused a call. Unless it plainly said the session is gone,
    /// Arlo is asked first.
    Refused { plainly: bool },
    /// The refresh is due.
    Due,
}

/// Why it was not renewed, and when to try again.
#[derive(Debug, Clone, Copy)]
struct NotRenewed {
    retry_in: Duration,
}

/// The pacing of logins, under one lock so that only one runs at a time.
#[derive(Debug, Default)]
struct Pace {
    /// The last login of this process that succeeded.
    last_login: Option<Instant>,
    /// No login before this, after one failed.
    not_before: Option<Instant>,
}

struct Inner {
    client: RwLock<ArloClient>,
    login: watch::Sender<Login>,
    pace: tokio::sync::Mutex<Pace>,
    /// The last login failed half way: the client holds no working
    /// session, and nothing is worth sending until one succeeds.
    lost: AtomicBool,
    backoff: LoginBackoff,
    config: ArloConfig,
    setup: LoginSetup,
}

/// The authenticated Arlo session shared by the adapters.
#[derive(Clone)]
pub struct ArloSession {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for ArloSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArloSession")
            .field("login", &*self.inner.login.borrow())
            .finish_non_exhaustive()
    }
}

/// Make `$call` on the client and, when Arlo refuses the session, once
/// more after a renewal. A macro because the call borrows the client and
/// its arguments, which a `Send` closure cannot express.
macro_rules! renewing {
    ($self:ident, $op:literal, |$client:ident| $call:expr) => {{
        let (first, generation) = {
            let $client = $self.client().await;
            let generation = $self.inner.login.borrow().generation;
            if $self.inner.lost.load(Ordering::Acquire) {
                (Err(session_expired()), generation)
            } else {
                ($call.await, generation)
            }
        };
        match first {
            Err(refusal) if is_session_rejected(&refusal) => {
                if $self.renew_after($op, &refusal, generation).await {
                    let $client = $self.client().await;
                    let again = $call.await;
                    info!(
                        request = $op,
                        ok = again.is_ok(),
                        "request repeated on the renewed Arlo session"
                    );
                    again
                } else {
                    Err(refusal)
                }
            }
            other => other,
        }
    }};
}

impl ArloSession {
    /// Share `client`, which is logged in since `issued`. `logged_in_now`
    /// tells a login of this process from a session restored from disk.
    pub(crate) async fn new(
        client: ArloClient,
        config: ArloConfig,
        setup: LoginSetup,
        issued: Instant,
        logged_in_now: bool,
    ) -> Self {
        let length = session_length(&client).await.unwrap_or_else(|e| {
            warn!(answer = %shape(&e), "length of the Arlo session not known");
            None
        });
        let login = Login {
            generation: 0,
            issued,
            ends: length.and_then(|l| Instant::now().checked_add(l)),
            refresh_paused: false,
        };
        Self {
            inner: Arc::new(Inner {
                client: RwLock::new(client),
                login: watch::channel(login).0,
                pace: tokio::sync::Mutex::new(Pace {
                    last_login: logged_in_now.then(Instant::now),
                    not_before: None,
                }),
                lost: AtomicBool::new(false),
                backoff: LoginBackoff::beside(&config.session_cache_path),
                config,
                setup,
            }),
        }
    }

    async fn client(&self) -> RwLockReadGuard<'_, ArloClient> {
        self.inner.client.read().await
    }

    /// Renew the session Arlo refused `request` with. Returns whether the
    /// request is worth repeating.
    ///
    /// The login runs as a task of its own: a camera that gives up on its
    /// activation must not leave the session half logged in.
    async fn renew_after(&self, request: &str, refusal: &ArloError, generation: u64) -> bool {
        info!(
            request,
            answer = %shape(refusal),
            "Arlo no longer accepts the session; renewing it without a restart"
        );
        let plainly = is_expired(refusal);
        let inner = Arc::clone(&self.inner);
        let renewal = async move { inner.renew(Reason::Refused { plainly }, generation).await };
        matches!(tokio::spawn(renewal.in_current_span()).await, Ok(Ok(())))
    }

    /// Renew the session every `every`, or sooner when Arlo announces an
    /// earlier end, but only while `idle` says no camera is in use. Never
    /// returns.
    pub async fn keep_fresh<F, Fut>(&self, every: Duration, idle: F)
    where
        F: Fn() -> Fut,
        Fut: Future<Output = bool>,
    {
        let mut logins = self.inner.login.subscribe();
        let mut announced = None;
        let mut deferred = false;
        loop {
            let login = *logins.borrow_and_update();
            if login.refresh_paused {
                warn!(
                    "Arlo asked for a one-time code at a scheduled refresh; \
                     no more of them until it recognises this browser again"
                );
                if logins.changed().await.is_err() {
                    return;
                }
                continue;
            }
            let due = refresh_due(&login, every);
            if announced != Some(due) {
                let in_secs = due.saturating_duration_since(Instant::now()).as_secs();
                info!(in_secs, "Arlo session refresh scheduled");
                announced = Some(due);
            }
            tokio::select! {
                () = tokio::time::sleep_until(due) => {}
                changed = logins.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    continue;
                }
            }
            if !idle().await {
                if !deferred {
                    info!("Arlo session refresh deferred: a camera is in use");
                    deferred = true;
                }
                tokio::time::sleep(IDLE_RECHECK.min(every)).await;
                continue;
            }
            deferred = false;
            let inner = Arc::clone(&self.inner);
            let renewal =
                tokio::spawn(async move { inner.renew(Reason::Due, login.generation).await });
            let retry_in = match renewal.await {
                Ok(Ok(())) => continue,
                Ok(Err(not_renewed)) => not_renewed.retry_in,
                Err(_) => delay_after(1),
            };
            warn!(
                retry_in_secs = retry_in.as_secs(),
                "Arlo session refresh failed"
            );
            tokio::time::sleep(retry_in).await;
        }
    }
}

/// When to refresh `login`: after `every`, or after four fifths of what is
/// left of the length Arlo announced, whichever comes first.
fn refresh_due(login: &Login, every: Duration) -> Instant {
    let by_interval = login.issued + every;
    let by_announcement = login.ends.map(|ends| {
        let margin = ends.saturating_duration_since(login.issued) / 5;
        (ends - margin).max(login.issued + MIN_ANNOUNCED_INTERVAL)
    });
    by_announcement.map_or(by_interval, |announced| announced.min(by_interval))
}

impl Inner {
    /// Replace login `generation`, unless that has happened already. One
    /// login at a time.
    async fn renew(&self, reason: Reason, generation: u64) -> Result<(), NotRenewed> {
        let mut pace = self.pace.lock().await;
        if self.login.borrow().generation != generation {
            return Ok(());
        }
        if matches!(reason, Reason::Refused { plainly: false })
            && !matches!(still_valid(&*self.client.read().await).await, Ok(false))
        {
            info!("Arlo does not say the session is over; the refusal was about the request");
            return Err(NotRenewed {
                retry_in: Duration::ZERO,
            });
        }
        if let Some(retry_in) = self.must_wait(&pace, reason).await {
            warn!(
                retry_in_secs = retry_in.as_secs(),
                "no new Arlo login yet; one was made or failed a moment ago"
            );
            return Err(NotRenewed { retry_in });
        }
        if matches!(reason, Reason::Refused { .. }) {
            self.lost.store(true, Ordering::Release);
        }
        let was_paused = self.login.borrow().refresh_paused;
        let outcome = tokio::time::timeout(LOGIN_TIMEOUT, self.log_in_again()).await;
        let rate_limited = match outcome {
            Ok(Ok((path, length))) => {
                let now = Instant::now();
                pace.last_login = Some(now);
                pace.not_before = None;
                self.backoff.clear().await;
                let coded = path == LoginPath::OneTimeCode;
                info!(
                    path = path.label(),
                    scheduled = matches!(reason, Reason::Due),
                    valid_for_secs = length.map(|l| l.as_secs()),
                    "Arlo session renewed"
                );
                self.login.send_modify(|login| {
                    *login = Login {
                        generation: login.generation + 1,
                        issued: now,
                        ends: length.and_then(|l| now.checked_add(l)),
                        refresh_paused: coded && (was_paused || matches!(reason, Reason::Due)),
                    };
                });
                return Ok(());
            }
            Ok(Err(LoginError::Setup(e))) => {
                warn!(error = %e, "Arlo session not renewed: configuration");
                return Err(NotRenewed {
                    retry_in: delay_after(1),
                });
            }
            Ok(Err(LoginError::Arlo(e))) => {
                warn!(answer = %shape(&e), "Arlo session not renewed");
                // A lockout gets longer with each attempt.
                is_rate_limited(&e) || e.action() == ErrorAction::Fatal
            }
            Err(_) => {
                warn!(
                    after_secs = LOGIN_TIMEOUT.as_secs(),
                    "Arlo session not renewed: the login took too long"
                );
                false
            }
        };
        let retry_in = match self
            .backoff
            .record_failure(SystemTime::now(), rate_limited)
            .await
        {
            Ok(pause) => pause,
            Err(e) => {
                warn!(error = %e, "login back-off not recorded");
                delay_after(if rate_limited { 3 } else { 1 })
            }
        };
        pace.not_before = Some(Instant::now() + retry_in);
        Err(NotRenewed { retry_in })
    }

    /// What is left of the pause before the next login, if any.
    async fn must_wait(&self, pace: &Pace, reason: Reason) -> Option<Duration> {
        let now = Instant::now();
        let after_login = pace
            .last_login
            .filter(|_| matches!(reason, Reason::Refused { .. }))
            .map(|at| at + MIN_LOGIN_INTERVAL);
        let in_memory = [after_login, pace.not_before]
            .into_iter()
            .flatten()
            .map(|until| until.saturating_duration_since(now))
            .max()
            .unwrap_or_default();
        let recorded = self.backoff.remaining(SystemTime::now()).await;
        Some(in_memory.max(recorded)).filter(|wait| !wait.is_zero())
    }

    async fn log_in_again(&self) -> Result<(LoginPath, Option<Duration>), LoginError> {
        let secrets = (self.setup.secrets)(&self.config).map_err(LoginError::Setup)?;
        let cache = utf8_path(&self.config.session_cache_path).map_err(LoginError::Setup)?;
        let config = build_arlo_rs_config(&self.config, secrets, cache);
        let otp = (self.setup.otp)(&config);
        let mut client = self.client.write().await;
        log_in(&mut client, &config, otp, &self.lost)
            .await
            .map_err(LoginError::Arlo)
    }
}

/// Why a login did not work out.
enum LoginError {
    /// Nothing was sent to Arlo.
    Setup(DomainError),
    Arlo(ArloError),
}

#[async_trait]
impl ArloApi for ArloSession {
    async fn devices(&self) -> Result<Vec<Device>, ArloError> {
        renewing!(self, "devices", |client| client.devices())
    }

    async fn sip_info(&self, device: &Device) -> Result<SipInfo, ArloError> {
        renewing!(self, "sip-info", |client| ArloApi::sip_info(
            &*client, device
        ))
    }

    async fn webrtc_negotiate(
        &self,
        sip: &SipInfo,
        offer_sdp: &str,
    ) -> Result<(SignalingAnswer, Box<dyn SignalingSession>), ArloError> {
        renewing!(self, "negotiate", |client| ArloApi::webrtc_negotiate(
            &*client, sip, offer_sdp
        ))
    }

    async fn stream_url_as(
        &self,
        device: &Device,
        user_agent: Option<&str>,
    ) -> Result<Option<StreamUrl>, ArloError> {
        renewing!(self, "stream-url", |client| client
            .stream_url_as(device, user_agent))
    }

    async fn events(&self) -> Result<broadcast::Receiver<ArloEvent>, ArloError> {
        renewing!(self, "events", |client| ArloApi::events(&*client))
    }

    async fn connection_states(&self) -> Result<watch::Receiver<ConnectionState>, ArloError> {
        renewing!(self, "connection-states", |client| client
            .connection_states())
    }
}

/// `body`, unless it is an HTTP 200 that reports a dead session.
fn accepted(body: String) -> Result<String, ArloError> {
    match refused_in_envelope(&body) {
        Some(e) if is_session_rejected(&e) => Err(e),
        _ => Ok(body),
    }
}

#[async_trait]
impl ArloModeApi for ArloSession {
    async fn locations_body(&self) -> Result<String, ArloError> {
        renewing!(self, "locations", |client| async {
            accepted(client.locations_body().await?)
        })
    }

    async fn active_mode_body(&self, location_id: &str) -> Result<String, ArloError> {
        renewing!(self, "active-mode", |client| async {
            accepted(client.active_mode_body(location_id).await?)
        })
    }

    async fn custom_mode_name(
        &self,
        location_id: &str,
        gateway_id: &str,
        uuid: &str,
    ) -> Result<Option<String>, ArloError> {
        renewing!(self, "mode-name", |client| client.custom_mode_name(
            location_id,
            gateway_id,
            uuid
        ))
    }

    async fn put_mode(
        &self,
        location_id: &str,
        revision: u64,
        mode: &str,
    ) -> Result<String, ArloError> {
        renewing!(self, "put-mode", |client| async {
            accepted(client.put_mode(location_id, revision, mode).await?)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::Mutex;

    use arlo_rs::client::transport::WreqTransport;
    use stealthscraper_rs::BrowserProfile;
    use streamer_domain::camera::CameraId;
    use streamer_domain::port::{OfferBuilder, WebrtcSignaler};
    use streamer_domain::stream::IceServer;

    use super::*;
    use crate::boot::boot_with;
    use crate::device_registry::DeviceRegistry;
    use crate::fake_cloud::{CAMERA, FakeCloud, FakeSockets, OTP, SECRET, StateDir, config_in};
    use crate::identity::DEFAULT_USER_AGENT;
    use crate::stream_requester::ArloWebrtcSignalerAdapter;

    /// What the container's entrypoint reacts to: a restart on the first,
    /// the login bookkeeping or a stop on the others.
    const WATCHED: [&str; 10] = [
        "Your session has expired",
        "Cached token rejected by Arlo",
        "no valid cached session",
        "Preparing MFA handler",
        "Browser not trusted by Arlo",
        "Trusted browser accepted by Arlo",
        "Awaiting OTP",
        "MFA challenge dispatched",
        "Arlo login failed",
        "an earlier Arlo login failed",
    ];

    /// Boot, then boot again from what the first one stored.
    async fn restarted(cloud: &FakeCloud, config: &ArloConfig) -> Arc<ArloSession> {
        boot_with(config, cloud.setup()).await.expect("first boot");
        boot_with(config, cloud.setup()).await.expect("second boot")
    }

    /// A session whose sockets are the fake's too, logged in a while ago.
    async fn with_sockets(
        cloud: &FakeCloud,
        config: &ArloConfig,
        sockets: Arc<FakeSockets>,
    ) -> Arc<ArloSession> {
        let mut profile = BrowserProfile::random();
        profile.user_agent = DEFAULT_USER_AGENT.to_string();
        let transport = WreqTransport::new(profile, None).expect("transport");
        let mut client =
            ArloClient::with_transports(Arc::new(transport), sockets, cloud.endpoints());
        let setup = cloud.setup();
        let secrets = (setup.secrets)(config).expect("secrets");
        let rs_config = build_arlo_rs_config(config, secrets, String::new());
        let otp = (setup.otp)(&rs_config);
        log_in(&mut client, &rs_config, otp, &AtomicBool::new(false))
            .await
            .expect("login");
        Arc::new(ArloSession::new(client, config.clone(), setup, Instant::now(), false).await)
    }

    async fn camera(session: &ArloSession) -> Device {
        session.devices().await.expect("devices").remove(0)
    }

    async fn until(what: &str, done: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !done() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out: {what}"));
    }

    struct Offer;

    #[async_trait]
    impl OfferBuilder for Offer {
        async fn build_offer(&mut self, _: &[IceServer]) -> Result<String, DomainError> {
            Ok("v=0\r\noffer".to_string())
        }
    }

    /// Everything logged on this thread while the guard lives.
    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<u8>>>);

    impl Write for Log {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("log").extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl Log {
        fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
            let log = Self::default();
            let writer = log.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::DEBUG)
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish();
            (log, tracing::subscriber::set_default(subscriber))
        }

        fn text(&self) -> String {
            String::from_utf8_lossy(&self.0.lock().expect("log")).into_owned()
        }
    }

    #[tokio::test]
    async fn a_live_attach_refused_for_a_dead_session_is_served_after_one_login() {
        let (cloud, dir) = (FakeCloud::start().await, StateDir::new());
        let session = with_sockets(&cloud, &config_in(&dir), cloud.sockets()).await;
        let registry = Arc::new(DeviceRegistry::new(session.clone()));
        let signaler = ArloWebrtcSignalerAdapter::new(session, registry.clone());
        let id = CameraId::new(CAMERA);
        registry.resolve(&id).await.expect("device cached");
        let (logins, codes) = (cloud.logins(), cloud.codes_sent());
        cloud.expire();
        let (log, _guard) = Log::capture();

        let answer = signaler.negotiate(&id, &mut Offer).await.expect("attached");

        assert_eq!(answer.session_id, "sess-1");
        assert_eq!(cloud.logins(), logins + 1);
        assert_eq!(cloud.codes_sent(), codes, "no e-mail");
        assert_eq!(cloud.sip_calls(), (1, 1), "refused once, repeated once");
        let text = log.text();
        for phrase in WATCHED {
            assert!(!text.contains(phrase), "{phrase:?} in {text}");
        }
        assert!(text.contains("Arlo session renewed"), "{text}");
        assert!(text.contains("trusted-browser"), "{text}");
    }

    #[tokio::test]
    async fn calls_refused_together_share_one_login() {
        let (cloud, dir) = (FakeCloud::start().await, StateDir::new());
        let session = restarted(&cloud, &config_in(&dir)).await;
        let device = camera(&session).await;
        let logins = cloud.logins();
        cloud.expire();
        let (a, b, c) = tokio::join!(
            session.sip_info(&device),
            session.sip_info(&device),
            session.devices(),
        );
        assert!(a.is_ok() && b.is_ok() && c.is_ok());
        assert_eq!(cloud.logins(), logins + 1);
    }

    #[tokio::test]
    async fn a_caller_that_gives_up_does_not_stop_the_login() {
        let (cloud, dir) = (FakeCloud::start().await, StateDir::new());
        let session = restarted(&cloud, &config_in(&dir)).await;
        let device = camera(&session).await;
        let logins = cloud.logins();
        cloud.expire();
        cloud.set_login_delay(Duration::from_millis(200));
        let gave_up =
            tokio::time::timeout(Duration::from_millis(100), session.sip_info(&device)).await;
        assert!(gave_up.is_err());
        session.sip_info(&device).await.expect("served");
        assert_eq!(cloud.logins(), logins + 1);
    }

    /// A login can fail after Arlo issued the new token. Arlo would accept
    /// a logout with it, and nobody knows what that does to the pairing.
    #[tokio::test]
    async fn a_token_that_still_works_is_never_logged_out() {
        let (cloud, dir) = (FakeCloud::start().await, StateDir::new());
        let session = restarted(&cloud, &config_in(&dir)).await;
        let device = camera(&session).await;
        let codes = cloud.codes_sent();
        cloud.expire();
        cloud.set_checks_down(true);
        assert!(session.sip_info(&device).await.is_err());
        assert!(session.inner.lost.load(Ordering::SeqCst));

        cloud.set_checks_down(false);
        session.inner.backoff.clear().await;
        session.inner.pace.lock().await.not_before = None;
        session.sip_info(&device).await.expect("served");

        assert_eq!(cloud.live_logouts(), 0);
        assert_eq!(cloud.codes_sent(), codes, "no e-mail");
    }

    /// The original error is what makes the container restart the daemon.
    #[tokio::test]
    async fn a_failed_login_returns_arlos_refusal_and_is_not_repeated_at_once() {
        let (cloud, dir) = (FakeCloud::start().await, StateDir::new());
        let config = config_in(&dir);
        let session = restarted(&cloud, &config).await;
        let device = camera(&session).await;
        let logins = cloud.logins();
        cloud.expire();
        cloud.set_down(true);
        for _ in 0..2 {
            let error = session.sip_info(&device).await.unwrap_err();
            assert!(error.to_string().contains("Your session has expired"));
        }
        assert_eq!(cloud.logins(), logins + 1, "the second call waits its turn");
        let pause = LoginBackoff::beside(&config.session_cache_path)
            .remaining(SystemTime::now())
            .await;
        assert!(!pause.is_zero(), "a restart waits too");
    }

    #[tokio::test]
    async fn a_session_refused_right_after_a_login_is_left_to_the_restart() {
        let (cloud, dir) = (FakeCloud::start().await, StateDir::new());
        let session = boot_with(&config_in(&dir), cloud.setup())
            .await
            .expect("boot");
        let device = camera(&session).await;
        let logins = cloud.logins();
        cloud.expire();
        assert!(session.sip_info(&device).await.is_err());
        assert_eq!(cloud.logins(), logins);
    }

    #[tokio::test]
    async fn a_restart_keeps_the_identity_and_needs_no_code() {
        let (cloud, dir) = (FakeCloud::start().await, StateDir::new());
        let config = config_in(&dir);
        boot_with(&config, cloud.setup()).await.expect("first boot");
        assert_eq!((cloud.logins(), cloud.codes_sent()), (1, 1));
        let identity = std::fs::read(config.identity_file()).expect("identity");

        boot_with(&config, cloud.setup()).await.expect("restored");
        assert_eq!(cloud.logins(), 1, "the stored token still works");

        cloud.expire();
        boot_with(&config, cloud.setup()).await.expect("trusted");
        assert_eq!((cloud.logins(), cloud.codes_sent()), (2, 1));

        assert_eq!(
            std::fs::read(config.identity_file()).expect("identity"),
            identity
        );
        #[cfg(unix)]
        for path in [&config.identity_file(), &config.session_cache_path] {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(path).expect("meta").permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "{}", path.display());
        }
    }

    /// The fake's model of the fault: another browser needs a code.
    #[tokio::test]
    async fn another_user_agent_or_device_id_needs_a_code() {
        let (cloud, dir) = (FakeCloud::start().await, StateDir::new());
        let mut config = config_in(&dir);
        boot_with(&config, cloud.setup()).await.expect("first boot");
        assert_eq!(cloud.codes_sent(), 1);

        config.user_agent =
            Some(DEFAULT_USER_AGENT.replace("Windows NT 10.0; Win64; x64", "X11; Linux x86_64"));
        cloud.expire();
        boot_with(&config, cloud.setup()).await.expect("other UA");
        assert_eq!(cloud.codes_sent(), 2);

        let cache = std::fs::read(&config.session_cache_path).expect("cache");
        let mut cache: serde_json::Value = serde_json::from_slice(&cache).expect("json");
        cache["device_id"] = "another-device".into();
        std::fs::write(&config.session_cache_path, cache.to_string()).expect("write");
        cloud.expire();
        boot_with(&config, cloud.setup())
            .await
            .expect("other device");
        assert_eq!(cloud.codes_sent(), 3);
    }

    #[tokio::test]
    async fn a_due_refresh_waits_until_no_camera_is_in_use() {
        let (cloud, dir) = (FakeCloud::start().await, StateDir::new());
        let session = restarted(&cloud, &config_in(&dir)).await;
        let (logins, codes) = (cloud.logins(), cloud.codes_sent());
        let (log, _guard) = Log::capture();
        let live = Arc::new(AtomicBool::new(true));
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let refresh = tokio::spawn({
            let (session, live, asked) = (session.clone(), live.clone(), asked.clone());
            async move {
                let idle = || async {
                    asked.fetch_add(1, Ordering::SeqCst);
                    !live.load(Ordering::SeqCst)
                };
                session.keep_fresh(Duration::from_millis(20), idle).await;
            }
        });
        until("several checks", || asked.load(Ordering::SeqCst) >= 4).await;
        assert_eq!(cloud.logins(), logins, "a camera is live");

        live.store(false, Ordering::SeqCst);
        until("refresh", || session.inner.login.borrow().generation >= 1).await;
        refresh.abort();

        assert!(cloud.logins() > logins);
        assert_eq!(cloud.codes_sent(), codes, "no e-mail");
        camera(&session).await;
        let text = log.text();
        assert_eq!(text.matches("refresh deferred").count(), 1, "{text}");
        assert!(text.contains("refresh scheduled"), "{text}");
    }

    #[tokio::test]
    async fn a_refresh_that_costs_a_code_is_the_last_one() {
        let (cloud, dir) = (FakeCloud::start().await, StateDir::new());
        let session = restarted(&cloud, &config_in(&dir)).await;
        let codes = cloud.codes_sent();
        cloud.forget_browser();
        let refresh = tokio::spawn({
            let session = session.clone();
            async move {
                session
                    .keep_fresh(Duration::from_millis(20), || async { true })
                    .await;
            }
        });
        until("refresh", || session.inner.login.borrow().refresh_paused).await;
        let logins = cloud.logins();
        tokio::time::sleep(Duration::from_millis(200)).await;
        refresh.abort();
        assert_eq!(cloud.logins(), logins);
        assert_eq!(cloud.codes_sent(), codes + 1);
    }

    #[tokio::test]
    async fn the_event_bus_reconnects_with_the_renewed_token() {
        let (cloud, dir) = (FakeCloud::start().await, StateDir::new());
        let sockets = cloud.sockets();
        let session = with_sockets(&cloud, &config_in(&dir), sockets.clone()).await;
        let device = camera(&session).await;
        let mut states = session.connection_states().await.expect("bus");
        // Dead before the bus has dialled: the broker refuses the token.
        cloud.expire();
        tokio::time::timeout(
            Duration::from_secs(10),
            states.wait_for(|s| *s == ConnectionState::Disconnected),
        )
        .await
        .expect("in time")
        .expect("bus alive");
        assert_eq!(sockets.bus_connects(), 0);

        session.sip_info(&device).await.expect("renewed");

        until("bus login", || sockets.bus_connects() == 1).await;
    }

    #[tokio::test]
    async fn no_secret_reaches_the_log() {
        let (cloud, dir) = (FakeCloud::start().await, StateDir::new());
        let config = config_in(&dir);
        let (log, _guard) = Log::capture();
        let session = restarted(&cloud, &config).await;
        let device = camera(&session).await;
        cloud.expire();
        session.sip_info(&device).await.expect("trusted renewal");
        cloud.forget_browser();
        let generation = session.inner.login.borrow().generation;
        session
            .inner
            .renew(Reason::Due, generation)
            .await
            .expect("renewal with a code");
        let device_id = session.client().await.device_id().to_string();

        let text = log.text();
        assert!(text.contains("Arlo browser identity"), "{text}");
        assert!(text.contains("one-time-code"), "{text}");
        for secret in [SECRET, OTP, "owner@example.com", device_id.as_str()] {
            assert!(!text.contains(secret), "a secret is in the log");
        }
    }

    #[test]
    fn the_refresh_is_due_before_the_announced_end_but_not_every_few_minutes() {
        let issued = Instant::now();
        let every = Duration::from_mins(90);
        let due = |announced: Option<Duration>| {
            refresh_due(
                &Login {
                    generation: 0,
                    issued,
                    ends: announced.map(|length| issued + length),
                    refresh_paused: false,
                },
                every,
            ) - issued
        };
        assert_eq!(due(None), every);
        assert_eq!(due(Some(Duration::from_hours(24))), every);
        assert_eq!(due(Some(Duration::from_hours(1))), Duration::from_mins(48));
        assert_eq!(due(Some(Duration::from_secs(120))), MIN_ANNOUNCED_INTERVAL);
    }

    #[test]
    fn a_dead_session_reported_inside_an_http_200_is_a_refusal() {
        let dead = r#"{"success":false,"data":{"error":"2015","message":"x"}}"#;
        assert!(accepted(dead.to_string()).is_err());
        let other = r#"{"success":false,"data":{"error":"4006","message":"x"}}"#;
        assert!(
            accepted(other.to_string()).is_ok(),
            "the adapter's business"
        );
        assert!(accepted(r#"{"success":true,"data":{}}"#.to_string()).is_ok());
    }
}
