//! A local stand-in for Arlo's cloud, for the login tests.
//!
//! It answers on `127.0.0.1` with the shapes captured from Arlo, and
//! models what the daemon depends on: a token that stops working, a
//! browser trusted by its User-Agent, device id and pairing cookie
//! together, and a one-time code for every other browser. That Arlo binds
//! trust to all three is the working hypothesis of ADR 0013, not a fact
//! these tests could prove.
//!
//! Every secret it hands out contains [`SECRET`], so a log can be searched.

use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use arlo_rs::client::ArloEndpoints;
use arlo_rs::client::mfa::StaticOtpHandler;
use arlo_rs::client::ws::{BoxWsStream, WsConnector, WsError, WsMessage};
use arlo_rs::error::ArloError;
use arlo_rs::secrecy::SecretString;
use async_trait::async_trait;
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use futures::channel::mpsc;
use futures::{Sink, Stream, StreamExt};
use serde_json::{Value, json};
use streamer_domain::config::{ArloConfig, EmailMfaConfig, MfaConfig};

use crate::boot::{LoginSetup, ResolvedSecrets};
use crate::login::OtpReader;

/// Part of every secret of the fake.
pub(crate) const SECRET: &str = "SECRET";
/// The one-time code the fake mails.
pub(crate) const OTP: &str = "918273";
/// The account's password.
const PASSWORD: &str = "SECRET-password";
/// The camera on the account.
pub(crate) const CAMERA: &str = "CAM1";
/// Arlo's words on a dead session, as captured on 2026-12-17.
const EXPIRED: &str = r#"{"data":{"code":"401","error":"2015","message":"Your session has expired."},"success":false}"#;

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

/// What identifies a browser to the fake.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Browser {
    user_agent: String,
    device_id: String,
    cookie: String,
}

#[derive(Default)]
struct Account {
    /// The browser of the last pairing.
    trusted: Option<Browser>,
    /// The token that works; none after [`FakeCloud::expire`].
    token: Option<String>,
    issued: usize,
    valid_for: Option<u64>,
    /// Answer logins with an outage.
    down: bool,
    login_delay: Duration,
    logins: usize,
    codes_sent: usize,
    sip_refusals: usize,
    sip_answers: usize,
    /// Answer `session/v3` with an outage.
    checks_down: bool,
    /// Logouts accepted, that is, sent with the token in force.
    live_logouts: usize,
}

impl Account {
    fn new_secret(&mut self, what: &str) -> String {
        self.issued += 1;
        format!("{SECRET}-{what}-{}", self.issued)
    }
}

/// The running fake.
pub(crate) struct FakeCloud {
    endpoints: ArloEndpoints,
    account: Arc<Mutex<Account>>,
    servers: [tokio::task::JoinHandle<()>; 2],
}

impl Drop for FakeCloud {
    fn drop(&mut self) {
        for server in &self.servers {
            server.abort();
        }
    }
}

fn lock(account: &Mutex<Account>) -> MutexGuard<'_, Account> {
    account.lock().unwrap_or_else(PoisonError::into_inner)
}

impl FakeCloud {
    pub(crate) async fn start() -> Self {
        let account = Arc::new(Mutex::new(Account::default()));
        // Two hosts, as at Arlo: the token is sent encoded to the first.
        let (auth_host, auth) = serve(account.clone()).await;
        let (api_host, api) = serve(account.clone()).await;
        Self {
            endpoints: ArloEndpoints {
                auth_host,
                api_host,
            },
            account,
            servers: [auth, api],
        }
    }

    pub(crate) fn endpoints(&self) -> ArloEndpoints {
        self.endpoints.clone()
    }

    /// A login against this fake that can read its one-time codes.
    pub(crate) fn setup(&self) -> LoginSetup {
        LoginSetup {
            endpoints: self.endpoints(),
            secrets: |_| {
                Ok(ResolvedSecrets {
                    arlo_password: SecretString::from(PASSWORD),
                    imap_password: None,
                })
            },
            otp: |_| Some(OtpReader::Fixed(StaticOtpHandler::new(OTP))),
        }
    }

    /// End the session, as Arlo does every few hours.
    pub(crate) fn expire(&self) {
        lock(&self.account).token = None;
    }

    /// Distrust every browser.
    pub(crate) fn forget_browser(&self) {
        lock(&self.account).trusted = None;
    }

    pub(crate) fn set_down(&self, down: bool) {
        lock(&self.account).down = down;
    }

    pub(crate) fn set_login_delay(&self, delay: Duration) {
        lock(&self.account).login_delay = delay;
    }

    pub(crate) fn set_checks_down(&self, down: bool) {
        lock(&self.account).checks_down = down;
    }

    /// Logouts that ended a working session.
    pub(crate) fn live_logouts(&self) -> usize {
        lock(&self.account).live_logouts
    }

    /// Passwords accepted or refused so far.
    pub(crate) fn logins(&self) -> usize {
        lock(&self.account).logins
    }

    /// One-time codes mailed so far.
    pub(crate) fn codes_sent(&self) -> usize {
        lock(&self.account).codes_sent
    }

    /// `sipInfo` calls refused and answered.
    pub(crate) fn sip_calls(&self) -> (usize, usize) {
        let account = lock(&self.account);
        (account.sip_refusals, account.sip_answers)
    }

    /// The WebSocket hosts, sharing the account's token.
    pub(crate) fn sockets(&self) -> Arc<FakeSockets> {
        Arc::new(FakeSockets {
            account: self.account.clone(),
            bus_connects: Arc::default(),
        })
    }
}

async fn serve(account: Arc<Mutex<Account>>) -> (String, tokio::task::JoinHandle<()>) {
    let app = Router::new().fallback(answer).with_state(account);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("addr"));
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    (url, server)
}

fn text<'a>(headers: &'a HeaderMap, name: &str) -> &'a str {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
}

fn ok(data: &Value) -> Response {
    axum::Json(json!({ "meta": { "code": 200 }, "success": true, "data": data })).into_response()
}

fn refused(error: u32) -> Response {
    axum::Json(json!({ "meta": { "code": 400, "error": error, "message": "" } })).into_response()
}

fn expired() -> Response {
    (StatusCode::UNAUTHORIZED, EXPIRED).into_response()
}

async fn answer(
    State(account): State<Arc<Mutex<Account>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if method == Method::OPTIONS {
        return StatusCode::OK.into_response();
    }
    if uri.path() == "/api/auth" {
        let delay = lock(&account).login_delay;
        tokio::time::sleep(delay).await;
    }
    respond(&mut lock(&account), uri.path(), &headers, &body)
}

fn respond(account: &mut Account, path: &str, headers: &HeaderMap, body: &[u8]) -> Response {
    let body: Value = serde_json::from_slice(body).unwrap_or_default();
    let browser = Browser {
        user_agent: text(headers, "user-agent").to_string(),
        device_id: text(headers, "x-user-device-id").to_string(),
        cookie: text(headers, "cookie").to_string(),
    };
    let token = text(headers, "authorization");
    if path.starts_with("/api/") {
        return respond_auth(account, path, browser, token, &body);
    }
    if account.token.as_deref() != Some(token) {
        if path.contains("sipInfo") {
            account.sip_refusals += 1;
        }
        return expired();
    }
    // What a real logout does to the pairing is unknown: assume the worst.
    if path.contains("logout") {
        account.live_logouts += 1;
        account.token = None;
        account.trusted = None;
        return ok(&json!({}));
    }
    if path.contains("session/v3") {
        if account.checks_down {
            return (StatusCode::INTERNAL_SERVER_ERROR, "down").into_response();
        }
        return ok(&json!({
            "userId": "USER1", "token": token, "validFor": account.valid_for,
            "mqttUrl": "wss://mqtt-cluster-z1-1.arloxcld.com:8084"
        }));
    }
    if path.contains("sipInfo") {
        account.sip_answers += 1;
        return ok(&json!({
            "sipCallInfo": {
                "id": "Conference_X", "calleeUri": "sip:x@livestream-z1-prod.arlo.com:443",
                "domain": "livestream-z1-prod.arlo.com", "port": 443, "conferenceId": null,
                "password": "SECRET-sip", "deviceId": CAMERA, "callId": "abc"
            },
            "iceServers": { "uSessionId": "u!1", "data": [
                { "port": "19302", "domain": "relay03-z1-prod.ar.arlo.com", "type": "stun" }
            ] }
        }));
    }
    if path.ends_with("/devices") {
        return ok(&json!([{
            "deviceId": CAMERA, "parentId": CAMERA, "deviceType": "camera",
            "deviceName": "Garden", "uniqueId": "USER1_CAM1", "state": "provisioned",
            "xCloudId": "XC1", "allowedMqttTopics": ["d/XC1/out/cameras/CAM1/#"]
        }]));
    }
    ok(&json!({}))
}

fn respond_auth(
    account: &mut Account,
    path: &str,
    browser: Browser,
    token: &str,
    body: &Value,
) -> Response {
    let final_token = |account: &mut Account| {
        let token = account.new_secret("token");
        account.token = Some(token.clone());
        json!({
            "token": token, "userId": "USER1", "authenticated": 1_781_654_400,
            "browserAuthCode": "SECRET-browser-code"
        })
    };
    match path {
        "/api/auth" => {
            account.logins += 1;
            if account.down {
                return (StatusCode::INTERNAL_SERVER_ERROR, "down").into_response();
            }
            // The strictest Arlo could be about a dead token.
            if !token.is_empty() && account.token.is_none() {
                return expired();
            }
            let token = account.new_secret("preliminary");
            ok(&json!({ "token": token, "userId": "USER1", "authenticated": 0 }))
        }
        "/api/getFactorId" if account.trusted.as_ref() == Some(&browser) => {
            ok(&json!({ "factorId": "BROWSER1" }))
        }
        "/api/getFactorId" => refused(9204),
        "/api/getFactors" => ok(&json!({ "items": [
            { "factorId": "MAIL1", "factorType": "EMAIL", "factorRole": "PRIMARY" }
        ] })),
        "/api/startAuth" if body["factorType"] == "BROWSER" => {
            let session = final_token(account);
            ok(&session)
        }
        "/api/startAuth" => {
            account.codes_sent += 1;
            ok(&json!({ "factorAuthCode": "SECRET-factor-code" }))
        }
        "/api/finishAuth" if body["otp"] == OTP => {
            let session = final_token(account);
            ok(&session)
        }
        "/api/finishAuth" => refused(9023),
        "/api/startPairingFactor" => {
            let cookie = format!("browser_trust={}", account.new_secret("cookie"));
            account.trusted = Some(Browser {
                cookie: cookie.clone(),
                ..browser
            });
            let set = format!("{cookie}; Path=/; Max-Age=31536000");
            ([(header::SET_COOKIE, set)], ok(&json!({}))).into_response()
        }
        _ => ok(&json!({})),
    }
}

/// Arlo's event bus and signaling gateway.
#[derive(Clone)]
pub(crate) struct FakeSockets {
    account: Arc<Mutex<Account>>,
    /// Bus logins with the token in force.
    bus_connects: Arc<AtomicUsize>,
}

impl std::fmt::Debug for FakeSockets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FakeSockets")
    }
}

impl FakeSockets {
    pub(crate) fn bus_connects(&self) -> usize {
        self.bus_connects.load(Ordering::SeqCst)
    }

    /// The answer to one outbound frame.
    fn reply(&self, frame: &WsMessage) -> Option<WsMessage> {
        match frame {
            WsMessage::Text(text) if text.as_str().contains("initiateOffer") => {
                Some(WsMessage::Text(
                    "HTTP/1.1 200 OK\r\n\r\n{\"data\":{\"payload\":{\"answer\":{\"format\":\"SDP\",\
                     \"value\":\"v=0\\r\\nanswer\"}},\"sessionId\":\"sess-1\"},\"success\":true}"
                        .into(),
                ))
            }
            // An MQTT CONNECT: the password in it is the token.
            WsMessage::Binary(packet) if packet.first() == Some(&0x10) => {
                let token = lock(&self.account).token.clone();
                let good = token.is_some_and(|t| {
                    packet.windows(t.len()).any(|window| window == t.as_bytes())
                });
                if good {
                    self.bus_connects.fetch_add(1, Ordering::SeqCst);
                }
                let code = if good { 0 } else { 5 };
                Some(WsMessage::Binary(vec![0x20, 0x02, 0x00, code].into()))
            }
            _ => None,
        }
    }
}

#[async_trait]
impl WsConnector for FakeSockets {
    async fn connect(
        &self,
        _url: &str,
        _origin: &str,
        _subprotocol: &str,
    ) -> Result<BoxWsStream, ArloError> {
        let (replies, inbound) = mpsc::unbounded();
        Ok(Box::new(FakeSocket {
            host: self.clone(),
            replies,
            inbound,
        }))
    }
}

struct FakeSocket {
    host: FakeSockets,
    replies: mpsc::UnboundedSender<WsMessage>,
    inbound: mpsc::UnboundedReceiver<WsMessage>,
}

impl Stream for FakeSocket {
    type Item = Result<WsMessage, WsError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inbound.poll_next_unpin(cx).map(|frame| frame.map(Ok))
    }
}

impl Sink<WsMessage> for FakeSocket {
    type Error = WsError;

    fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), WsError>> {
        Poll::Ready(Ok(()))
    }

    fn start_send(self: Pin<&mut Self>, frame: WsMessage) -> Result<(), WsError> {
        if let Some(reply) = self.host.reply(&frame) {
            let _ = self.replies.unbounded_send(reply);
        }
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), WsError>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), WsError>> {
        Poll::Ready(Ok(()))
    }
}
