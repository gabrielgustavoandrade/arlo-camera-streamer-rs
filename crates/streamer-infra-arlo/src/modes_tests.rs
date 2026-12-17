use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::arlo_api::fake::FakeArlo;

// ---------- Fixtures, shaped as the reference clients read them ----------

/// pyaarlo `_refresh_locations` / `ArloLocation`: `userLocations` and
/// `sharedLocations`, `locationId`, `locationName`, `gatewayDeviceIds`.
const PYAARLO_LOCATIONS: &str = r#"{"success":true,"data":{
    "userLocations":[
        {"locationId":"L-cabin","locationName":"Cabin","gatewayDeviceIds":["USER-1_OTHER"]},
        {"locationId":"L1","locationName":"Home","gatewayDeviceIds":["USER-1_CAM1"]}],
    "sharedLocations":[
        {"locationId":"L-shared","locationName":"Theirs","gatewayDeviceIds":["USER-2_CAM9"]}]}}"#;
/// Scrypted `GetLocations`: every group of `data`, ids and names only.
const SCRYPTED_LOCATIONS: &str = r#"{"success":true,"data":{
    "sharedLocations":[{"locationId":"L-shared","locationName":"Theirs"}],
    "userLocations":[{"locationId":"L1","locationName":"Home"}]}}"#;
/// arlo-rs `get_locations` tests: a bare array, or `data.locations`.
const ARLORS_ARRAY: &str =
    r#"{"success":true,"data":[{"id":"L1","name":"Home","gatewayDeviceIds":["U_CAM1"]}]}"#;
const ARLORS_NESTED: &str = r#"{"success":true,"data":{"locations":[{"id":"L1","name":"Home","gatewayDeviceIds":["CAM1"]}]}}"#;

/// arlo-rs / Scrypted: `data` keyed by automation id.
// Returned as the queue stores it.
#[allow(clippy::unnecessary_wraps)]
fn body(mode: &str, revision: u64) -> Result<String, ArloError> {
    Ok(format!(
        r#"{{"success":true,"data":{{"L1":{{"properties":{{"mode":"{mode}"}},"revision":{revision}}},"other":{{"properties":{{"mode":"x"}},"revision":1}}}}}}"#
    ))
}

// Returned as the queue stores it.
#[allow(clippy::unnecessary_wraps)]
fn custom_body() -> Result<String, ArloError> {
    Ok(r#"{"data":{"L1":{"properties":{"mode":"custom","custom":{"USER-1_CAM1":"u-1"}},"revision":2}}}"#.to_string())
}

fn http(status: u16, body: &str) -> ArloError {
    ArloError::HttpError {
        status: reqwest::StatusCode::from_u16(status).unwrap_or_default(),
        body: body.to_string(),
    }
}

const EXPIRED: &str =
    r#"{"success":false,"meta":{"code":401,"error":2015,"message":"Your session has expired"}}"#;

/// Scripted Arlo mode API: queued answers, recorded calls.
#[derive(Default)]
struct FakeModes {
    locations: Option<&'static str>,
    bodies: Mutex<VecDeque<Result<String, ArloError>>>,
    puts: Mutex<VecDeque<Result<String, ArloError>>>,
    put_calls: Mutex<Vec<(String, u64, String)>>,
    reads: AtomicUsize,
    location_calls: AtomicUsize,
    read_delay: Duration,
    put_delay: Duration,
    custom_name: Option<String>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

#[async_trait]
impl ArloModeApi for FakeModes {
    async fn locations_body(&self) -> Result<String, ArloError> {
        self.location_calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.locations.unwrap_or(PYAARLO_LOCATIONS).to_string())
    }

    async fn active_mode_body(&self, location_id: &str) -> Result<String, ArloError> {
        assert_eq!(location_id, "L1");
        self.reads.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.read_delay).await;
        lock(&self.bodies)
            .pop_front()
            .unwrap_or_else(|| Err(ArloError::ScraperError("unscripted".into())))
    }

    async fn custom_mode_name(
        &self,
        _location_id: &str,
        _gateway_id: &str,
        _uuid: &str,
    ) -> Result<Option<String>, ArloError> {
        Ok(self.custom_name.clone())
    }

    async fn put_mode(
        &self,
        location_id: &str,
        revision: u64,
        mode: &str,
    ) -> Result<String, ArloError> {
        lock(&self.put_calls).push((location_id.to_string(), revision, mode.to_string()));
        tokio::time::sleep(self.put_delay).await;
        lock(&self.puts)
            .pop_front()
            .unwrap_or_else(|| Ok(r#"{"success":true}"#.to_string()))
    }
}

fn adapter(fake: FakeModes) -> (Arc<FakeModes>, ArloModeAdapter) {
    let fake = Arc::new(fake);
    let registry = Arc::new(DeviceRegistry::with_api(Arc::new(FakeArlo::with_devices(
        &["CAM1"],
    ))));
    let adapter = ArloModeAdapter::with_api(
        fake.clone(),
        registry,
        vec![CameraId::new("MISSING"), CameraId::new("CAM1")],
    );
    (fake, adapter)
}

fn with_bodies(bodies: Vec<Result<String, ArloError>>) -> FakeModes {
    FakeModes {
        bodies: Mutex::new(bodies.into()),
        ..FakeModes::default()
    }
}

fn state(mode: &str, revision: u64) -> ModeState {
    ModeState {
        mode: Some(mode.into()),
        revision: Some(revision),
    }
}

fn message(result: Result<ModeState, AdminError>) -> String {
    result.map_or_else(|e| e.to_string(), |s| format!("ok: {s:?}"))
}

// ---------- Locations ----------

#[test]
fn every_location_shape_resolves_the_owned_home() {
    for shape in [
        PYAARLO_LOCATIONS,
        SCRYPTED_LOCATIONS,
        ARLORS_ARRAY,
        ARLORS_NESTED,
    ] {
        let locations = parse_locations(shape).unwrap_or_default();
        assert_eq!(
            pick_location(&locations, "CAM1").map(|l| l.id.as_str()),
            Some("L1"),
            "{shape}"
        );
    }
}

#[test]
fn a_shared_location_is_used_only_when_it_names_the_gateway() {
    let locations = parse_locations(PYAARLO_LOCATIONS).unwrap_or_default();
    assert_eq!(
        pick_location(&locations, "CAM9").map(|l| l.id.as_str()),
        Some("L-shared")
    );
    assert_eq!(pick_location(&locations, "NOPE"), None);
    let only_shared = parse_locations(r#"{"data":{"sharedLocations":[{"locationId":"S1"}]}}"#)
        .unwrap_or_default();
    assert_eq!(pick_location(&only_shared, "CAM1"), None);
}

#[test]
fn a_refused_or_shapeless_location_answer_is_an_error() {
    assert!(parse_locations(EXPIRED).is_err());
    assert!(parse_locations(r#"{"success":true,"data":{}}"#).is_err());
    assert!(parse_locations("<html>").is_err());
}

#[test]
fn urls_are_those_of_the_reference_clients() {
    assert_eq!(
        locations_url("https://h", "U-1"),
        "https://h/hmsdevicemanagement/users/U-1/locations"
    );
    assert_eq!(
        active_mode_url("https://h", "L1"),
        "https://h/hmsweb/automation/v3/activeMode?locationId=L1"
    );
}

// ---------- Active mode ----------

#[test]
fn parses_keyed_flat_and_custom_answers() {
    let keyed = body("armHome", 7).unwrap_or_default();
    assert_eq!(
        parse_active_mode(&keyed, "L1", "CAM1").ok(),
        Some(ActiveMode {
            mode: Some("armHome".into()),
            custom: None,
            revision: Some(7)
        })
    );
    // pyaarlo `update_mode`: `properties` and `revision` at the top.
    let flat = r#"{"success":true,"data":{"properties":{"mode":"standby"},"revision":"3"}}"#;
    assert_eq!(
        parse_active_mode(flat, "L1", "CAM1")
            .ok()
            .and_then(|a| a.revision),
        Some(3)
    );
    let custom = custom_body().unwrap_or_default();
    assert_eq!(
        parse_active_mode(&custom, "L1", "CAM1")
            .ok()
            .and_then(|a| a.custom),
        Some("u-1".to_string())
    );
    // Two foreign entries: no way to tell which is ours.
    let foreign = r#"{"data":{"a":{"revision":1},"b":{"revision":2}}}"#;
    assert!(parse_active_mode(foreign, "L1", "CAM1").is_err());
    assert!(parse_active_mode(r#"{"success":false,"data":{}}"#, "L1", "C").is_err());
    assert!(parse_active_mode("not json", "L1", "C").is_err());
}

#[test]
fn legacy_ids_and_case_map_to_the_wire_names() {
    assert_eq!(canonical("ARMAWAY"), "armAway");
    assert_eq!(canonical("mode1"), "armAway");
    assert_eq!(canonical("mode0"), "standby");
    assert_eq!(canonical("disarmed"), "standby");
    assert_eq!(canonical("armHome"), "armHome");
    assert_eq!(canonical("Night"), "Night");
}

#[tokio::test]
async fn a_custom_mode_is_named_and_never_passes_for_a_standard_one() {
    for (name, shown) in [(Some("Noite"), "Noite"), (Some("armed"), "custom")] {
        let (_fake, adapter) = adapter(FakeModes {
            custom_name: name.map(str::to_string),
            ..with_bodies(vec![custom_body()])
        });
        assert_eq!(adapter.mode().await.ok(), Some(state(shown, 2)));
    }
}

// ---------- Reads: cache, sharing, backoff ----------

#[tokio::test(start_paused = true)]
async fn reads_are_cached_and_the_location_looked_up_once() {
    let (fake, adapter) = adapter(with_bodies(vec![body("armAway", 4), body("standby", 5)]));
    assert_eq!(adapter.mode().await.ok(), Some(state("armAway", 4)));
    assert_eq!(adapter.mode().await.ok(), Some(state("armAway", 4)));
    assert_eq!(fake.reads.load(Ordering::SeqCst), 1);

    tokio::time::advance(READ_TTL + Duration::from_millis(1)).await;
    assert_eq!(adapter.mode().await.ok(), Some(state("standby", 5)));
    assert_eq!(fake.location_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn simultaneous_reads_share_one_request() {
    let (fake, adapter) = adapter(FakeModes {
        read_delay: Duration::from_secs(2),
        ..with_bodies(vec![body("armAway", 4)])
    });
    let (a, b, c) = tokio::join!(adapter.mode(), adapter.mode(), adapter.mode());
    assert!(a.is_ok() && b.is_ok() && c.is_ok());
    assert_eq!(fake.reads.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn failures_are_remembered_longer_each_time_and_keep_the_location() {
    let (fake, adapter) = adapter(FakeModes::default());
    let reads = || fake.reads.load(Ordering::SeqCst);
    assert!(adapter.mode().await.is_err());
    assert!(adapter.mode().await.is_err());
    assert_eq!(reads(), 1);
    tokio::time::advance(FAILURE_TTL).await;
    assert!(adapter.mode().await.is_err());
    assert_eq!(reads(), 2);
    tokio::time::advance(FAILURE_TTL).await;
    assert!(adapter.mode().await.is_err());
    assert_eq!(reads(), 2, "the second failure is kept twice as long");
    tokio::time::advance(FAILURE_TTL).await;
    assert!(adapter.mode().await.is_err());
    assert_eq!(reads(), 3);
    assert_eq!(fake.location_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn a_rate_limit_silences_reads_for_minutes() {
    let (fake, adapter) = adapter(with_bodies(vec![Err(http(429, "slow down"))]));
    assert!(adapter.mode().await.is_err());
    tokio::time::advance(FAILURE_TTL_MAX.saturating_sub(Duration::from_secs(1))).await;
    assert!(adapter.mode().await.is_err());
    assert_eq!(fake.reads.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn a_missing_location_is_looked_up_again() {
    let (fake, adapter) = adapter(with_bodies(vec![Err(http(404, "")), body("standby", 1)]));
    assert!(adapter.mode().await.is_err());
    tokio::time::advance(FAILURE_TTL).await;
    assert!(adapter.mode().await.is_ok());
    assert_eq!(fake.location_calls.load(Ordering::SeqCst), 2);
}

// ---------- Errors carry none of Arlo's words ----------

#[tokio::test(start_paused = true)]
async fn arlo_error_text_never_reaches_an_admin_error() {
    let failures = [
        Err(http(401, EXPIRED)),
        Ok(EXPIRED.to_string()),
        Err(ArloError::ApiError {
            code: 401,
            error: Some(2015),
            message: "Your session has expired".into(),
        }),
        Err(ArloError::AuthError("Arlo login failed".into())),
        Err(ArloError::ParseError("Your session has expired".into())),
    ];
    for failure in failures {
        let (_fake, adapter) = adapter(with_bodies(vec![failure]));
        let read = message(adapter.mode().await);
        let write = message(adapter.set_mode(ArmMode::Standby).await);
        for text in [read, write] {
            assert!(
                !text.contains("expired") && !text.contains("login"),
                "{text}"
            );
        }
    }
    assert_eq!(
        describe(&http(401, EXPIRED)),
        "Arlo refused the mode request (status 401, code 2015)"
    );
}

#[tokio::test]
async fn a_put_refused_with_session_text_is_reported_without_it() {
    let (_fake, adapter) = adapter(FakeModes {
        puts: Mutex::new(VecDeque::from([Ok(EXPIRED.to_string())])),
        ..with_bodies(vec![body("armAway", 4)])
    });
    let text = message(adapter.set_mode(ArmMode::Standby).await);
    assert!(
        text.contains("status 401, code 2015") && !text.contains("expired"),
        "{text}"
    );
}

// ---------- Changes ----------

#[tokio::test]
async fn a_change_sends_the_read_revision_and_is_read_back() {
    let (fake, adapter) = adapter(with_bodies(vec![body("armAway", 8), body("standby", 9)]));
    assert_eq!(
        adapter.set_mode(ArmMode::Standby).await.ok(),
        Some(state("standby", 9))
    );
    assert_eq!(
        *lock(&fake.put_calls),
        vec![("L1".to_string(), 8, "standby".to_string())]
    );
}

#[tokio::test]
async fn the_mode_already_in_force_is_not_written() {
    let (fake, adapter) = adapter(with_bodies(vec![body("mode0", 8)]));
    assert_eq!(
        adapter.set_mode(ArmMode::Standby).await.ok(),
        Some(state("standby", 8))
    );
    assert!(lock(&fake.put_calls).is_empty());
}

#[tokio::test]
async fn a_custom_or_unknown_mode_is_not_switched_away_from() {
    for current in [custom_body(), body("Night", 3)] {
        let (fake, adapter) = adapter(with_bodies(vec![current]));
        assert!(matches!(
            adapter.set_mode(ArmMode::ArmAway).await,
            Err(AdminError::Refused(_))
        ));
        assert!(lock(&fake.put_calls).is_empty());
    }
}

#[tokio::test]
async fn disabled_writes_read_but_send_nothing() {
    let (fake, adapter) = adapter(with_bodies(vec![body("armAway", 4)]));
    let adapter = adapter.with_writes_enabled(false);
    assert!(adapter.mode().await.is_ok());
    assert!(matches!(
        adapter.set_mode(ArmMode::Standby).await,
        Err(AdminError::Refused(_))
    ));
    assert!(lock(&fake.put_calls).is_empty());
}

#[test]
fn the_write_switch_defaults_to_on_and_fails_closed() {
    for on in [None, Some(""), Some("true"), Some("TRUE"), Some("1")] {
        assert!(modes_write_enabled(on), "{on:?}");
    }
    for off in ["false", "0", "off", "no", "fasle"] {
        assert!(!modes_write_enabled(Some(off)), "{off}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_mode_that_did_not_change_is_reported_as_unconfirmed() {
    let (fake, adapter) = adapter(with_bodies(vec![
        body("armAway", 9),
        body("armAway", 9),
        body("armAway", 9),
    ]));
    let text = message(adapter.set_mode(ArmMode::ArmHome).await);
    assert!(text.contains("unconfirmed"), "{text}");
    assert_eq!(fake.reads.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn a_lagging_read_back_is_read_once_more() {
    let (_fake, adapter) = adapter(with_bodies(vec![
        body("armAway", 9),
        body("armAway", 9),
        body("armHome", 10),
    ]));
    assert_eq!(
        adapter.set_mode(ArmMode::ArmHome).await.ok(),
        Some(state("armHome", 10))
    );
}

#[tokio::test]
async fn a_stale_revision_is_retried_with_the_new_one() {
    let (fake, adapter) = adapter(FakeModes {
        puts: Mutex::new(VecDeque::from([Err(http(409, ""))])),
        ..with_bodies(vec![
            body("armAway", 9),
            body("armAway", 11),
            body("standby", 12),
        ])
    });
    assert!(adapter.set_mode(ArmMode::Standby).await.is_ok());
    let revisions: Vec<u64> = lock(&fake.put_calls).iter().map(|c| c.1).collect();
    assert_eq!(revisions, [9, 11]);
}

#[tokio::test]
async fn an_unchanged_stale_revision_is_retried_as_scrypted_sends_it() {
    let stale = r#"{"success":false,"meta":{"code":400,"message":"Invalid revision"}}"#;
    let (fake, adapter) = adapter(FakeModes {
        puts: Mutex::new(VecDeque::from([
            Ok(stale.to_string()),
            Ok(stale.to_string()),
        ])),
        ..with_bodies(vec![body("armAway", 9), body("armAway", 9)])
    });
    assert!(matches!(
        adapter.set_mode(ArmMode::Standby).await,
        Err(AdminError::Unavailable(_))
    ));
    let revisions: Vec<u64> = lock(&fake.put_calls).iter().map(|c| c.1).collect();
    assert_eq!(revisions, [9, 10]);
}

#[tokio::test]
async fn another_bad_request_is_not_retried() {
    let (fake, adapter) = adapter(FakeModes {
        puts: Mutex::new(VecDeque::from([Err(http(400, "bad payload"))])),
        ..with_bodies(vec![body("armAway", 9)])
    });
    assert!(adapter.set_mode(ArmMode::Standby).await.is_err());
    assert_eq!(lock(&fake.put_calls).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_read_that_began_before_a_change_is_not_kept() {
    let (fake, adapter) = adapter(FakeModes {
        read_delay: Duration::from_secs(1),
        ..with_bodies(vec![
            body("armAway", 1), // the slow read
            body("armAway", 1), // the change's own read
            body("standby", 2), // its read-back
            body("standby", 2), // a later read
        ])
    });
    let (stale, changed) = tokio::join!(adapter.mode(), adapter.set_mode(ArmMode::Standby));
    assert!(stale.is_ok() && changed.is_ok());
    assert_eq!(adapter.mode().await.ok(), Some(state("standby", 2)));
    assert_eq!(fake.reads.load(Ordering::SeqCst), 4);
}

#[tokio::test(start_paused = true)]
async fn only_one_change_at_a_time_and_not_right_after_another() {
    let (fake, adapter) = adapter(FakeModes {
        put_delay: Duration::from_secs(2),
        ..with_bodies(vec![
            body("armAway", 1),
            body("standby", 2),
            body("standby", 2),
            body("armAway", 3),
        ])
    });
    let (first, second) = tokio::join!(
        adapter.set_mode(ArmMode::Standby),
        adapter.set_mode(ArmMode::ArmAway)
    );
    assert!(first.is_ok());
    assert!(matches!(second, Err(AdminError::RateLimited(_))));
    assert!(matches!(
        adapter.set_mode(ArmMode::ArmAway).await,
        Err(AdminError::RateLimited(_))
    ));
    tokio::time::advance(MIN_CHANGE_INTERVAL).await;
    assert!(adapter.set_mode(ArmMode::ArmAway).await.is_ok());
    assert_eq!(lock(&fake.put_calls).len(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_hung_change_is_unconfirmed() {
    let (_fake, adapter) = adapter(FakeModes {
        put_delay: ARLO_TIMEOUT * 2,
        ..with_bodies(vec![body("armAway", 1)])
    });
    assert!(message(adapter.set_mode(ArmMode::Standby).await).contains("unconfirmed"));
}
