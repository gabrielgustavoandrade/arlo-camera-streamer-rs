use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::arlo_api::fake::FakeArlo;

/// Scripted Arlo mode API: queued answers, recorded calls.
#[derive(Default)]
struct FakeModes {
    bodies: Mutex<VecDeque<Result<String, ArloError>>>,
    puts: Mutex<VecDeque<Result<(), ArloError>>>,
    set_calls: Mutex<Vec<(String, String)>>,
    reads: AtomicUsize,
    location_calls: AtomicUsize,
    put_delay: Duration,
    custom_name: Option<String>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

#[async_trait]
impl ArloModeApi for FakeModes {
    async fn location_id(&self, _gateway_id: &str) -> Result<String, ArloError> {
        self.location_calls.fetch_add(1, Ordering::SeqCst);
        Ok("L1".to_string())
    }

    async fn active_mode_body(&self, _location_id: &str) -> Result<String, ArloError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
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

    async fn set_mode_by_name(&self, gateway_id: &str, name: &str) -> Result<(), ArloError> {
        lock(&self.set_calls).push((gateway_id.to_string(), name.to_string()));
        tokio::time::sleep(self.put_delay).await;
        lock(&self.puts).pop_front().unwrap_or(Ok(()))
    }
}

// Returned as the queue stores it.
#[allow(clippy::unnecessary_wraps)]
fn body(mode: &str, revision: u64) -> Result<String, ArloError> {
    Ok(format!(
        r#"{{"success":true,"data":{{"L1":{{"properties":{{"mode":"{mode}"}},"revision":{revision}}},"other":{{"properties":{{"mode":"x"}},"revision":1}}}}}}"#
    ))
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

#[test]
fn parses_keyed_flat_and_custom_answers() {
    let keyed = body("armHome", 7).unwrap_or_default();
    let parsed = parse_active_mode(&keyed, "L1", "CAM1");
    assert_eq!(
        parsed,
        Some(ActiveMode {
            mode: Some("armHome".into()),
            custom: None,
            revision: Some(7)
        })
    );
    let flat = r#"{"success":true,"data":{"properties":{"mode":"standby"},"revision":3}}"#;
    assert_eq!(
        parse_active_mode(flat, "L1", "CAM1").and_then(|a| a.revision),
        Some(3)
    );
    let custom = r#"{"data":{"L1":{"properties":{"mode":"custom","custom":{"USER_CAM1":"u-1"}},"revision":2}}}"#;
    assert_eq!(
        parse_active_mode(custom, "L1", "CAM1").and_then(|a| a.custom),
        Some("u-1".to_string())
    );
    // Two foreign entries: no way to tell which is ours.
    let foreign = r#"{"data":{"a":{"revision":1},"b":{"revision":2}}}"#;
    assert_eq!(parse_active_mode(foreign, "L1", "CAM1"), None);
    assert_eq!(
        parse_active_mode(r#"{"success":false,"data":{}}"#, "L1", "C"),
        None
    );
    assert_eq!(parse_active_mode("not json", "L1", "C"), None);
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

#[tokio::test(start_paused = true)]
async fn reads_are_cached_briefly_and_the_location_once() {
    let (fake, adapter) = adapter(with_bodies(vec![body("armAway", 4), body("standby", 5)]));
    let first = adapter.mode().await.map_err(|e| e.to_string());
    assert_eq!(
        first,
        Ok(ModeState {
            mode: Some("armAway".into()),
            revision: Some(4)
        })
    );
    assert_eq!(adapter.mode().await.ok().and_then(|s| s.revision), Some(4));
    assert_eq!(fake.reads.load(Ordering::SeqCst), 1);

    tokio::time::advance(READ_TTL + Duration::from_millis(1)).await;
    assert_eq!(adapter.mode().await.ok().and_then(|s| s.revision), Some(5));
    assert_eq!(fake.location_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_custom_mode_is_named() {
    let custom =
        r#"{"data":{"L1":{"properties":{"mode":"custom","custom":{"CAM1":"u-1"}},"revision":2}}}"#;
    let (_fake, adapter) = adapter(FakeModes {
        custom_name: Some("Noite".into()),
        ..with_bodies(vec![Ok(custom.to_string())])
    });
    assert_eq!(
        adapter.mode().await.ok().and_then(|s| s.mode),
        Some("Noite".to_string())
    );
}

#[tokio::test]
async fn an_unreadable_mode_is_unavailable() {
    let (_fake, adapter) = adapter(with_bodies(vec![Ok("{}".to_string())]));
    assert!(matches!(
        adapter.mode().await,
        Err(AdminError::Unavailable(_))
    ));
}

#[tokio::test]
async fn set_returns_the_new_revision_and_targets_the_gateway() {
    let (fake, adapter) = adapter(with_bodies(vec![body("standby", 9)]));
    let state = adapter.set_mode(ArmMode::Standby).await.ok();
    assert_eq!(
        state,
        Some(ModeState {
            mode: Some("standby".into()),
            revision: Some(9)
        })
    );
    assert_eq!(
        *lock(&fake.set_calls),
        vec![("CAM1".to_string(), "standby".to_string())]
    );
}

#[tokio::test]
async fn a_lagging_read_back_does_not_contradict_the_change() {
    let (_fake, adapter) = adapter(with_bodies(vec![body("armAway", 9)]));
    assert_eq!(
        adapter.set_mode(ArmMode::ArmHome).await.ok(),
        Some(ModeState {
            mode: Some("armHome".into()),
            revision: None
        })
    );
}

#[allow(clippy::unnecessary_wraps)]
fn conflict() -> Result<(), ArloError> {
    Err(ArloError::ApiError {
        code: 409,
        error: None,
        message: "stale revision".into(),
    })
}

#[tokio::test]
async fn a_stale_revision_is_retried_once() {
    let (fake, adapter) = adapter(FakeModes {
        puts: Mutex::new(VecDeque::from([conflict(), Ok(())])),
        ..with_bodies(vec![body("standby", 10)])
    });
    assert!(adapter.set_mode(ArmMode::Standby).await.is_ok());
    assert_eq!(lock(&fake.set_calls).len(), 2);
}

#[tokio::test]
async fn a_second_stale_revision_is_reported() {
    let (fake, adapter) = adapter(FakeModes {
        puts: Mutex::new(VecDeque::from([conflict(), conflict()])),
        ..FakeModes::default()
    });
    assert!(matches!(
        adapter.set_mode(ArmMode::Standby).await,
        Err(AdminError::Unavailable(_))
    ));
    assert_eq!(lock(&fake.set_calls).len(), 2);
}

#[tokio::test(start_paused = true)]
async fn only_one_change_at_a_time_and_not_right_after_another() {
    let (fake, adapter) = adapter(FakeModes {
        put_delay: Duration::from_secs(2),
        ..FakeModes::default()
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
    assert_eq!(lock(&fake.set_calls).len(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_hung_change_times_out() {
    let (_fake, adapter) = adapter(FakeModes {
        put_delay: ARLO_TIMEOUT * 2,
        ..FakeModes::default()
    });
    assert!(matches!(
        adapter.set_mode(ArmMode::Standby).await,
        Err(AdminError::Unavailable(_))
    ));
}
