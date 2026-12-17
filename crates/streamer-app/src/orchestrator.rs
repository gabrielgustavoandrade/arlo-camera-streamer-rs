//! Per-camera state-machine orchestrator.
//!
//! One [`CameraOrchestrator`] runs as a single tokio task. It owns:
//!
//! - The camera's [`CameraState`] (the canonical authority).
//! - A [`MotionDebouncer`] for monotonic Live → Idle deadlines.
//! - A [`LiveBudgetTracker`] for daily wall-clock quota.
//! - `Arc<dyn Trait>` handles to the three Arlo + media ports.
//!
//! Inputs: a [`mpsc::Receiver<CameraEvent>`] fed by the [`EventRouter`].
//! Output: side-effects on the [`MediaMultiplexer`] and graceful
//! shutdown on cancellation.
//!
//! # Two-phase activation
//!
//! `Idle → Activating → Live` is asynchronous: the pure
//! [`transition`](crate::transition()) reducer flips the state to
//! `Activating`, then the orchestrator drives `attach_live` (which
//! owns the WebRTC offer/answer round-trip via the `WebrtcSignaler`)
//! and emits a follow-up `LiveAttached` signal that flips
//! to `Live`. If it fails the orchestrator emits
//! `Failure(reason)` instead, which puts us in `Failed { retries }`
//! with an exponential backoff timer.
//!
//! Side-effects happen in `apply_state_change` *after* the state is
//! committed; follow-up signals are queued so a single
//! `process_signals` loop drains them in FIFO order. This avoids
//! mid-flight state divergence between the recursive call returning
//! and the outer arm completing.
//!
//! # Live-loss feedback (ADR 0004)
//!
//! `attach_live` returns a [`LiveSession`] handle that resolves when
//! the media adapter detects the source died (no RTP, pipeline error,
//! end-of-stream, peer disconnected). The orchestrator holds it exactly
//! while the camera is `Live` (invariant enforced in
//! `process_signals`), awaits it as one `select!` arm, and turns a
//! resolution into `StateTransition::LiveLost`, which reuses the
//! ordinary `Live → Idle` exit (detach + teardown + thumbnail refresh).
//! Dropping the handle on every live exit is what makes late reports
//! from a finished session unobservable — no generation counters.
//!
//! # User views in the Arlo app (ADR 0005)
//!
//! Arlo serves one live transport per camera: while the user watches in
//! the mobile app (RTSP), our WebRTC session is refused (Arlo 14001) and
//! the app's stream cannot be joined. User views are therefore only
//! *observed*: `ManualStream` marks the camera as viewed for
//! `USER_VIEW_HOLD` (refreshed by every report), `ManualStreamEnded`
//! clears it, and meanwhile a motion pulse does not start a session — it
//! is recorded as `suppressed-user-view` instead of failing into backoff.
//! A session already running is left to end normally. A view the bus
//! did not report surfaces as the attach failing with `CameraBusy`, which
//! returns to `Idle` without backoff and marks the camera as viewed.
//!
//! [`EventRouter`]: crate::router::EventRouter

// `tokio::select!` arms with terminal `None` paths are clearer as
// `match` than as `let-else` because the surrounding macro already
// scopes the bindings. Keep the readability-over-clippy call here.
#![allow(clippy::single_match_else)]
// Many local bindings shadow others (`tx`/`rx`, `from`/`to`, `signal`)
// — the alternative would be longer names like `event_tx_sender` that
// add noise without clarity.
#![allow(clippy::similar_names)]

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{Local, NaiveDateTime};
use tokio::select;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, instrument, trace, warn};

use streamer_domain::admin::CameraSnapshot;
use streamer_domain::camera::{CameraId, StreamName};
use streamer_domain::config::CameraConfig;
use streamer_domain::error::DomainError;
use streamer_domain::event::CameraEvent;
use streamer_domain::metrics::{BudgetDecision, MotionOutcome, SpliceOutcome};
use streamer_domain::port::{
    ArloThumbnailSource, MediaMultiplexer, MetricsRecorder, UserViewSource, WebrtcSignaler,
};
use streamer_domain::state::{CameraState, LiveLossReason, LiveSource, StateTransition};
use streamer_domain::stream::LiveSession;

use crate::budget::{BudgetVerdict, LiveBudgetTracker, Moment};
use crate::debouncer::{DebouncerVerdict, MotionDebouncer};
#[cfg(test)]
use crate::metrics_noop::NoopRecorder;
use crate::transition::transition;

/// How long one `ManualStream` report keeps motion activations paused
/// when no `idle` report follows, so a lost MQTT event cannot pause
/// motion for good. Every report refreshes it; a view that outlives it
/// is caught again by the attach failing with `CameraBusy`.
const USER_VIEW_HOLD: Duration = Duration::from_secs(120);

/// After a relay of the user's view failed or was lost, how long the
/// repeated `userStreamActive` reports (one every snapshot, ~10 s) are
/// left alone before another relay is tried (ADR 0007).
const USER_VIEW_RETRY: Duration = Duration::from_secs(30);
/// After a probe released the stream, how long the camera gets to report
/// `idle` before the view is taken to go on and the relay resumes. The
/// report came 0.34 to 0.8 s after our `TEARDOWN` over four live gates
/// (2026-10-01/02); the grace is what viewers see as the gap.
const USER_VIEW_PROBE_GRACE: Duration = Duration::from_secs(2);
/// A manual wake is refused this long after the previous session or
/// activation attempt ended: an admin script alternating wake and idle, or
/// a wake that keeps failing, would otherwise negotiate a WebRTC call
/// every few seconds for next to no quota.
const ADMIN_WAKE_MIN_INTERVAL: Duration = Duration::from_secs(30);
/// How long a failed update of the idle frame's user-view notice waits
/// before it is tried again by time. Without it a past notice expiry
/// and a media call that keeps failing ran the loop at CPU speed.
const USER_VIEW_NOTICE_RETRY: Duration = Duration::from_secs(30);
/// Failure reason of an activation cut short by shutdown.
const SHUTDOWN_DURING_ACTIVATION: &str = "shutdown during activation";
/// Quota charged for the activation itself (wake-up, negotiation), so
/// short sessions still cost the battery they really cost.
const ACTIVATION_SURCHARGE_SECS: i64 = 15;
/// The shortest session worth waking the camera for. An activation needs
/// the surcharge plus this much quota left, or the camera would be woken
/// and negotiated only to be cut at once.
const MIN_USEFUL_SESSION_SECS: i64 = 15;

/// The trigger label of an admin wake: an operator's explicit request,
/// not held after a capped session (it has its own interval).
const ADMIN_WAKE_TRIGGER: &str = "admin-wake";

/// Longest an activation may stay pending. The live leg bounds itself at
/// 20 s (offer) + 5 s (SDP) + 20 s (first RTP); the margin lets its more
/// specific error report first.
const ACTIVATION_TIMEOUT: Duration = Duration::from_secs(50);
/// How long an aborted attach gets to unwind before the detach runs anyway.
const ATTACH_ABORT_GRACE: Duration = Duration::from_secs(2);
/// Bound for one side effect of the camera task (detach, upstream teardown).
const SIDE_EFFECT_TIMEOUT: Duration = Duration::from_secs(20);

type AttachResult = Result<LiveSession, DomainError>;

/// The attach of the activation in progress. Present exactly while the
/// state is `Activating`.
struct PendingAttach {
    task: tokio::task::JoinHandle<AttachResult>,
    deadline: Instant,
    started: Instant,
    source: LiveSource,
}

/// How an attach ended.
enum AttachOutcome {
    Done(AttachResult),
    Crashed(String),
    TimedOut,
}

impl AttachOutcome {
    fn failure_reason(&self) -> String {
        match self {
            Self::Done(Err(e)) => e.to_string(),
            Self::Done(Ok(_)) => "attach succeeded".to_string(),
            Self::Crashed(e) => format!("attach task failed: {e}"),
            Self::TimedOut => format!(
                "activation timed out after {} s",
                ACTIVATION_TIMEOUT.as_secs()
            ),
        }
    }
}

/// Per-camera state-machine task.
pub struct CameraOrchestrator {
    camera_id: CameraId,
    /// The configured output stream name, reported in the snapshot.
    stream_name: StreamName,
    state: CameraState,
    debouncer: MotionDebouncer,
    budget: LiveBudgetTracker,
    /// Set when in [`CameraState::Failed`]; cleared on transition out.
    failed_deadline: Option<Instant>,
    /// When `BatteryProtect` ends, fixed on entry. Recomputing it from the
    /// wall clock at every loop let any event push it a day ahead once
    /// the wall clock had passed the boundary before the monotonic sleep.
    battery_reset_at: Option<Instant>,
    /// Entries into [`CameraState::Failed`] since the last session that
    /// came up; sizes the backoff. The reducer starts every fresh
    /// `Failed` at 0, so a gateway failing each motion pulse would be
    /// retried after 1 s every time. Reset when a session attaches.
    failure_streak: u32,
    /// Handle to the attached live session (ADR 0004).
    ///
    /// Invariant: `Some` iff `state` is `Live`. Set by
    /// `start_activation`, cleared in `process_signals` the moment the
    /// state leaves live, so a report from a finished session can never
    /// be observed.
    live: Option<LiveSession>,
    /// Until when the user is considered to be watching the camera in
    /// the Arlo app (ADR 0005); `None` when no view is known.
    user_view_until: Option<Instant>,
    /// Whether the idle frame currently shows the "live in the Arlo app"
    /// notice; kept in step with [`Self::user_view_active`] by
    /// [`Self::sync_user_view_notice`].
    user_view_notice: bool,
    /// When a failed notice update may be retried by time; `None` once an
    /// update succeeds (or none is pending). See [`USER_VIEW_NOTICE_RETRY`].
    notice_retry_after: Option<Instant>,
    /// How long a manually woken session is held: `manual_live_secs`,
    /// never past `max_continuous_live`.
    manual_hold: Duration,
    /// The current activation was asked for by a manual wake.
    manual_requested: bool,
    /// When the last real motion, audio or ring pulse arrived.
    last_real_motion: Option<Instant>,
    /// `debounce_secs`: how long a real pulse counts as current motion.
    motion_cooldown: Duration,
    /// When the running manually woken session ends; `Some` iff live with
    /// one. Motion silence does not end it.
    manual_until: Option<Instant>,
    /// What the current `Activating` / `Live` session shows (ADR 0007);
    /// `None` outside a session.
    session_source: Option<LiveSource>,
    /// Until when a failed or lost relay of the user's view is not
    /// retried, so the repeated view reports cannot hammer Arlo.
    user_view_retry_after: Option<Instant>,
    /// How long a relay of the user's view may run: our RTSP session
    /// keeps the camera streaming for Arlo's backend even after the app
    /// closes its view, so a relay is capped like a motion session
    /// (`max_continuous_live`).
    relay_cap: Duration,
    /// When the running relay releases the stream — the next probe, or
    /// the cap when probing is off; `Some` iff live with a
    /// [`LiveSource::UserView`] session.
    relay_deadline: Option<Instant>,
    /// How often a relay lets go of the stream to learn whether the app
    /// still views (`user_view_probe_secs`); `None` never probes.
    probe_interval: Option<Duration>,
    /// When the last live session or activation attempt ended; a manual
    /// wake within [`ADMIN_WAKE_MIN_INTERVAL`] of it is refused.
    last_session_end: Option<Instant>,
    /// Motion may not start a session before this: set when a motion
    /// session is cut by the continuous-live cap or lost within
    /// [`MIN_USEFUL_SESSION_SECS`] of its attach, or the next pulse (~10 s
    /// later) woke the camera again at once (third sweep, S3-Z2).
    motion_rearm_after: Option<Instant>,
    /// How long that hold lasts: the camera's `debounce_secs`.
    rearm_hold: Duration,
    /// When the running motion session attached.
    live_attached_at: Option<Instant>,
    /// The camera last reported itself unavailable: only then does an
    /// `available` report end the failure backoff early (S3-Z3).
    offline_reported: bool,
    /// Until when, after a probe, the camera's `idle` report is awaited
    /// in `Idle`; `None` outside a probe.
    probe_until: Option<Instant>,
    /// The attach in progress, if any (see [`PendingAttach`]).
    pending_attach: Option<PendingAttach>,
    signaler: Arc<dyn WebrtcSignaler>,
    thumbnails: Arc<dyn ArloThumbnailSource>,
    media: Arc<dyn MediaMultiplexer>,
    user_views: Arc<dyn UserViewSource>,
    metrics: Arc<dyn MetricsRecorder>,
    /// The pulse (`motion`, `ring`, …) behind the trigger signal being
    /// handled, for the transition log.
    pending_trigger: Option<&'static str>,
    events: mpsc::Receiver<CameraEvent>,
    /// Inbound admin commands (e.g. force-idle, manual-wake). The
    /// admin actor in `crate::admin` enqueues here.
    admin: mpsc::Receiver<crate::admin::AdminCommand>,
    /// The latest [`CameraSnapshot`], published after every loop
    /// iteration so the admin layer reads it without a round-trip into
    /// this task (which may be inside a WebRTC negotiation for seconds).
    snapshots: watch::Sender<CameraSnapshot>,
    shutdown: CancellationToken,
}

impl CameraOrchestrator {
    /// Construct an orchestrator. Anchors the budget tracker at the
    /// current wall-clock so a same-day restart doesn't re-grant the
    /// quota.
    ///
    /// `metrics` is optional from the caller's perspective — pass
    /// [`Arc::new(NoopRecorder)`](crate::metrics_noop::NoopRecorder)
    /// in tests or when observability is disabled.
    ///
    /// `admin` is the inbound mailbox for
    /// [`AdminCommand`](crate::admin::AdminCommand)s dispatched by
    /// [`AdminControlActor`](crate::admin::AdminControlActor). Pass a
    /// never-resolving receiver if admin commands are not used.
    ///
    /// # Errors
    ///
    /// Returns [`DomainError::InvalidConfig`] when
    /// [`LiveBudgetTracker::new`] rejects the camera's `budget_reset`
    /// or `daily_live_budget` values.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: &CameraConfig,
        signaler: Arc<dyn WebrtcSignaler>,
        thumbnails: Arc<dyn ArloThumbnailSource>,
        media: Arc<dyn MediaMultiplexer>,
        user_views: Arc<dyn UserViewSource>,
        metrics: Arc<dyn MetricsRecorder>,
        events: mpsc::Receiver<CameraEvent>,
        admin: mpsc::Receiver<crate::admin::AdminCommand>,
        shutdown: CancellationToken,
    ) -> Result<Self, DomainError> {
        let now = Local::now().naive_local();
        let debouncer = MotionDebouncer::new(&config.cooldown);
        let budget = LiveBudgetTracker::new(&config.cooldown, now)?;
        // The watch channel needs its first value before `self` exists:
        // the same builder `snapshot()` uses, on the initial state.
        let initial = build_snapshot(
            &config.arlo_device_id,
            &config.stream_name,
            &CameraState::Idle,
            &budget,
            None,
            false,
        );
        let this = Self {
            camera_id: config.arlo_device_id.clone(),
            stream_name: config.stream_name.clone(),
            state: CameraState::Idle,
            debouncer,
            budget,
            failed_deadline: None,
            failure_streak: 0,
            battery_reset_at: None,
            live: None,
            user_view_until: None,
            user_view_notice: false,
            notice_retry_after: None,
            manual_hold: Duration::from_secs(
                config
                    .cooldown
                    .manual_live_secs
                    .min(config.cooldown.max_continuous_live),
            ),
            manual_requested: false,
            last_real_motion: None,
            motion_cooldown: Duration::from_secs(config.cooldown.debounce_secs),
            manual_until: None,
            session_source: None,
            user_view_retry_after: None,
            relay_cap: Duration::from_secs(config.cooldown.max_continuous_live),
            relay_deadline: None,
            probe_interval: (config.cooldown.user_view_probe_secs > 0)
                .then(|| Duration::from_secs(config.cooldown.user_view_probe_secs)),
            probe_until: None,
            pending_attach: None,
            last_session_end: None,
            motion_rearm_after: None,
            rearm_hold: Duration::from_secs(config.cooldown.debounce_secs),
            live_attached_at: None,
            offline_reported: false,
            signaler,
            thumbnails,
            media,
            user_views,
            metrics,
            pending_trigger: None,
            events,
            admin,
            snapshots: watch::Sender::new(initial),
            shutdown,
        };
        Ok(this)
    }

    /// A receiver of this camera's [`CameraSnapshot`], updated after
    /// every loop iteration. The admin layer reads it with `borrow()`;
    /// it never waits on the task.
    #[must_use]
    pub fn snapshots(&self) -> watch::Receiver<CameraSnapshot> {
        self.snapshots.subscribe()
    }

    /// Convenience constructor for tests / minimal callers — wires a
    /// [`NoopRecorder`] and a closed admin mailbox.
    ///
    /// # Errors
    ///
    /// Forwarded from [`Self::new`].
    #[cfg(test)]
    pub fn new_minimal(
        config: &CameraConfig,
        signaler: Arc<dyn WebrtcSignaler>,
        thumbnails: Arc<dyn ArloThumbnailSource>,
        media: Arc<dyn MediaMultiplexer>,
        user_views: Arc<dyn UserViewSource>,
        events: mpsc::Receiver<CameraEvent>,
        shutdown: CancellationToken,
    ) -> Result<Self, DomainError> {
        let (_admin_tx, admin_rx) = mpsc::channel(1);
        Self::new(
            config,
            signaler,
            thumbnails,
            media,
            user_views,
            Arc::new(NoopRecorder),
            events,
            admin_rx,
            shutdown,
        )
    }

    /// Run the orchestrator until cancelled or the event channel closes.
    ///
    /// On entry: registers the camera with the [`MediaMultiplexer`] so
    /// the idle pipeline is up before any motion arrives.
    /// On exit, whichever way it comes: detaches any in-flight live
    /// source and releases the upstream session (battery rule).
    #[instrument(skip(self), fields(camera = %self.camera_id))]
    pub async fn run(mut self) {
        if let Err(e) = self.media.register(&self.camera_id).await {
            warn!(error = %e, "media register failed; continuing — pipeline may be missing");
        }
        // Prime the idle overlay with the camera's last snapshot so the
        // first STANDBY view already shows a thumbnail rather than the
        // black frame (which otherwise appears until the first live
        // session ends). Applied to the pipeline at `media-configure`.
        self.refresh_idle_thumbnail().await;

        // Tracks whether the admin mailbox is still alive. Once it
        // closes (e.g. tests that drop the sender immediately), we
        // skip the admin arm to avoid a busy `Some(None)` loop.
        let mut admin_open = true;

        loop {
            self.publish_snapshot();
            let deadline = self.next_deadline();
            let notice_expiry = self.user_view_notice_expiry();

            select! {
                biased;

                () = self.shutdown.cancelled() => {
                    info!("shutdown requested");
                    self.abandon_activation().await;
                    self.handle_shutdown().await;
                    return;
                }
                cmd = recv_admin(&mut self.admin, admin_open) => match cmd {
                    Some(cmd) => self.handle_admin(cmd).await,
                    None => {
                        debug!("admin channel closed; admin endpoints disabled");
                        admin_open = false;
                    }
                },
                reason = live_lost(self.live.as_mut()) => {
                    // Take the handle first: a resolved handle resolves
                    // again immediately (as `AdapterDropped`) and would
                    // busy-loop the select — same rule as `admin_open`.
                    self.live = None;
                    if let Err(e) = self.handle_live_lost(reason).await {
                        warn!(error = %e, "live-lost handling failed");
                    }
                }
                outcome = attach_finished(self.pending_attach.as_mut()) => {
                    // Take the handle first: a finished `JoinHandle` must not
                    // be polled again.
                    if let Some(pending) = self.pending_attach.take() {
                        self.finish_activation(pending, outcome).await;
                    }
                }
                event = self.events.recv() => match event {
                    Some(event) => {
                        if let Err(e) = self.handle_event(event).await {
                            warn!(error = %e, "event handling failed");
                        }
                    }
                    None => {
                        // The router is gone: the system is stopping (it
                        // cancels the token on an upstream end) or it
                        // died. Either way leave nothing streaming.
                        warn!("event channel closed; exiting");
                        self.abandon_activation().await;
                        self.handle_shutdown().await;
                        return;
                    }
                },
                () = maybe_sleep_until(deadline) => {
                    if let Err(e) = self.handle_deadline().await {
                        warn!(error = %e, "deadline handling failed");
                    }
                }
                // A user view whose `idle` report never came: its hold
                // runs out, so the notice must go.
                () = maybe_sleep_until(notice_expiry) => {
                    self.sync_user_view_notice().await;
                }
            }
        }
    }

    /// Apply an inbound admin command and reply on its oneshot.
    ///
    /// Errors during reply (e.g. caller dropped the future) are logged
    /// but never surfaced — admin requests are inherently best-effort.
    async fn handle_admin(&mut self, cmd: crate::admin::AdminCommand) {
        use crate::admin::{AdminCommand, WakeOutcome};
        match cmd {
            // Mutating commands are acknowledged *before* they are
            // applied: the HTTP layer answers 202 Accepted, and a wake
            // spends several seconds in WebRTC negotiation — longer
            // than the admin reply timeout, which would report a
            // perfectly healthy wake as "orchestrator unavailable".
            // A command whose caller stopped waiting (it already answered
            // 503 after its timeout) is dropped: applying it now would
            // start or end a session nobody asked for any more, and a
            // retried wake would queue a second one.
            AdminCommand::ForceIdle { reply } if reply.is_closed() => {
                debug!("stale admin force-idle dropped: its caller timed out");
            }
            AdminCommand::ManualWake { reply } if reply.is_closed() => {
                debug!("stale admin manual-wake dropped: its caller timed out");
            }
            AdminCommand::ForceIdle { reply } => {
                if reply.send(()).is_err() {
                    debug!("admin force-idle reply dropped");
                }
                let signal = match self.state {
                    // Idle ends what a viewer asked for, never the recording
                    // of current motion: only the manual hold is dropped, and
                    // the normal cooldown ends the session. (A relayed user
                    // view is not recorded by us and ends as before.)
                    CameraState::Live
                        if self.session_source == Some(LiveSource::Motion)
                            && self.motion_active() =>
                    {
                        info!("admin idle: motion is active; dropping only the manual hold");
                        self.manual_until = None;
                        None
                    }
                    CameraState::Activating if self.manual_requested && self.motion_active() => {
                        self.manual_requested = false;
                        None
                    }
                    CameraState::Live => Some(StateTransition::CooldownExpired),
                    CameraState::Activating => Some(StateTransition::ActivationAborted),
                    _ => None,
                };
                if let Some(signal) = signal
                    && let Err(e) = self.process_signals(VecDeque::from([signal])).await
                {
                    warn!(error = %e, "force-idle failed");
                }
            }
            AdminCommand::ManualWake { reply } => {
                let too_soon = self.last_session_end.and_then(|end| {
                    let allowed_at = end + ADMIN_WAKE_MIN_INTERVAL;
                    (now() < allowed_at).then(|| allowed_at.saturating_duration_since(now()))
                });
                if let Some(retry_in) = too_soon {
                    debug!(
                        retry_in_secs = retry_in.as_secs(),
                        "manual wake refused: too soon after the last session"
                    );
                    let _ = reply.send(WakeOutcome::TooSoon { retry_in });
                    return;
                }
                if reply.send(WakeOutcome::Accepted).is_err() {
                    debug!("admin manual-wake reply dropped");
                }
                // Same guards as a real pulse: absorbed during a manual
                // session, no stale debouncer priming in BatteryProtect /
                // Failed, budget checked.
                let Some(signal) = self.motion_signal(ADMIN_WAKE_TRIGGER) else {
                    return;
                };
                // A wake that starts (or joins a starting) session asks for
                // it to be held. One during a running motion session only
                // extends it, as before: viewers repeat the wake as a
                // keep-alive.
                if self.state != CameraState::Live {
                    self.manual_requested = true;
                }
                if let Err(e) = self.process_signals(VecDeque::from([signal])).await {
                    warn!(error = %e, "manual-wake failed");
                }
            }
        }
    }

    /// Publish the current [`CameraSnapshot`] to the admin layer when it
    /// changed since the last one.
    fn publish_snapshot(&self) {
        let snap = self.snapshot();
        self.snapshots.send_if_modified(|current| {
            if *current == snap {
                false
            } else {
                *current = snap;
                true
            }
        });
    }

    /// Build a [`CameraSnapshot`] from the current orchestrator state.
    /// Published after every committed transition and at the top of the
    /// loop (deadline-driven changes, budget time).
    fn snapshot(&self) -> CameraSnapshot {
        build_snapshot(
            &self.camera_id,
            &self.stream_name,
            &self.state,
            &self.budget,
            self.session_source,
            self.user_view_active(),
        )
    }

    fn next_deadline(&self) -> Option<Instant> {
        match &self.state {
            CameraState::Idle => self.probe_until,
            CameraState::Activating => None,
            CameraState::Live if self.session_source == Some(LiveSource::UserView) => {
                self.relay_deadline
            }
            // A motion session ends at the cooldown, the cap, or the moment
            // the daily quota runs out — whichever comes first.
            CameraState::Live => {
                let by_debouncer = self
                    .manual_until
                    .or_else(|| self.debouncer.next_deadline(now()));
                let by_budget = self
                    .budget
                    .remaining(moment())
                    .and_then(|left| left.to_std().ok())
                    .map(|left| now() + left);
                match (by_debouncer, by_budget) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                }
            }
            CameraState::Failed { .. } => self.failed_deadline,
            CameraState::BatteryProtect { .. } => Some(
                self.battery_reset_at
                    .unwrap_or_else(|| self.battery_reset_deadline()),
            ),
        }
    }

    /// The monotonic instant of the next wall-clock budget reset. Rounded
    /// *up*: firing before the boundary would poll the tracker on the old
    /// day.
    fn battery_reset_deadline(&self) -> Instant {
        let wall = now_local();
        let delta_ms = (self.budget.next_reset(wall) - wall)
            .num_milliseconds()
            .max(0);
        now() + Duration::from_millis(u64::try_from(delta_ms).unwrap_or(0) + 1)
    }

    /// Whether a real pulse (motion, audio, ring) arrived within the
    /// cooldown. Admin wakes do not count.
    fn motion_active(&self) -> bool {
        self.last_real_motion
            .is_some_and(|at| now().saturating_duration_since(at) < self.motion_cooldown)
    }

    async fn handle_event(&mut self, event: CameraEvent) -> Result<(), DomainError> {
        if matches!(
            event,
            CameraEvent::Motion { .. } | CameraEvent::Audio { .. } | CameraEvent::Ring { .. }
        ) {
            self.last_real_motion = Some(now());
        }
        let signal = match event {
            CameraEvent::Motion { .. } => {
                let Some(signal) = self.motion_signal("motion") else {
                    return Ok(());
                };
                signal
            }
            CameraEvent::Audio { .. } => {
                let Some(signal) = self.motion_signal("audio") else {
                    return Ok(());
                };
                signal
            }
            CameraEvent::Ring { .. } => {
                let Some(signal) = self.motion_signal("ring") else {
                    return Ok(());
                };
                signal
            }
            CameraEvent::ManualStream { .. } => {
                self.on_user_view_started();
                self.sync_user_view_notice().await;
                let Some(signal) = self.user_view_relay_signal() else {
                    return Ok(());
                };
                signal
            }
            CameraEvent::ManualStreamEnded { .. } => {
                self.on_user_view_ended();
                self.sync_user_view_notice().await;
                if self.session_source != Some(LiveSource::UserView) {
                    return Ok(());
                }
                StateTransition::UserViewEnded
            }
            CameraEvent::SnapshotAvailable { .. } => {
                self.on_snapshot_available().await;
                return Ok(());
            }
            // A camera back online after it went offline ends the backoff
            // early. A failed attach keeps its backoff: a camera reporting
            // itself online after each failed wake would otherwise be
            // retried at every pulse.
            CameraEvent::Online { .. } => {
                let was_offline = std::mem::replace(&mut self.offline_reported, false);
                if was_offline && matches!(self.state, CameraState::Failed { .. }) {
                    info!("camera back online; leaving the failure backoff early");
                    StateTransition::BackoffElapsed
                } else {
                    debug!("camera online");
                    return Ok(());
                }
            }
            CameraEvent::Offline { .. } => {
                self.offline_reported = true;
                StateTransition::Failure("camera went offline".to_string())
            }
        };
        self.process_signals(VecDeque::from([signal])).await
    }

    /// Turn a motion / audio pulse (or an admin wake) into a signal, or
    /// `None` when it must not touch the machine: while the user watches
    /// in the Arlo app, Arlo would refuse our session, so none is started
    /// — a session already running is still extended as usual.
    ///
    /// `trigger` names the source (`motion`, `audio`, `admin-wake`) for
    /// the debug line every pulse gets: Arlo repeats a motion pulse about
    /// every 10 s while motion lasts, and each one restarts the cooldown.
    fn motion_signal(&mut self, trigger: &'static str) -> Option<StateTransition> {
        let in_session = matches!(self.state, CameraState::Live);
        if self.user_view_active() && !in_session {
            debug!(
                trigger,
                "pulse while the user watches in the Arlo app; not activating"
            );
            self.metrics
                .record_motion(&self.camera_id, trigger, MotionOutcome::SuppressedUserView);
            return None;
        }
        // A relay of the user's view has no cooldown and is not charged:
        // it ends with the view. A pulse during it must neither start the
        // debouncer (the cooldown would end the relay) nor reach the
        // budget check (an exhausted quota would cut the viewers' picture
        // until the reset).
        if trigger != ADMIN_WAKE_TRIGGER
            && self.state == CameraState::Idle
            && self.motion_rearm_after.is_some_and(|at| now() < at)
        {
            debug!(
                trigger,
                "pulse within the hold after a capped or lost session; not activating"
            );
            self.metrics
                .record_motion(&self.camera_id, trigger, MotionOutcome::SuppressedCooldown);
            return None;
        }
        if self.session_source == Some(LiveSource::UserView) {
            debug!(trigger, "pulse during a relayed user view; absorbed");
            self.metrics
                .record_motion(&self.camera_id, trigger, MotionOutcome::Absorbed);
            return None;
        }
        let mut signal = self.intercept_budget(StateTransition::MotionDetected);
        // The quota is back although the reset deadline has not fired yet
        // (a wall clock ahead of the monotonic sleep): leave BatteryProtect
        // now; the next pulse activates.
        if matches!(self.state, CameraState::BatteryProtect { .. })
            && signal == StateTransition::MotionDetected
        {
            info!("daily budget available again; leaving battery-protect");
            signal = StateTransition::BudgetReset;
        }
        // Prime the debouncer only where a session can start or extend,
        // and only for a pulse the budget let through: a pulse refused in
        // `Idle`, or one in BatteryProtect / Failed, would leave a stale
        // `live_since` that trips the hard cap right after the next attach.
        let activating_motion = self.state == CameraState::Activating
            && self.session_source == Some(LiveSource::Motion);
        let session_possible = in_session || activating_motion || self.state == CameraState::Idle;
        if session_possible && matches!(signal, StateTransition::MotionDetected) {
            self.debouncer.on_motion(now());
        }
        let outcome = classify_motion(&self.state, &signal);
        let at = now();
        let session_ends_in_ms = self
            .debouncer
            .next_deadline(at)
            .map(|deadline| deadline.saturating_duration_since(at).as_millis());
        debug!(
            trigger,
            outcome = outcome.as_label(),
            ?session_ends_in_ms,
            "trigger pulse"
        );
        self.metrics
            .record_motion(&self.camera_id, trigger, outcome);
        // Named in the transition this signal causes: a ring and a motion
        // drive the same transition.
        self.pending_trigger = Some(trigger);
        Some(signal)
    }

    /// Arlo took a fresh snapshot. Refresh the idle still now only when it
    /// is what clients see (idle, battery-protect, failed); during a
    /// session the end-of-session refresh picks the same snapshot up from
    /// the adapter's cache.
    async fn on_snapshot_available(&self) {
        if matches!(
            self.state,
            CameraState::Idle | CameraState::BatteryProtect { .. } | CameraState::Failed { .. }
        ) {
            debug!("new snapshot; refreshing the idle still");
            self.refresh_idle_thumbnail().await;
        } else {
            debug!(state = ?self.state, "new snapshot during a session; refreshed when it ends");
        }
    }

    fn user_view_active(&self) -> bool {
        self.user_view_until.is_some_and(|until| now() < until)
            || self.probe_until.is_some_and(|until| now() < until)
            || self.session_source == Some(LiveSource::UserView)
    }

    /// When the shown notice must be re-checked: the end of the hold.
    /// When the shown notice may stop being wanted by time alone. A relay
    /// session keeps it wanted until a transition re-syncs it, so no
    /// instant is returned then — a past instant would spin the loop.
    ///
    /// A failed update pushes the instant to its retry time
    /// ([`USER_VIEW_NOTICE_RETRY`]): the hold's end alone would be in the
    /// past and fire again at once.
    fn user_view_notice_expiry(&self) -> Option<Instant> {
        if !self.user_view_notice || self.session_source == Some(LiveSource::UserView) {
            return None;
        }
        let expiry = self.user_view_until.max(self.probe_until);
        match self.notice_retry_after {
            Some(retry) => Some(expiry.map_or(retry, |e| e.max(retry))),
            None => expiry,
        }
    }

    /// Make the idle frame's notice match the user-view flag. Best-effort:
    /// a failure is logged and retried at the next change or after
    /// [`USER_VIEW_NOTICE_RETRY`], whichever comes first.
    async fn sync_user_view_notice(&mut self) {
        let wanted = self.user_view_active();
        if wanted == self.user_view_notice {
            self.notice_retry_after = None;
            return;
        }
        match self
            .media
            .set_user_view_notice(&self.camera_id, wanted)
            .await
        {
            Ok(()) => {
                self.user_view_notice = wanted;
                self.notice_retry_after = None;
            }
            Err(e) => {
                self.notice_retry_after = Some(now() + USER_VIEW_NOTICE_RETRY);
                warn!(
                    error = %e,
                    shown = wanted,
                    retry_in_secs = USER_VIEW_NOTICE_RETRY.as_secs(),
                    "user-view notice not updated"
                );
            }
        }
    }

    /// Mark the camera as viewed in the Arlo app, or refresh the mark.
    fn on_user_view_started(&mut self) {
        if !self.user_view_active() {
            info!(state = ?self.state, "user is watching in the Arlo app; motion activations paused");
        }
        self.user_view_until = Some(now() + USER_VIEW_HOLD);
    }

    /// The camera went idle. Ends a known user view; otherwise (after a
    /// motion recording or our own session) there is nothing to do.
    /// During our own session Arlo reports `idle` after every motion
    /// snapshot, about every 10 s, so that case stays at `trace`.
    fn on_user_view_ended(&mut self) {
        let probing = self.probe_until.take().is_some();
        if self.user_view_until.take().is_some() || probing {
            info!(
                after_probe = probing,
                "user view in the Arlo app ended; motion activations resumed"
            );
        } else if self.state == CameraState::Live {
            trace!("camera idle report during our session (after a motion snapshot)");
        } else {
            debug!(state = ?self.state, "camera idle report without a known user view");
        }
    }

    /// The media adapter reported the attached source dead. Route it
    /// through the reducer as `LiveLost`; the `Live → Idle` side effects
    /// (detach, teardown, thumbnail refresh) are the ordinary ones.
    async fn handle_live_lost(&mut self, reason: LiveLossReason) -> Result<(), DomainError> {
        warn!(
            reason = reason.as_label(),
            "live source lost; returning to idle"
        );
        if self.session_source == Some(LiveSource::UserView) {
            self.user_view_retry_after = Some(now() + USER_VIEW_RETRY);
        }
        self.process_signals(VecDeque::from([StateTransition::LiveLost(reason)]))
            .await
    }

    /// If the daily budget is exhausted, divert `MotionDetected` into
    /// `BudgetExhausted` so the orchestrator never tries to wake the
    /// camera in the first place. Side-effect: emits a budget-decision
    /// metric.
    fn intercept_budget(&mut self, signal: StateTransition) -> StateTransition {
        if !matches!(signal, StateTransition::MotionDetected) {
            return signal;
        }
        let too_little_to_start = |remaining: &chrono::Duration| {
            *remaining
                < chrono::Duration::seconds(ACTIVATION_SURCHARGE_SECS + MIN_USEFUL_SESSION_SECS)
        };
        match self.budget.poll(moment()) {
            BudgetVerdict::Available { remaining }
                if self.state == CameraState::Idle && too_little_to_start(&remaining) =>
            {
                debug!(
                    remaining_secs = remaining.num_seconds(),
                    "quota left is below an activation's cost; not waking the camera"
                );
                self.metrics
                    .record_budget(&self.camera_id, BudgetDecision::Denied);
                StateTransition::BudgetExhausted
            }
            BudgetVerdict::Exhausted => {
                self.metrics
                    .record_budget(&self.camera_id, BudgetDecision::Denied);
                StateTransition::BudgetExhausted
            }
            BudgetVerdict::Unlimited | BudgetVerdict::Available { .. } => {
                self.metrics
                    .record_budget(&self.camera_id, BudgetDecision::Granted);
                signal
            }
        }
    }

    /// Why a relay lets go of the stream: to probe for the view's end
    /// (the camera only reports `idle` once released), or because the
    /// cap is reached when probing is off.
    fn relay_release_signal(&self) -> StateTransition {
        if let Some(every) = self.probe_interval {
            info!(
                every_secs = every.as_secs(),
                grace_secs = USER_VIEW_PROBE_GRACE.as_secs(),
                "releasing the relayed view to learn whether the app still views"
            );
            StateTransition::UserViewProbe
        } else {
            info!(
                cap_secs = self.relay_cap.as_secs(),
                "relay of the user's view reached the hard cap; releasing the camera"
            );
            StateTransition::MaxLiveExceeded
        }
    }

    async fn handle_deadline(&mut self) -> Result<(), DomainError> {
        let signal = match &self.state {
            CameraState::Idle => {
                if self.probe_until.is_none_or(|at| now() < at) {
                    return Ok(());
                }
                self.probe_until = None;
                let Some(signal) = self.user_view_relay_signal() else {
                    return Ok(());
                };
                info!("no idle report after the probe; the app still views, relaying again");
                signal
            }
            CameraState::Live if self.session_source == Some(LiveSource::UserView) => {
                if self.relay_deadline.is_none_or(|at| now() < at) {
                    return Ok(());
                }
                self.relay_release_signal()
            }
            CameraState::Live => {
                if self.budget.poll(moment()) == BudgetVerdict::Exhausted {
                    info!("daily live budget exhausted mid-session; releasing the camera");
                    self.metrics
                        .record_budget(&self.camera_id, BudgetDecision::Denied);
                    StateTransition::BudgetExhausted
                } else if let Some(until) = self.manual_until {
                    if now() < until {
                        return Ok(());
                    }
                    // The hold is over. Recent real motion keeps the session
                    // under the normal cooldown and cap; otherwise it ends
                    // without the motion hold-off of a capped session.
                    if self.motion_active() {
                        self.manual_until = None;
                        return Ok(());
                    }
                    StateTransition::CooldownExpired
                } else {
                    match self.debouncer.poll(now()) {
                        DebouncerVerdict::DebounceExpired => StateTransition::CooldownExpired,
                        DebouncerVerdict::MaxLiveExceeded => StateTransition::MaxLiveExceeded,
                        DebouncerVerdict::KeepLive | DebouncerVerdict::Idle => return Ok(()),
                    }
                }
            }
            CameraState::Failed { .. } => StateTransition::BackoffElapsed,
            CameraState::BatteryProtect { .. } => {
                // The monotonic sleep ended before the wall clock reached
                // the boundary (it ran slow, or was stepped back): wait for
                // the boundary again rather than reset on the old day.
                if self.budget.poll(moment()) == BudgetVerdict::Exhausted {
                    self.battery_reset_at = Some(self.battery_reset_deadline());
                    return Ok(());
                }
                StateTransition::BudgetReset
            }
            CameraState::Activating => return Ok(()),
        };
        self.process_signals(VecDeque::from([signal])).await
    }

    /// After a motion session cut by the continuous-live cap, or lost
    /// within [`MIN_USEFUL_SESSION_SECS`] of its attach, hold motion off
    /// for [`Self::rearm_hold`].
    fn arm_motion_hold(&mut self, from: &CameraState, to: &CameraState, signal: &StateTransition) {
        if *from != CameraState::Live
            || *to != CameraState::Idle
            || self.session_source != Some(LiveSource::Motion)
        {
            return;
        }
        let attached_for = self
            .live_attached_at
            .take()
            .map(|at| now().saturating_duration_since(at));
        let early_loss = matches!(signal, StateTransition::LiveLost(_))
            && attached_for.is_some_and(|d| d.as_secs() < MIN_USEFUL_SESSION_SECS.unsigned_abs());
        if matches!(signal, StateTransition::MaxLiveExceeded) || early_loss {
            info!(
                hold_secs = self.rearm_hold.as_secs(),
                "motion held off after a capped or short session"
            );
            self.motion_rearm_after = Some(now() + self.rearm_hold);
        }
    }

    async fn process_signals(
        &mut self,
        mut signals: VecDeque<StateTransition>,
    ) -> Result<(), DomainError> {
        while let Some(signal) = signals.pop_front() {
            let from = self.state.clone();
            let to = self.count_failure(&signal, transition(&from, &signal));
            if to == from {
                debug!(?signal, ?from, "no-op transition");
                continue;
            }
            // The pulse behind a trigger signal: a ring and a motion drive
            // the same transition and would read the same.
            let trigger = matches!(
                signal,
                StateTransition::MotionDetected | StateTransition::BudgetReset
            )
            .then(|| self.pending_trigger.take())
            .flatten();
            if let Some(trigger) = trigger {
                info!(?from, ?to, ?signal, trigger, "state transition");
            } else {
                info!(?from, ?to, ?signal, "state transition");
            }
            self.arm_motion_hold(&from, &to, &signal);
            self.state = to.clone();
            // ADR 0004 invariant: the session handle lives exactly as
            // long as the camera is live. Dropping it here, before any
            // side effect awaits, makes a late report unobservable.
            if !matches!(to, CameraState::Live) {
                self.live = None;
                self.relay_deadline = None;
                self.manual_until = None;
            }
            if !matches!(to, CameraState::Live | CameraState::Activating) {
                self.manual_requested = false;
            }
            // Every entry into `Failed` arms the backoff, whatever the
            // previous state: an `Offline` report while idle used to enter
            // `Failed` with no deadline and stay there until a restart.
            if let CameraState::Failed { retries, .. } = &to {
                self.failed_deadline = Some(now() + backoff_duration(*retries));
            }
            self.battery_reset_at = match &to {
                CameraState::BatteryProtect { .. } => self
                    .battery_reset_at
                    .or_else(|| Some(self.battery_reset_deadline())),
                _ => None,
            };
            self.probe_until = match (&to, &signal) {
                (CameraState::Idle, StateTransition::UserViewProbe) => {
                    Some(now() + USER_VIEW_PROBE_GRACE)
                }
                (CameraState::Idle, _) => self.probe_until,
                _ => None,
            };
            self.session_source = match (&to, &signal) {
                (CameraState::Activating, StateTransition::UserViewStarted) => {
                    Some(LiveSource::UserView)
                }
                (CameraState::Activating, _) => Some(LiveSource::Motion),
                (CameraState::Live, _) => self.session_source,
                _ => None,
            };
            self.metrics
                .record_state_change(&self.camera_id, &from, &to, signal_label(&signal));
            // Failures: increment retry counter on Failed entry.
            if let CameraState::Failed { retries, .. } = &to {
                self.metrics.record_failure(&self.camera_id, *retries);
            }
            // Budget reset: surface the reset decision for completeness.
            if matches!(signal, StateTransition::BudgetReset) {
                self.metrics
                    .record_budget(&self.camera_id, BudgetDecision::Reset);
            }
            // The admin layer must see the committed state during the side
            // effect that follows (a negotiation takes seconds); the
            // loop-top publish alone would show the previous state until
            // this signal is fully handled.
            self.publish_snapshot();
            // Leaving `Activating` on anything but the attach's own outcome
            // (admin idle, offline, budget, shutdown): stop the attempt
            // before the exit arm detaches. A no-op when the outcome itself
            // brought us here.
            if matches!(from, CameraState::Activating) {
                self.cancel_pending_attach().await;
            }
            let follow_ups = self.apply_state_change(&from, &to).await?;
            for f in follow_ups {
                signals.push_back(f);
            }
        }
        Ok(())
    }

    /// Number a `Failed` entry by the failure streak rather than the
    /// reducer's fresh 0, so the backoff grows across failures separated
    /// by a retry from `Idle`. Only a `Failure` signal counts: other
    /// signals leave a `Failed` state as it is.
    fn count_failure(&mut self, signal: &StateTransition, to: CameraState) -> CameraState {
        match (signal, to) {
            (StateTransition::Failure(_), CameraState::Failed { reason, .. }) => {
                let retries = self.failure_streak;
                self.failure_streak = self.failure_streak.saturating_add(1);
                CameraState::Failed { reason, retries }
            }
            (_, to) => to,
        }
    }

    async fn apply_state_change(
        &mut self,
        from: &CameraState,
        to: &CameraState,
    ) -> Result<Vec<StateTransition>, DomainError> {
        let follow_ups = Vec::new();
        match (from, to) {
            // Cold-start activation: start the attach as a task of its own;
            // its outcome comes back through the run loop.
            (CameraState::Idle, CameraState::Activating) => {
                if self.session_source == Some(LiveSource::UserView) {
                    self.start_user_view_relay();
                } else {
                    self.budget.charge(
                        Local::now().naive_local(),
                        chrono::Duration::seconds(ACTIVATION_SURCHARGE_SECS),
                    );
                    self.start_activation();
                }
            }
            // Activation succeeded. A relay of the user's view has no
            // cooldown and costs no battery of ours: it is not debounced
            // and not charged to the daily budget.
            (CameraState::Activating, CameraState::Live) => {
                self.failure_streak = 0;
                if self.session_source == Some(LiveSource::UserView) {
                    let segment = self.probe_interval.unwrap_or(self.relay_cap);
                    self.relay_deadline = Some(now() + segment);
                } else {
                    self.live_attached_at = Some(now());
                    if self.manual_requested {
                        self.manual_until = Some(now() + self.manual_hold);
                    }
                    self.debouncer.on_live_attached(now());
                    self.budget.on_live_started(moment());
                }
            }
            // Attach refused because the user watches in the Arlo app (or,
            // defensively, the quota ran out mid-negotiation): release
            // whatever the attempt left behind, no backoff.
            (CameraState::Activating, CameraState::Idle | CameraState::BatteryProtect { .. }) => {
                self.last_session_end = Some(now());
                let _ = within("detach_live", self.media.detach_live(&self.camera_id)).await;
                self.stop_arlo_live().await;
                self.debouncer.on_idle();
            }
            // Cooldown / max-live / loss → idle, or budget exhausted
            // mid-session → battery-protect: release the session either way.
            (CameraState::Live, CameraState::Idle | CameraState::BatteryProtect { .. }) => {
                self.detach_and_refresh().await;
            }
            // Anywhere → Failed (transient error).
            (CameraState::Activating | CameraState::Live, CameraState::Failed { .. }) => {
                // A failed attempt starts the manual-wake interval too, or a
                // wake that keeps failing could repeat every backoff.
                self.last_session_end = Some(now());
                let _ = within("detach_live", self.media.detach_live(&self.camera_id)).await;
                self.stop_arlo_live().await;
                self.budget.on_live_ended(moment());
                self.debouncer.on_idle();
            }
            // Failed → Idle (backoff elapsed; ready to retry).
            (CameraState::Failed { .. }, CameraState::Idle) => {
                self.failed_deadline = None;
            }
            // Entering or leaving BatteryProtect without a session: no
            // pulse may carry its debouncer state into the next session,
            // or the hard cap would cut it right after the attach.
            (CameraState::Idle, CameraState::BatteryProtect { .. }) => {
                self.debouncer.on_idle();
            }
            (CameraState::BatteryProtect { .. }, CameraState::Idle) => {
                self.debouncer.on_idle();
                debug!("budget reset; ready to wake on motion");
            }
            // No-op transitions (already filtered by process_signals).
            _ => {}
        }
        Ok(follow_ups)
    }

    /// Bring up a fresh live session. The media adapter owns the
    /// WebRTC offer/answer round-trip (via `signaler`); the orchestrator
    /// only drives the splice and keeps teardown symmetric.
    ///
    /// The attach runs as a task of its own, so this task keeps serving its
    /// mailbox, admin commands and shutdown while it is pending, and the run
    /// loop bounds it by [`ACTIVATION_TIMEOUT`]. The attach is cancel-safe;
    /// every exit from `Activating` detaches and tears down.
    fn start_activation(&mut self) {
        let media = Arc::clone(&self.media);
        let signaler = Arc::clone(&self.signaler);
        let camera = self.camera_id.clone();
        let attach = async move { media.attach_live(&camera, signaler.as_ref()).await };
        let task = tokio::spawn(tracing::Instrument::in_current_span(attach));
        self.track_attach(task, LiveSource::Motion);
    }

    /// Whether a report of the user's view should start a relay now: only
    /// from `Idle`, and not within [`USER_VIEW_RETRY`] of a failed or lost
    /// relay (the reports repeat about every 10 s while the view runs).
    fn user_view_relay_signal(&self) -> Option<StateTransition> {
        if self.state != CameraState::Idle {
            return None;
        }
        if self
            .user_view_retry_after
            .is_some_and(|until| now() < until)
        {
            debug!("user view reported again within the relay retry guard; not retrying yet");
            return None;
        }
        Some(StateTransition::UserViewStarted)
    }

    /// Relay the user's view in the Arlo app (ADR 0007): fetch its
    /// watch-along stream and attach it as the live source. A failure
    /// returns to idle without backoff and arms the retry guard; the idle
    /// frame keeps saying where the live picture is.
    ///
    /// Runs as a task of its own like [`Self::start_activation`]; the
    /// `Activating → Idle` exit then releases the relay.
    fn start_user_view_relay(&mut self) {
        let media = Arc::clone(&self.media);
        let user_views = Arc::clone(&self.user_views);
        let camera = self.camera_id.clone();
        let attach = async move {
            let url = user_views.watch_along_url(&camera).await?;
            media.attach_user_view(&camera, &url).await
        };
        let task = tokio::spawn(tracing::Instrument::in_current_span(attach));
        self.track_attach(task, LiveSource::UserView);
    }

    /// Remember the attach in progress and its deadline.
    fn track_attach(&mut self, task: tokio::task::JoinHandle<AttachResult>, source: LiveSource) {
        let started = now();
        self.pending_attach = Some(PendingAttach {
            task,
            deadline: started + ACTIVATION_TIMEOUT,
            started,
            source,
        });
    }

    /// Stop the attach in progress, if any, and give it a moment to unwind.
    async fn cancel_pending_attach(&mut self) {
        if let Some(pending) = self.pending_attach.take() {
            stop_attach_task(pending.task).await;
        }
    }

    /// Apply the outcome of the attach: the branches the inline code had,
    /// plus the timeout.
    async fn finish_activation(&mut self, pending: PendingAttach, outcome: AttachOutcome) {
        let PendingAttach {
            task,
            started,
            source,
            ..
        } = pending;
        if matches!(outcome, AttachOutcome::TimedOut) {
            stop_attach_task(task).await;
        }
        let latency = elapsed_ms(started);
        let signal = match (source, outcome) {
            (_, AttachOutcome::Done(Ok(session))) => {
                self.live = Some(session);
                self.metrics
                    .record_splice(&self.camera_id, SpliceOutcome::Success, latency);
                if source == LiveSource::UserView {
                    info!("relaying the user's live view from the Arlo app");
                }
                StateTransition::LiveAttached
            }
            (LiveSource::Motion, AttachOutcome::Done(Err(DomainError::CameraBusy(reason)))) => {
                info!(%reason, "camera busy with a user view in the Arlo app; not activating");
                self.user_view_until = Some(now() + USER_VIEW_HOLD);
                self.sync_user_view_notice().await;
                StateTransition::CameraBusy
            }
            (LiveSource::Motion, failed) => {
                let reason = failed.failure_reason();
                warn!(error = %reason, latency_ms = latency, "attach_live failed");
                self.metrics
                    .record_splice(&self.camera_id, SpliceOutcome::AttachFailed, latency);
                StateTransition::Failure(reason)
            }
            (LiveSource::UserView, failed) => {
                warn!(error = %failed.failure_reason(), latency_ms = latency, "user view not relayed; idle frame keeps the notice");
                self.metrics
                    .record_splice(&self.camera_id, SpliceOutcome::AttachFailed, latency);
                self.user_view_retry_after = Some(now() + USER_VIEW_RETRY);
                StateTransition::UserViewUnavailable
            }
        };
        if let Err(e) = self.process_signals(VecDeque::from([signal])).await {
            warn!(error = %e, "applying the attach outcome failed");
        }
    }

    /// A pending attach must not outlive the task: leave `Activating` with
    /// the signals the inline race against shutdown used to return.
    async fn abandon_activation(&mut self) {
        if self.pending_attach.is_none() {
            return;
        }
        info!("shutdown during the activation; releasing the camera");
        let signal = if self.session_source == Some(LiveSource::UserView) {
            StateTransition::UserViewUnavailable
        } else {
            StateTransition::Failure(SHUTDOWN_DURING_ACTIVATION.to_string())
        };
        if let Err(e) = self.process_signals(VecDeque::from([signal])).await {
            warn!(error = %e, "abandoning the activation failed");
        }
    }

    /// Detach the live source and refresh the idle thumbnail.
    /// Best-effort: thumbnail-fetch failures are logged but never
    /// propagated — the synthetic black-frame fallback in the media
    /// adapter handles the missing-image case.
    async fn detach_and_refresh(&mut self) {
        self.last_session_end = Some(now());
        if let Some(Err(e)) = within("detach_live", self.media.detach_live(&self.camera_id)).await {
            warn!(error = %e, "detach_live failed");
        }
        self.stop_arlo_live().await;
        if self.session_source != Some(LiveSource::UserView) {
            self.budget.on_live_ended(moment());
        }
        self.debouncer.on_idle();
        self.refresh_idle_thumbnail().await;
        self.sync_user_view_notice().await;
    }

    /// Fetch the camera's latest snapshot and hand it to the media
    /// adapter so the idle STANDBY screen shows it. Best-effort:
    /// failures are logged, never propagated — the synthetic
    /// black-frame fallback covers the missing-image case. Called both
    /// on startup (so the first idle view already shows a thumbnail)
    /// and after every live session ends.
    async fn refresh_idle_thumbnail(&self) {
        match self.thumbnails.last_thumbnail(&self.camera_id).await {
            Ok(Some(jpeg)) => {
                if let Err(e) = self.media.refresh_thumbnail(&self.camera_id, jpeg).await {
                    warn!(error = %e, "refresh_thumbnail failed");
                }
            }
            Ok(None) => debug!("no thumbnail available; idle frame stays synthetic"),
            Err(e) => warn!(error = %e, "thumbnail fetch failed"),
        }
    }

    async fn handle_shutdown(&mut self) {
        // The task ends here; drop the session handle so a report that
        // races the shutdown is never acted upon.
        self.live = None;
        if matches!(self.state, CameraState::Live) {
            if let Some(Err(e)) =
                within("detach_live", self.media.detach_live(&self.camera_id)).await
            {
                warn!(error = %e, "detach on shutdown failed");
            }
            self.budget.on_live_ended(moment());
        }
        // Always release any upstream session (also covers `Activating`
        // mid-negotiation) — idempotent; a leaked WebRTC session keeps
        // the camera streaming and drains its battery.
        self.stop_arlo_live().await;
    }

    /// Best-effort release of the upstream Arlo signaling session.
    /// Paired with every `media.detach_live` so no live exit — cooldown,
    /// max-live, failure, or shutdown — can leave a WebRTC session
    /// draining the camera battery.
    async fn stop_arlo_live(&self) {
        if let Some(Err(e)) = within("teardown", self.signaler.teardown(&self.camera_id)).await {
            warn!(error = %e, "teardown failed (upstream session may linger)");
        }
    }
}

/// The orchestrator's monotonic clock. Taken from tokio so that a paused
/// test clock (`start_paused`) drives every deadline, guard and debounce
/// computation consistently; in production it is the plain monotonic
/// clock.
fn now() -> Instant {
    tokio::time::Instant::now().into_std()
}

/// Now, on both clocks: the wall clock for the budget's daily window, the
/// orchestrator's monotonic clock (paused in tests) for durations.
fn moment() -> Moment {
    Moment {
        wall: now_local(),
        mono: now(),
    }
}

/// Sleep until `deadline` or block forever when `None`. Used inside
/// `tokio::select!` so the deadline arm can be short-circuited when
/// the orchestrator has nothing to wait for. Converts the
/// [`std::time::Instant`] used by the debouncer into the
/// [`tokio::time::Instant`] required by [`tokio::time::sleep_until`]
/// so a paused tokio clock (in tests) drives the wake-up.
async fn maybe_sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(d) => tokio::time::sleep_until(tokio::time::Instant::from_std(d)).await,
        None => std::future::pending::<()>().await,
    }
}

/// Resolves when the pending attach finishes or its deadline passes;
/// never when there is none.
async fn attach_finished(pending: Option<&mut PendingAttach>) -> AttachOutcome {
    let Some(pending) = pending else {
        return std::future::pending().await;
    };
    select! {
        biased;
        joined = &mut pending.task => match joined {
            Ok(result) => AttachOutcome::Done(result),
            Err(e) => AttachOutcome::Crashed(e.to_string()),
        },
        () = maybe_sleep_until(Some(pending.deadline)) => AttachOutcome::TimedOut,
    }
}

/// Abort an attach and give it a moment to unwind, so the detach that
/// follows finds nothing half-built. A task blocked in a synchronous call
/// cannot be aborted: the grace period ends the wait.
async fn stop_attach_task(task: tokio::task::JoinHandle<AttachResult>) {
    task.abort();
    if tokio::time::timeout(ATTACH_ABORT_GRACE, task)
        .await
        .is_err()
    {
        warn!("aborted attach still running after the grace period; detaching anyway");
    }
}

/// Bound one side effect of the camera task. `None` when it ran out of time.
async fn within<T>(op: &'static str, effect: impl std::future::Future<Output = T>) -> Option<T> {
    match tokio::time::timeout(SIDE_EFFECT_TIMEOUT, effect).await {
        Ok(out) => Some(out),
        Err(_) => {
            error!(
                op,
                timeout_secs = SIDE_EFFECT_TIMEOUT.as_secs(),
                "side effect exceeded its bound; the camera task continues"
            );
            None
        }
    }
}

/// Await the live session's loss report, or block forever when there is
/// no session — so the `select!` arm never fires (and never busy-loops)
/// in `Idle` / `Activating` / `BatteryProtect` / `Failed`.
async fn live_lost(session: Option<&mut LiveSession>) -> LiveLossReason {
    match session {
        Some(s) => s.lost().await,
        None => std::future::pending::<LiveLossReason>().await,
    }
}

/// `mpsc::Receiver::recv()` if the channel is still considered open;
/// otherwise block forever. Lets the `tokio::select!` admin arm be
/// disabled at runtime by flipping `open` to `false` once the receiver
/// has reported `None`.
async fn recv_admin(
    rx: &mut mpsc::Receiver<crate::admin::AdminCommand>,
    open: bool,
) -> Option<crate::admin::AdminCommand> {
    if open {
        rx.recv().await
    } else {
        std::future::pending::<Option<crate::admin::AdminCommand>>().await
    }
}

/// Convert a [`StateTransition`] to a stable kebab-case label for
/// metrics. Short names keep Prometheus label cardinality bounded.
fn signal_label(s: &StateTransition) -> &'static str {
    match s {
        StateTransition::MotionDetected => "motion-detected",
        StateTransition::LiveAttached => "live-attached",
        StateTransition::LiveReady => "live-ready",
        StateTransition::CooldownExpired => "cooldown-expired",
        StateTransition::MaxLiveExceeded => "max-live-exceeded",
        StateTransition::BudgetExhausted => "budget-exhausted",
        StateTransition::BudgetReset => "budget-reset",
        StateTransition::Failure(_) => "failure",
        StateTransition::BackoffElapsed => "backoff-elapsed",
        StateTransition::LiveLost(reason) => reason.signal_label(),
        StateTransition::CameraBusy => "camera-busy",
        StateTransition::UserViewStarted => "user-view-started",
        StateTransition::UserViewEnded => "user-view-ended",
        StateTransition::UserViewUnavailable => "user-view-unavailable",
        StateTransition::UserViewProbe => "user-view-probe",
        StateTransition::ActivationAborted => "activation-aborted",
    }
}

/// Classify a fresh motion event given the *current* state and the
/// computed signal so the recorder gets a meaningful outcome:
/// - in `Failed`: suppressed
/// - signal diverted to `BudgetExhausted`: budget-exhausted
/// - already live or activating: absorbed (debouncer handles it)
/// - else: triggered
fn classify_motion(state: &CameraState, signal: &StateTransition) -> MotionOutcome {
    if matches!(signal, StateTransition::BudgetExhausted) {
        return MotionOutcome::BudgetExhausted;
    }
    match state {
        CameraState::Failed { .. } => MotionOutcome::SuppressedFailed,
        CameraState::Live | CameraState::Activating => MotionOutcome::Absorbed,
        _ => MotionOutcome::Triggered,
    }
}

/// Wall-clock milliseconds elapsed since `start`. Saturates to
/// `u64::MAX` instead of panicking on overflow.
fn elapsed_ms(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// Exponential backoff capped at 60 s.
fn backoff_duration(retries: u32) -> Duration {
    let secs = match retries {
        0 => 1,
        1 => 5,
        2 => 30,
        _ => 60,
    };
    Duration::from_secs(secs)
}

/// The admin-facing view of one camera's state. A free function so the
/// orchestrator's constructor and its `snapshot()` share one field list.
fn build_snapshot(
    camera_id: &CameraId,
    stream_name: &StreamName,
    state: &CameraState,
    budget: &LiveBudgetTracker,
    session_source: Option<LiveSource>,
    user_view: bool,
) -> CameraSnapshot {
    let state_label = match state {
        CameraState::Idle => "idle",
        CameraState::Activating => "activating",
        CameraState::Live => "live",
        CameraState::BatteryProtect { .. } => "battery-protect",
        CameraState::Failed { .. } => "failed",
    };
    let (last_failure, retries) = match state {
        CameraState::Failed { reason, retries } => (Some(reason.clone()), *retries),
        _ => (None, 0),
    };
    CameraSnapshot {
        id: camera_id.clone(),
        stream_name: stream_name.clone(),
        state: state_label.to_string(),
        live_secs_today: budget.spent_secs_today(),
        daily_budget_secs: budget.daily_budget_secs(),
        live_source: (*state == CameraState::Live)
            .then_some(session_source)
            .flatten()
            .map(|s| s.as_label().to_string()),
        last_failure,
        retries,
        user_view,
    }
}

/// Convenience: wall-clock now used by callers.
#[must_use]
pub fn now_local() -> NaiveDateTime {
    Local::now().naive_local()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::WakeOutcome;
    use async_trait::async_trait;
    use bytes::Bytes;
    use futures::stream::BoxStream;
    use streamer_domain::config::CooldownConfig;
    use streamer_domain::event::ConnectionStatus;
    use streamer_domain::port::ArloEventSource;
    use streamer_domain::stream::SignalingAnswer;
    use tokio::sync::Mutex;

    // ---------- Hand-written test doubles ----------
    //
    // We don't use mockall here because we need fine-grained control
    // over which port returns which value across multiple awaits, and
    // mockall's expectation API gets noisy fast for state machines.
    // Hand-written doubles keep tests readable.

    #[derive(Default)]
    struct StubSignaler {
        responses: Mutex<VecDeque<Result<SignalingAnswer, DomainError>>>,
        calls: Mutex<u32>,
        stops: Mutex<u32>,
    }

    impl StubSignaler {
        async fn push_response(&self, r: Result<SignalingAnswer, DomainError>) {
            self.responses.lock().await.push_back(r);
        }
        fn with_responses(rs: Vec<Result<SignalingAnswer, DomainError>>) -> Arc<Self> {
            Arc::new(Self {
                responses: Mutex::new(VecDeque::from(rs)),
                calls: Mutex::new(0),
                stops: Mutex::new(0),
            })
        }
        /// Number of `negotiate` calls.
        async fn call_count(&self) -> u32 {
            *self.calls.lock().await
        }
        /// Number of `teardown` calls.
        async fn stop_count(&self) -> u32 {
            *self.stops.lock().await
        }
    }

    #[async_trait]
    impl WebrtcSignaler for StubSignaler {
        async fn negotiate(
            &self,
            _camera: &CameraId,
            offer: &mut dyn streamer_domain::port::OfferBuilder,
        ) -> Result<SignalingAnswer, DomainError> {
            *self.calls.lock().await += 1;
            offer.build_offer(&[]).await?;
            self.responses
                .lock()
                .await
                .pop_front()
                .unwrap_or_else(|| Ok(ok_answer()))
        }
        async fn teardown(&self, _camera: &CameraId) -> Result<(), DomainError> {
            *self.stops.lock().await += 1;
            Ok(())
        }
    }

    /// A signaler that holds the negotiation until `release` is called,
    /// so a test can observe the orchestrator mid-activation.
    struct HeldSignaler {
        release: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
        stops: std::sync::atomic::AtomicU32,
    }

    impl HeldSignaler {
        fn new() -> (Arc<Self>, tokio::sync::oneshot::Sender<()>) {
            let (tx, rx) = tokio::sync::oneshot::channel();
            (
                Arc::new(Self {
                    release: Mutex::new(Some(rx)),
                    stops: std::sync::atomic::AtomicU32::new(0),
                }),
                tx,
            )
        }
    }

    #[async_trait]
    impl WebrtcSignaler for HeldSignaler {
        async fn negotiate(
            &self,
            _camera: &CameraId,
            offer: &mut dyn streamer_domain::port::OfferBuilder,
        ) -> Result<SignalingAnswer, DomainError> {
            offer.build_offer(&[]).await?;
            let gate = self.release.lock().await.take();
            if let Some(gate) = gate {
                let _ = gate.await;
            }
            Ok(ok_answer())
        }
        async fn teardown(&self, _camera: &CameraId) -> Result<(), DomainError> {
            self.stops
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(())
        }
    }

    /// The media half of a negotiation, for doubles that need no SDP.
    struct StaticOffer;

    #[async_trait]
    impl streamer_domain::port::OfferBuilder for StaticOffer {
        async fn build_offer(
            &mut self,
            _ice_servers: &[streamer_domain::stream::IceServer],
        ) -> Result<String, DomainError> {
            Ok("offer".to_string())
        }
    }

    #[derive(Default)]
    struct StubThumbnails;

    #[async_trait]
    impl ArloThumbnailSource for StubThumbnails {
        async fn last_thumbnail(&self, _camera: &CameraId) -> Result<Option<Bytes>, DomainError> {
            Ok(None)
        }
    }

    #[derive(Default)]
    struct RecordingMedia {
        events: Mutex<Vec<MediaCall>>,
        /// One notifier per `attach_live`, in order. Retained on purpose:
        /// a double that dropped it would resolve the session as
        /// `AdapterDropped` and flip the orchestrator to Idle at once.
        notifiers: Mutex<Vec<streamer_domain::stream::LiveLossNotifier>>,
        /// When `false`, notifiers are dropped immediately — simulates an
        /// adapter that vanishes under a live session.
        retain_notifiers: std::sync::atomic::AtomicBool,
        /// `set_user_view_notice` calls, in order.
        notices: Mutex<Vec<bool>>,
        /// When `true`, `set_user_view_notice` records the call and fails.
        fail_notices: std::sync::atomic::AtomicBool,
        /// When `true`, `attach_live` and `attach_user_view` never complete.
        hang_attach: std::sync::atomic::AtomicBool,
    }

    #[derive(Debug, PartialEq, Eq)]
    enum MediaCall {
        Register,
        AttachLive(String),
        AttachUserView,
        DetachLive,
        RefreshThumbnail,
    }

    /// `UserViewSource` double: scripted answers, calls counted.
    struct StubUserViews {
        responses: Mutex<VecDeque<Result<streamer_domain::stream::WatchAlongUrl, DomainError>>>,
        calls: Mutex<u32>,
    }

    impl StubUserViews {
        fn with_responses(
            responses: Vec<Result<streamer_domain::stream::WatchAlongUrl, DomainError>>,
        ) -> Arc<Self> {
            Arc::new(Self {
                responses: Mutex::new(responses.into()),
                calls: Mutex::new(0),
            })
        }
        /// Always hands out a relayable URL.
        fn always() -> Arc<Self> {
            Self::with_responses(vec![])
        }
        async fn call_count(&self) -> u32 {
            *self.calls.lock().await
        }
    }

    fn view_url() -> streamer_domain::stream::WatchAlongUrl {
        streamer_domain::stream::WatchAlongUrl::parse("rtsps://1.2.3.4:443/live/x?t=1").unwrap()
    }

    #[async_trait]
    impl UserViewSource for StubUserViews {
        async fn watch_along_url(
            &self,
            _camera: &CameraId,
        ) -> Result<streamer_domain::stream::WatchAlongUrl, DomainError> {
            *self.calls.lock().await += 1;
            self.responses
                .lock()
                .await
                .pop_front()
                .unwrap_or_else(|| Ok(view_url()))
        }
    }

    impl RecordingMedia {
        fn new() -> Arc<Self> {
            let m = Self::default();
            m.retain_notifiers
                .store(true, std::sync::atomic::Ordering::Relaxed);
            Arc::new(m)
        }
        fn dropping_notifiers() -> Arc<Self> {
            Arc::new(Self::default())
        }
        async fn calls(&self) -> Vec<MediaCall> {
            std::mem::take(&mut *self.events.lock().await)
        }
        async fn notices(&self) -> Vec<bool> {
            self.notices.lock().await.clone()
        }
        /// Make every `set_user_view_notice` call fail (or succeed again).
        fn fail_notices(&self, fail: bool) {
            self.fail_notices
                .store(fail, std::sync::atomic::Ordering::Relaxed);
        }
        /// Make every attach hang for ever (or complete again).
        fn hang_attach(&self, hang: bool) {
            self.hang_attach
                .store(hang, std::sync::atomic::Ordering::Relaxed);
        }
        /// Report the `idx`-th session (0-based, in attach order) lost.
        /// Returns what the notifier returned (`false` = unobservable).
        async fn fail_live(&self, idx: usize, reason: LiveLossReason) -> bool {
            let notifiers = self.notifiers.lock().await;
            match notifiers.get(idx) {
                Some(n) => n.notify(reason),
                None => panic!("no session #{idx} attached"),
            }
        }
    }

    #[async_trait]
    impl MediaMultiplexer for RecordingMedia {
        async fn register(&self, _camera: &CameraId) -> Result<(), DomainError> {
            self.events.lock().await.push(MediaCall::Register);
            Ok(())
        }
        async fn attach_live(
            &self,
            camera: &CameraId,
            signaler: &dyn WebrtcSignaler,
        ) -> Result<LiveSession, DomainError> {
            if self.hang_attach.load(std::sync::atomic::Ordering::Relaxed) {
                std::future::pending::<()>().await;
            }
            // Mirror the real adapter: the media leg owns the WebRTC
            // offer/answer round-trip. Surfacing the negotiate error as
            // an attach failure is exactly the production contract.
            let answer = signaler.negotiate(camera, &mut StaticOffer).await?;
            self.events
                .lock()
                .await
                .push(MediaCall::AttachLive(answer.session_id));
            let (session, notifier) = LiveSession::new();
            if self
                .retain_notifiers
                .load(std::sync::atomic::Ordering::Relaxed)
            {
                self.notifiers.lock().await.push(notifier);
            }
            Ok(session)
        }
        async fn detach_live(&self, _camera: &CameraId) -> Result<(), DomainError> {
            self.events.lock().await.push(MediaCall::DetachLive);
            Ok(())
        }
        async fn refresh_thumbnail(
            &self,
            _camera: &CameraId,
            _jpeg: Bytes,
        ) -> Result<(), DomainError> {
            self.events.lock().await.push(MediaCall::RefreshThumbnail);
            Ok(())
        }
        async fn current_thumbnail(
            &self,
            _camera: &CameraId,
        ) -> Result<Option<Bytes>, DomainError> {
            Ok(None)
        }
        async fn set_user_view_notice(
            &self,
            _camera: &CameraId,
            shown: bool,
        ) -> Result<(), DomainError> {
            self.notices.lock().await.push(shown);
            if self.fail_notices.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(DomainError::AdapterTransport(
                    "notice overlay unavailable".to_string(),
                ));
            }
            Ok(())
        }
        async fn attach_user_view(
            &self,
            _camera: &CameraId,
            _url: &streamer_domain::stream::WatchAlongUrl,
        ) -> Result<LiveSession, DomainError> {
            if self.hang_attach.load(std::sync::atomic::Ordering::Relaxed) {
                std::future::pending::<()>().await;
            }
            self.events.lock().await.push(MediaCall::AttachUserView);
            let (session, notifier) = LiveSession::new();
            if self
                .retain_notifiers
                .load(std::sync::atomic::Ordering::Relaxed)
            {
                self.notifiers.lock().await.push(notifier);
            }
            Ok(session)
        }
    }

    /// Unused but required by some test scaffolding.
    #[allow(dead_code)]
    struct StubEventSource;

    #[async_trait]
    impl ArloEventSource for StubEventSource {
        async fn subscribe(&self) -> Result<BoxStream<'static, CameraEvent>, DomainError> {
            Ok(Box::pin(futures::stream::empty()))
        }
        async fn connection_status(
            &self,
        ) -> Result<BoxStream<'static, ConnectionStatus>, DomainError> {
            Ok(Box::pin(futures::stream::empty()))
        }
    }

    fn camera_cfg(debounce: u64, max: u64) -> CameraConfig {
        camera_cfg_probing(debounce, max, 0)
    }

    fn camera_cfg_budget(debounce: u64, max: u64, budget: u64) -> CameraConfig {
        let mut cfg = camera_cfg(debounce, max);
        cfg.cooldown.daily_live_budget = budget;
        cfg
    }

    /// Like `build`, with the admin mailbox exposed.
    fn build_with_admin(
        cfg: &CameraConfig,
        sr: Arc<dyn WebrtcSignaler>,
        media: Arc<dyn MediaMultiplexer>,
    ) -> (
        CameraOrchestrator,
        mpsc::Sender<CameraEvent>,
        mpsc::Sender<crate::admin::AdminCommand>,
        CancellationToken,
    ) {
        let (tx, rx) = mpsc::channel(32);
        let (admin_tx, admin_rx) = mpsc::channel(8);
        let token = CancellationToken::new();
        let orch = CameraOrchestrator::new(
            cfg,
            sr,
            Arc::new(StubThumbnails),
            media,
            StubUserViews::always(),
            Arc::new(crate::metrics_noop::NoopRecorder),
            rx,
            admin_rx,
            token.clone(),
        )
        .expect("budget config valid");
        (orch, tx, admin_tx, token)
    }

    fn camera_cfg_probing(debounce: u64, max: u64, probe: u64) -> CameraConfig {
        CameraConfig {
            arlo_device_id: CameraId::new("CAM"),
            stream_name: streamer_domain::camera::StreamName::parse("cam").unwrap(),
            codec_hint: None,
            cooldown: CooldownConfig {
                debounce_secs: debounce,
                max_continuous_live: max,
                daily_live_budget: 0,
                budget_reset: "00:00".to_string(),
                user_view_probe_secs: probe,
                manual_live_secs: max,
            },
            video_encoder: None,
            bitrate_kbps: None,
        }
    }

    fn build(
        cfg: &CameraConfig,
        sr: Arc<dyn WebrtcSignaler>,
        media: Arc<dyn MediaMultiplexer>,
    ) -> (
        CameraOrchestrator,
        mpsc::Sender<CameraEvent>,
        CancellationToken,
    ) {
        build_with_views(cfg, sr, media, StubUserViews::always())
    }

    fn build_with_views(
        cfg: &CameraConfig,
        sr: Arc<dyn WebrtcSignaler>,
        media: Arc<dyn MediaMultiplexer>,
        views: Arc<dyn UserViewSource>,
    ) -> (
        CameraOrchestrator,
        mpsc::Sender<CameraEvent>,
        CancellationToken,
    ) {
        let (tx, rx) = mpsc::channel(32);
        let token = CancellationToken::new();
        let orch = CameraOrchestrator::new_minimal(
            cfg,
            sr,
            Arc::new(StubThumbnails),
            media,
            views,
            rx,
            token.clone(),
        )
        .expect("budget config valid");
        (orch, tx, token)
    }

    fn ok_answer() -> SignalingAnswer {
        SignalingAnswer {
            answer_sdp: "v=0\r\n".to_string(),
            session_id: "sess-test".to_string(),
        }
    }

    // ---------- Happy path ----------

    #[tokio::test(start_paused = true)]
    async fn motion_drives_idle_to_live_to_idle() {
        let cfg = camera_cfg(2, 60);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());

        let handle = tokio::spawn(orch.run());

        tx.send(CameraEvent::Motion {
            device_id: CameraId::new("CAM"),
        })
        .await
        .unwrap();

        // Yield enough times for activation to run + state to settle.
        tokio::time::sleep(Duration::from_millis(10)).await;
        // Still live: the session handle must not have resolved on its
        // own (guards the "doubles retain the notifier" rule).
        let before = media.calls().await;
        assert!(before.iter().any(|c| matches!(c, MediaCall::AttachLive(_))));
        assert!(!before.contains(&MediaCall::DetachLive));

        // Advance past the debounce deadline (debounce=2s).
        tokio::time::advance(Duration::from_secs(3)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;

        token.cancel();
        handle.await.unwrap();

        let calls = media.calls().await;
        assert!(before.contains(&MediaCall::Register));
        assert!(calls.contains(&MediaCall::DetachLive));
        // Teardown is symmetric: every detach pairs with a teardown.
        assert!(
            sr.stop_count().await >= 1,
            "teardown must pair with detach on the Live→Idle exit"
        );
        assert_eq!(sr.call_count().await, 1);
    }

    /// A doorbell ring is a trigger like motion: it goes live (a ring
    /// reaches a shared account; the doorbell's motion does not).
    #[tokio::test(start_paused = true)]
    async fn a_doorbell_ring_goes_live_like_motion() {
        let cfg = camera_cfg(2, 60);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (mut orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let pulses = Arc::new(PulseSpy::default());
        orch.metrics = pulses.clone();
        let handle = tokio::spawn(orch.run());

        tx.send(CameraEvent::Ring {
            device_id: CameraId::new("CAM"),
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;

        let calls = media.calls().await;
        token.cancel();
        handle.await.unwrap();
        assert!(calls.iter().any(|c| matches!(c, MediaCall::AttachLive(_))));
        assert_eq!(sr.call_count().await, 1);
        // Counted as a ring, not as motion.
        assert_eq!(
            *pulses.0.lock().unwrap(),
            [("ring".to_string(), MotionOutcome::Triggered)]
        );
    }

    /// Records the trigger pulses, nothing else.
    #[derive(Default)]
    struct PulseSpy(std::sync::Mutex<Vec<(String, MotionOutcome)>>);

    impl MetricsRecorder for PulseSpy {
        fn record_state_change(&self, _: &CameraId, _: &CameraState, _: &CameraState, _: &str) {}
        fn record_motion(&self, _camera: &CameraId, trigger: &str, outcome: MotionOutcome) {
            self.0.lock().unwrap().push((trigger.to_string(), outcome));
        }
        fn record_budget(&self, _: &CameraId, _: BudgetDecision) {}
        fn record_splice(&self, _: &CameraId, _: SpliceOutcome, _: u64) {}
        fn record_failure(&self, _: &CameraId, _: u32) {}
        fn record_dropped_event(&self, _: &CameraId) {}
    }

    // ---------- Live-loss feedback (ADR 0004) ----------

    async fn drive_to_live(tx: &mpsc::Sender<CameraEvent>) {
        tx.send(CameraEvent::Motion {
            device_id: CameraId::new("CAM"),
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn live_lost_in_live_detaches_and_tears_down_before_debounce() {
        // debounce=60s: without the feedback path the output would stay
        // on the dead pad for a minute.
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        drive_to_live(&tx).await;
        assert!(!media.calls().await.contains(&MediaCall::DetachLive));

        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(media.fail_live(0, LiveLossReason::RtpStalled).await);
        tokio::time::sleep(Duration::from_millis(10)).await;

        // `StubThumbnails` yields no image, so the idle refresh after the
        // detach makes no media call; the detach itself is the proof.
        let calls = media.calls().await;
        assert_eq!(
            calls,
            vec![MediaCall::DetachLive],
            "loss must detach well before the debounce"
        );
        assert_eq!(
            sr.stop_count().await,
            1,
            "teardown pairs with the loss exit"
        );

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn live_lost_after_cooldown_exit_is_unobservable() {
        let cfg = camera_cfg(2, 60);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        drive_to_live(&tx).await;
        tokio::time::advance(Duration::from_secs(3)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        let calls = media.calls().await;
        assert_eq!(
            calls
                .iter()
                .filter(|c| **c == MediaCall::DetachLive)
                .count(),
            1
        );

        // The orchestrator dropped the handle on the cooldown exit: the
        // late report has nowhere to go and nothing else happens.
        assert!(!media.fail_live(0, LiveLossReason::EndOfStream).await);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(media.calls().await, Vec::<MediaCall>::new());
        assert_eq!(sr.stop_count().await, 1);

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn stale_loss_does_not_kill_the_next_session() {
        let cfg = camera_cfg(2, 60);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer()), Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        // Session 1 → cooldown → Idle.
        drive_to_live(&tx).await;
        tokio::time::advance(Duration::from_secs(3)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        // Session 2.
        drive_to_live(&tx).await;
        media.calls().await; // drain

        assert!(!media.fail_live(0, LiveLossReason::PeerDisconnected).await);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            media.calls().await.is_empty(),
            "session 1's notifier must not touch session 2"
        );

        assert!(media.fail_live(1, LiveLossReason::PeerDisconnected).await);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(media.calls().await.contains(&MediaCall::DetachLive));
        assert_eq!(sr.stop_count().await, 2);

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn adapter_dropping_its_notifier_returns_camera_to_idle() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::dropping_notifiers();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        drive_to_live(&tx).await;
        tokio::time::sleep(Duration::from_millis(10)).await;

        // Fail closed: no report, but the notifier is gone → Idle.
        let calls = media.calls().await;
        assert!(calls.contains(&MediaCall::DetachLive));
        assert_eq!(sr.stop_count().await, 1);

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn idle_orchestrator_makes_no_media_calls_over_a_long_wait() {
        // The live-lost arm must be pending, not firing, when idle.
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        let (orch, _tx, token) = build(&cfg, sr, media.clone());
        let handle = tokio::spawn(orch.run());

        tokio::time::sleep(Duration::from_millis(10)).await;
        tokio::time::advance(Duration::from_hours(6)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;

        token.cancel();
        handle.await.unwrap();
        assert_eq!(media.calls().await, vec![MediaCall::Register]);
    }

    #[test]
    fn signal_label_live_lost_carries_the_reason() {
        assert_eq!(
            signal_label(&StateTransition::LiveLost(LiveLossReason::RtpStalled)),
            "live-lost-rtp-stalled"
        );
    }

    // ---------- Snapshots → idle still ----------

    /// Thumbnail source that always has an image and counts its calls.
    #[derive(Default)]
    struct CountingThumbnails {
        calls: std::sync::atomic::AtomicU32,
    }

    impl CountingThumbnails {
        fn count(&self) -> u32 {
            self.calls.load(std::sync::atomic::Ordering::Relaxed)
        }
    }

    #[async_trait]
    impl ArloThumbnailSource for CountingThumbnails {
        async fn last_thumbnail(&self, _camera: &CameraId) -> Result<Option<Bytes>, DomainError> {
            self.calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(Some(Bytes::from_static(b"jpeg")))
        }
    }

    fn snapshot() -> CameraEvent {
        CameraEvent::SnapshotAvailable {
            device_id: CameraId::new("CAM"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn snapshot_refreshes_the_idle_still_only_when_it_is_visible() {
        let cfg = camera_cfg(2, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let thumbs = Arc::new(CountingThumbnails::default());
        let (tx, rx) = mpsc::channel(32);
        let token = CancellationToken::new();
        let orch = CameraOrchestrator::new_minimal(
            &cfg,
            sr,
            thumbs.clone(),
            media.clone(),
            StubUserViews::always(),
            rx,
            token.clone(),
        )
        .unwrap();
        let handle = tokio::spawn(orch.run());
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(thumbs.count(), 1, "startup primes the idle still");

        // Idle: a new snapshot refreshes the still at once.
        send(&tx, snapshot()).await;
        assert_eq!(thumbs.count(), 2);
        assert_eq!(
            media
                .calls()
                .await
                .iter()
                .filter(|c| **c == MediaCall::RefreshThumbnail)
                .count(),
            2
        );

        // Live: skipped, the session end refreshes instead.
        send(&tx, motion()).await;
        send(&tx, snapshot()).await;
        assert_eq!(
            thumbs.count(),
            2,
            "no refresh while the live video is on screen"
        );
        tokio::time::advance(Duration::from_secs(3)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(thumbs.count(), 3, "the session end refreshes the still");

        token.cancel();
        handle.await.unwrap();
    }

    // ---------- User views in the Arlo app (ADR 0005) ----------

    async fn send(tx: &mpsc::Sender<CameraEvent>, event: CameraEvent) {
        tx.send(event).await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    fn manual() -> CameraEvent {
        CameraEvent::ManualStream {
            device_id: CameraId::new("CAM"),
        }
    }

    fn manual_ended() -> CameraEvent {
        CameraEvent::ManualStreamEnded {
            device_id: CameraId::new("CAM"),
        }
    }

    fn motion() -> CameraEvent {
        CameraEvent::Motion {
            device_id: CameraId::new("CAM"),
        }
    }

    fn offline() -> CameraEvent {
        CameraEvent::Offline {
            device_id: CameraId::new("CAM"),
        }
    }

    fn online() -> CameraEvent {
        CameraEvent::Online {
            device_id: CameraId::new("CAM"),
        }
    }

    fn busy() -> DomainError {
        DomainError::CameraBusy("RTSP Streaming in progress".to_string())
    }

    #[tokio::test(start_paused = true)]
    async fn user_view_pauses_motion_activation_until_it_ends() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, manual()).await;
        send(&tx, motion()).await;
        assert_eq!(
            sr.call_count().await,
            0,
            "no WebRTC attach while the user watches"
        );
        assert_eq!(
            media.calls().await,
            vec![MediaCall::Register, MediaCall::AttachUserView],
            "the view is relayed instead"
        );

        send(&tx, manual_ended()).await;
        send(&tx, motion()).await;
        assert_eq!(
            sr.call_count().await,
            1,
            "motion activates once the view ended"
        );

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn user_view_never_triggers_a_webrtc_attach() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, manual()).await;
        send(&tx, manual_ended()).await;
        assert_eq!(sr.call_count().await, 0, "Arlo would refuse it (14001)");
        assert_eq!(
            media.calls().await,
            vec![
                MediaCall::Register,
                MediaCall::AttachUserView,
                MediaCall::DetachLive
            ]
        );

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn user_view_leaves_a_running_motion_session_alone_then_blocks_the_next() {
        let cfg = camera_cfg(2, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer()), Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await;
        media.calls().await;
        send(&tx, manual()).await;
        assert!(
            media.calls().await.is_empty(),
            "a user view must not end our running session"
        );
        // The session ends on its own debounce …
        tokio::time::advance(Duration::from_secs(3)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(media.calls().await.contains(&MediaCall::DetachLive));
        // … and while the user still watches, motion does not re-activate.
        send(&tx, motion()).await;
        assert_eq!(sr.call_count().await, 1);

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn user_view_hold_expires_without_an_idle_report() {
        // The view cannot be relayed here (no stream handed out), so the
        // camera stays idle with the notice; the hold alone must not pause
        // motion for good.
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let views = StubUserViews::with_responses(vec![Err(DomainError::AdapterTransport(
            "no stream".into(),
        ))]);
        let (orch, tx, token) = build_with_views(&cfg, sr.clone(), media.clone(), views);
        let handle = tokio::spawn(orch.run());

        send(&tx, manual()).await;
        tokio::time::advance(USER_VIEW_HOLD + Duration::from_secs(1)).await;
        send(&tx, motion()).await;
        assert_eq!(
            sr.call_count().await,
            1,
            "a lost idle report must not pause motion for good"
        );

        token.cancel();
        handle.await.unwrap();
    }

    // ---------- Relay of the user's view (ADR 0007) ----------

    #[tokio::test(start_paused = true)]
    async fn user_view_in_idle_relays_the_view_until_it_ends() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        let views = StubUserViews::always();
        let (orch, tx, token) = build_with_views(&cfg, sr.clone(), media.clone(), views.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, manual()).await;
        assert_eq!(
            media.calls().await,
            vec![MediaCall::Register, MediaCall::AttachUserView]
        );
        assert_eq!(views.call_count().await, 1);
        assert_eq!(sr.call_count().await, 0, "no WebRTC call for a relay");
        // A repeated view report changes nothing while relaying.
        send(&tx, manual()).await;
        assert_eq!(media.calls().await, Vec::<MediaCall>::new());
        assert_eq!(views.call_count().await, 1);

        send(&tx, manual_ended()).await;
        let calls = media.calls().await;
        assert_eq!(calls[0], MediaCall::DetachLive, "{calls:?}");
        assert_eq!(
            sr.stop_count().await,
            1,
            "teardown stays paired with detach"
        );

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn user_view_relay_ends_at_the_hard_cap_and_is_not_resumed() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        let views = StubUserViews::always();
        let (orch, tx, token) = build_with_views(&cfg, sr.clone(), media.clone(), views.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, manual()).await;
        assert_eq!(
            media.calls().await,
            vec![MediaCall::Register, MediaCall::AttachUserView]
        );
        tokio::time::advance(Duration::from_secs(299)).await;
        tokio::task::yield_now().await;
        assert!(
            media.calls().await.is_empty(),
            "still relaying before the cap"
        );

        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
        let calls = media.calls().await;
        assert_eq!(calls, vec![MediaCall::DetachLive], "{calls:?}");
        assert_eq!(sr.stop_count().await, 1, "teardown paired with detach");
        assert_eq!(
            views.call_count().await,
            1,
            "no new query without a new view report"
        );

        // The camera idles once we let go: the view's end is a no-op now.
        send(&tx, manual_ended()).await;
        assert_eq!(media.calls().await, Vec::<MediaCall>::new());

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn user_view_relay_probe_relays_again_when_no_idle_report_comes() {
        let cfg = camera_cfg_probing(60, 300, 60);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        let views = StubUserViews::always();
        let (orch, tx, token) = build_with_views(&cfg, sr.clone(), media.clone(), views.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, manual()).await;
        assert_eq!(
            media.calls().await,
            vec![MediaCall::Register, MediaCall::AttachUserView]
        );
        tokio::time::advance(Duration::from_secs(61)).await;
        tokio::task::yield_now().await;
        assert_eq!(
            media.calls().await,
            vec![MediaCall::DetachLive],
            "probe lets go"
        );
        assert_eq!(sr.stop_count().await, 1);

        // No idle report within the grace: the view goes on.
        tokio::time::advance(USER_VIEW_PROBE_GRACE + Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(media.calls().await, vec![MediaCall::AttachUserView]);
        assert_eq!(views.call_count().await, 2);

        // The next segment probes again, so the relay never runs past the cap unchecked.
        tokio::time::advance(Duration::from_secs(61)).await;
        tokio::task::yield_now().await;
        assert_eq!(media.calls().await, vec![MediaCall::DetachLive]);

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn user_view_relay_probe_stops_when_the_camera_reports_idle() {
        let cfg = camera_cfg_probing(60, 300, 60);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        let views = StubUserViews::always();
        let (orch, tx, token) = build_with_views(&cfg, sr.clone(), media.clone(), views.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, manual()).await;
        tokio::time::advance(Duration::from_secs(61)).await;
        tokio::task::yield_now().await;
        assert!(media.calls().await.contains(&MediaCall::DetachLive));

        assert_eq!(
            media.notices().await,
            vec![true],
            "the still says where the view is while the probe listens"
        );

        // The camera idles once released: the app had closed its view.
        send(&tx, manual_ended()).await;
        tokio::time::advance(USER_VIEW_PROBE_GRACE + Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert!(media.calls().await.is_empty(), "no relay without a view");
        assert_eq!(views.call_count().await, 1);
        assert_eq!(
            media.notices().await,
            vec![true, false],
            "notice down with the view"
        );

        // A new view in the app relays as usual.
        send(&tx, manual()).await;
        assert_eq!(media.calls().await, vec![MediaCall::AttachUserView]);

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn motion_during_a_relay_neither_starts_a_cooldown_nor_a_second_session() {
        let cfg = camera_cfg(2, 300);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, manual()).await;
        media.calls().await;
        send(&tx, motion()).await;
        tokio::time::advance(Duration::from_secs(10)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            media.calls().await.is_empty(),
            "a motion pulse must not end the relay through the debounce"
        );
        assert_eq!(sr.call_count().await, 0);

        send(&tx, manual_ended()).await;
        assert!(media.calls().await.contains(&MediaCall::DetachLive));
        // The view is over: the next pulse is an ordinary motion session.
        sr.push_response(Ok(ok_answer())).await;
        send(&tx, motion()).await;
        assert_eq!(sr.call_count().await, 1);

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn relay_failure_returns_to_idle_without_backoff_and_guards_retries() {
        let cfg = camera_cfg(60, 300);
        let media = RecordingMedia::new();
        let views = StubUserViews::with_responses(vec![Err(DomainError::AdapterTransport(
            "no stream".into(),
        ))]);
        let (orch, tx, token) = build_with_views(
            &cfg,
            StubSignaler::with_responses(vec![]),
            media.clone(),
            views.clone(),
        );
        let handle = tokio::spawn(orch.run());

        send(&tx, manual()).await;
        assert_eq!(views.call_count().await, 1);
        assert_eq!(
            media.notices().await,
            vec![true],
            "the idle frame keeps the notice"
        );
        // Within the guard: the repeated report is left alone.
        send(&tx, manual()).await;
        assert_eq!(views.call_count().await, 1);
        // Past it: the next report tries again, and this time it works.
        tokio::time::advance(USER_VIEW_RETRY + Duration::from_secs(1)).await;
        send(&tx, manual()).await;
        assert_eq!(views.call_count().await, 2);
        assert!(media.calls().await.contains(&MediaCall::AttachUserView));

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn relay_loss_returns_to_idle_and_is_not_retried_at_once() {
        let cfg = camera_cfg(60, 300);
        let media = RecordingMedia::new();
        let views = StubUserViews::always();
        let (orch, tx, token) = build_with_views(
            &cfg,
            StubSignaler::with_responses(vec![]),
            media.clone(),
            views.clone(),
        );
        let handle = tokio::spawn(orch.run());

        send(&tx, manual()).await;
        media.calls().await;
        assert!(media.fail_live(0, LiveLossReason::EndOfStream).await);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(media.calls().await.contains(&MediaCall::DetachLive));
        send(&tx, manual()).await;
        assert_eq!(
            views.call_count().await,
            1,
            "lost relay not retried within the guard"
        );

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn user_view_during_a_motion_session_does_not_replace_it() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let views = StubUserViews::always();
        let (orch, tx, token) = build_with_views(&cfg, sr, media.clone(), views.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await;
        media.calls().await;
        send(&tx, manual()).await;
        assert_eq!(media.calls().await, Vec::<MediaCall>::new());
        assert_eq!(views.call_count().await, 0);

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn user_view_notice_follows_the_app_view() {
        let cfg = camera_cfg(60, 300);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, StubSignaler::with_responses(vec![]), media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, manual()).await;
        send(&tx, manual()).await; // a repeated report changes nothing
        assert_eq!(media.notices().await, vec![true]);
        send(&tx, manual_ended()).await;
        assert_eq!(media.notices().await, vec![true, false]);

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn user_view_notice_clears_when_the_hold_expires() {
        // A view the daemon could not relay: the notice lives on the hold alone.
        let cfg = camera_cfg(60, 300);
        let media = RecordingMedia::new();
        let views = StubUserViews::with_responses(vec![Err(DomainError::AdapterTransport(
            "no stream".into(),
        ))]);
        let (orch, tx, token) = build_with_views(
            &cfg,
            StubSignaler::with_responses(vec![]),
            media.clone(),
            views,
        );
        let handle = tokio::spawn(orch.run());

        send(&tx, manual()).await;
        tokio::time::advance(USER_VIEW_HOLD.saturating_sub(Duration::from_secs(1))).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(media.notices().await, vec![true], "still inside the hold");
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            media.notices().await,
            vec![true, false],
            "a lost idle report must not leave the notice up"
        );

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn user_view_notice_is_shown_when_an_attach_is_refused_as_busy() {
        let cfg = camera_cfg(60, 300);
        let media = RecordingMedia::new();
        let sr = StubSignaler::with_responses(vec![Err(busy())]);
        let (orch, tx, token) = build(&cfg, sr, media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await;
        assert_eq!(media.notices().await, vec![true]);

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn camera_busy_attach_returns_to_idle_without_backoff() {
        // The bus missed the user view: the attach itself is refused.
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![Err(busy()), Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await;
        assert_eq!(sr.call_count().await, 1);
        assert_eq!(
            sr.stop_count().await,
            1,
            "a refused attach still releases the signaling"
        );
        // The refusal marked the camera as viewed: motion is paused …
        send(&tx, motion()).await;
        assert_eq!(sr.call_count().await, 1);
        // … and once the view ends, the next pulse activates at once —
        // no Failed backoff to wait out.
        send(&tx, manual_ended()).await;
        send(&tx, motion()).await;
        assert_eq!(sr.call_count().await, 2);
        assert!(
            media
                .calls()
                .await
                .iter()
                .any(|c| matches!(c, MediaCall::AttachLive(_)))
        );

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn motion_pulse_in_failed_state_does_not_leave_a_stale_cap() {
        // First attach fails (backoff 1 s); a pulse during Failed must not
        // prime `live_since`, or the next session would trip the 2 s cap
        // right after attaching.
        let cfg = camera_cfg(60, 2);
        let sr = StubSignaler::with_responses(vec![
            Err(DomainError::AdapterTransport("boom".to_string())),
            Ok(ok_answer()),
        ]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await; // → Failed
        send(&tx, motion()).await; // pulse while Failed
        tokio::time::advance(Duration::from_secs(3)).await; // backoff elapsed → Idle
        tokio::time::sleep(Duration::from_millis(10)).await;
        media.calls().await;

        send(&tx, motion()).await; // attaches
        tokio::time::advance(Duration::from_millis(500)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        let calls = media.calls().await;
        assert!(calls.iter().any(|c| matches!(c, MediaCall::AttachLive(_))));
        assert!(
            !calls.contains(&MediaCall::DetachLive),
            "stale live_since would have tripped the cap immediately"
        );

        token.cancel();
        handle.await.unwrap();
    }

    /// The snapshot used to be published only at the top of the loop, so
    /// a camera inside a negotiation (seconds) still reported `idle`.
    #[tokio::test(start_paused = true)]
    async fn snapshot_shows_activating_while_the_negotiation_is_in_flight() {
        let cfg = camera_cfg(60, 300);
        let (sr, release) = HeldSignaler::new();
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr, media.clone());
        let snapshots = orch.snapshots();
        let handle = tokio::spawn(orch.run());

        assert_eq!(
            snapshots.borrow().stream_name,
            cfg.stream_name,
            "the configured stream name, not one derived from the id"
        );
        send(&tx, motion()).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            snapshots.borrow().state,
            "activating",
            "committed state is visible during the side effect"
        );
        assert_eq!(snapshots.borrow().live_source, None);

        let _ = release.send(());
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(snapshots.borrow().state, "live");
        assert_eq!(snapshots.borrow().live_source.as_deref(), Some("motion"));

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn snapshot_reports_user_view() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        let (tx, rx) = mpsc::channel(32);
        let (admin_tx, admin_rx) = mpsc::channel(4);
        let token = CancellationToken::new();
        let orch = CameraOrchestrator::new(
            &cfg,
            sr,
            Arc::new(StubThumbnails),
            media,
            StubUserViews::always(),
            Arc::new(NoopRecorder),
            rx,
            admin_rx,
            token.clone(),
        )
        .unwrap();
        let snapshots = orch.snapshots();
        let handle = tokio::spawn(orch.run());
        drop(admin_tx);

        // The snapshot is published, not requested: let the task run
        // between reads.
        let snap = |snapshots: &watch::Receiver<CameraSnapshot>| snapshots.borrow().clone();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!snap(&snapshots).user_view);
        send(&tx, manual()).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        let viewed = snap(&snapshots);
        assert!(viewed.user_view);
        assert_eq!(viewed.state, "live", "the view is relayed");
        assert_eq!(viewed.live_source.as_deref(), Some("user-view"));
        send(&tx, manual_ended()).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        let after = snap(&snapshots);
        assert!(!after.user_view);
        assert_eq!(after.state, "idle");
        assert_eq!(after.live_source, None);

        token.cancel();
        handle.await.unwrap();
    }

    #[test]
    fn signal_label_covers_camera_busy() {
        assert_eq!(signal_label(&StateTransition::CameraBusy), "camera-busy");
        assert_eq!(
            signal_label(&StateTransition::UserViewStarted),
            "user-view-started"
        );
        assert_eq!(
            signal_label(&StateTransition::UserViewEnded),
            "user-view-ended"
        );
        assert_eq!(
            signal_label(&StateTransition::UserViewUnavailable),
            "user-view-unavailable"
        );
    }

    // ---------- Failure path ----------

    #[tokio::test(start_paused = true)]
    async fn negotiate_failure_enters_failed_state() {
        let cfg = camera_cfg(2, 60);
        let sr = StubSignaler::with_responses(vec![Err(DomainError::AdapterTransport(
            "auth lost".to_string(),
        ))]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());

        let handle = tokio::spawn(orch.run());

        tx.send(CameraEvent::Motion {
            device_id: CameraId::new("CAM"),
        })
        .await
        .unwrap();

        tokio::time::sleep(Duration::from_millis(20)).await;
        token.cancel();
        handle.await.unwrap();

        // negotiate was called once (inside attach_live); no AttachLive
        // was recorded since negotiation failed.
        assert_eq!(sr.call_count().await, 1);
        // The Failed exit must still release the upstream session
        // (battery safety) even though negotiate errored.
        assert!(
            sr.stop_count().await >= 1,
            "teardown must run on the Failed exit"
        );
        let calls = media.calls().await;
        assert!(!calls.iter().any(|c| matches!(c, MediaCall::AttachLive(_))));
    }

    // ---------- Sustained motion + max-live cap ----------

    #[tokio::test(start_paused = true)]
    async fn max_live_cap_forces_return_to_idle_under_sustained_motion() {
        // debounce=10s (long), max=2s (short). The cap should win.
        let cfg = camera_cfg(10, 2);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());

        let handle = tokio::spawn(orch.run());

        // Initial motion → activation.
        tx.send(CameraEvent::Motion {
            device_id: CameraId::new("CAM"),
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;

        // Advance past the max-live cap.
        tokio::time::advance(Duration::from_secs(3)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;

        token.cancel();
        handle.await.unwrap();

        let calls = media.calls().await;
        assert!(calls.contains(&MediaCall::DetachLive));
    }

    /// The cap is battery protection, but the next pulse (~10 s later)
    /// woke the camera again at once (third sweep, S3-Z2): motion waits
    /// `debounce_secs` after a session cut by the cap.
    #[tokio::test(start_paused = true)]
    async fn motion_waits_the_debounce_after_the_max_live_cap() {
        let cfg = camera_cfg(10, 2);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer()), Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await;
        tokio::time::advance(Duration::from_secs(3)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            media.calls().await.contains(&MediaCall::DetachLive),
            "capped"
        );

        send(&tx, motion()).await;
        assert_eq!(sr.call_count().await, 1, "held after the cap");
        tokio::time::advance(Duration::from_secs(11)).await;
        send(&tx, motion()).await;
        assert_eq!(
            sr.call_count().await,
            2,
            "motion wakes it again after the hold"
        );

        token.cancel();
        handle.await.unwrap();
    }

    /// A source that dies right after the attach made every pulse a new
    /// negotiation (third sweep, S3-Z2).
    #[tokio::test(start_paused = true)]
    async fn motion_waits_the_debounce_after_an_early_live_loss() {
        let cfg = camera_cfg(30, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer()), Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        drive_to_live(&tx).await;
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(media.fail_live(0, LiveLossReason::RtpStalled).await);
        tokio::time::sleep(Duration::from_millis(10)).await;

        send(&tx, motion()).await;
        assert_eq!(sr.call_count().await, 1, "held after an early loss");
        tokio::time::advance(Duration::from_secs(31)).await;
        send(&tx, motion()).await;
        assert_eq!(sr.call_count().await, 2);

        token.cancel();
        handle.await.unwrap();
    }

    /// Any `available` report ended the backoff, whatever failed, so a
    /// camera reporting itself online after each failed wake was retried
    /// at every pulse (third sweep, S3-Z3). Only an offline camera coming
    /// back ends it early.
    #[tokio::test(start_paused = true)]
    async fn online_after_a_failed_attach_keeps_the_backoff() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![Err(DomainError::AdapterTransport(
            "gateway down".into(),
        ))]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await;
        assert_eq!(sr.call_count().await, 1, "the attach failed");
        send(&tx, online()).await;
        send(&tx, motion()).await;
        assert_eq!(sr.call_count().await, 1, "still in the backoff");

        token.cancel();
        handle.await.unwrap();
    }

    // ---------- Shutdown ----------

    #[tokio::test(start_paused = true)]
    async fn shutdown_during_idle_exits_cleanly() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        let (orch, _tx, token) = build(&cfg, sr, media.clone());

        let handle = tokio::spawn(orch.run());
        tokio::time::sleep(Duration::from_millis(10)).await;
        token.cancel();
        handle.await.unwrap();

        let calls = media.calls().await;
        // Register on entry, no live work, no detach (we were idle).
        assert_eq!(calls, vec![MediaCall::Register]);
    }

    /// The router dropping the mailbox (the system stopping, or dying)
    /// must leave nothing streaming: same exit as a cancellation.
    #[tokio::test(start_paused = true)]
    async fn event_channel_closing_while_live_releases_the_session() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, _token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(sr.call_count().await, 1, "precondition: live");

        drop(tx);
        tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("the task exits when its mailbox closes")
            .unwrap();

        let calls = media.calls().await;
        assert!(calls.contains(&MediaCall::DetachLive), "{calls:?}");
        assert_eq!(sr.stop_count().await, 1, "upstream session released");
    }

    /// A notice update that keeps failing once the hold has run out used
    /// to re-fire the expiry arm at CPU speed: the arm now waits
    /// `USER_VIEW_NOTICE_RETRY` between attempts and stops once one
    /// succeeds.
    #[tokio::test(start_paused = true)]
    async fn notice_update_failure_is_retried_after_a_pause_not_spun() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        // No relay: the view is only a time-bound hold, so the notice is
        // cleared by time alone once the hold runs out.
        let views = StubUserViews::with_responses(vec![Err(DomainError::AdapterTransport(
            "no watch-along".to_string(),
        ))]);
        let (orch, tx, token) = build_with_views(&cfg, sr, media.clone(), views);
        let handle = tokio::spawn(orch.run());

        send(&tx, manual()).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            media.notices().await,
            vec![true],
            "notice shown for the view"
        );

        media.fail_notices(true);
        tokio::time::sleep(USER_VIEW_HOLD + Duration::from_secs(1)).await;
        assert_eq!(
            media.notices().await,
            vec![true, false],
            "one failed attempt at the hold's end, not a spin"
        );
        tokio::time::sleep(USER_VIEW_NOTICE_RETRY.saturating_sub(Duration::from_secs(2))).await;
        assert_eq!(
            media.notices().await.len(),
            2,
            "no attempt before the retry time"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(
            media.notices().await.len(),
            3,
            "retried once after the pause"
        );

        media.fail_notices(false);
        tokio::time::sleep(USER_VIEW_NOTICE_RETRY).await;
        assert_eq!(media.notices().await.len(), 4, "the retry succeeded");
        tokio::time::sleep(Duration::from_secs(600)).await;
        assert_eq!(media.notices().await.len(), 4, "nothing more to do");

        token.cancel();
        handle.await.unwrap();
    }

    // ---------- Backoff timing ----------

    #[test]
    fn backoff_duration_progresses() {
        assert_eq!(backoff_duration(0), Duration::from_secs(1));
        assert_eq!(backoff_duration(1), Duration::from_secs(5));
        assert_eq!(backoff_duration(2), Duration::from_secs(30));
        assert_eq!(backoff_duration(3), Duration::from_mins(1));
        assert_eq!(backoff_duration(99), Duration::from_mins(1));
    }

    // ---------- Online events ignored ----------

    /// The quota used to be checked only when motion arrived, so a session
    /// started with seconds left ran its full window. Billing is monotonic
    /// now, so the paused test clock spends the quota for real.
    #[tokio::test(start_paused = true)]
    async fn live_session_is_cut_when_the_daily_budget_runs_out() {
        // 60 s quota: the activation charges 15, the session gets the 45 left.
        let cfg = camera_cfg_budget(300, 300, 60);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await;
        tokio::time::advance(Duration::from_secs(40)).await;
        settle().await;
        assert!(
            !media.calls().await.contains(&MediaCall::DetachLive),
            "5 s of quota left: still live"
        );
        tokio::time::advance(Duration::from_secs(6)).await;
        settle().await;
        assert!(
            media.calls().await.contains(&MediaCall::DetachLive),
            "cut when the quota ran out, not at the 300 s cooldown"
        );
        assert_eq!(sr.stop_count().await, 1, "teardown paired with detach");
        // BatteryProtect: a new pulse starts nothing.
        send(&tx, motion()).await;
        assert_eq!(sr.call_count().await, 1);

        token.cancel();
        handle.await.unwrap();
    }

    /// Each activation costs 15 s of quota even when the session itself is
    /// short, and one is refused unless the surcharge plus a useful session
    /// (30 s) is left: the camera used to be woken only to be cut at once.
    #[tokio::test(start_paused = true)]
    async fn activation_needs_the_surcharge_plus_a_useful_session_left() {
        // 50 s quota, 1 s cooldown: each session costs 15 + 1. After two,
        // 18 s are left, below the 30 an activation needs.
        let cfg = camera_cfg_budget(1, 300, 50);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer()), Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        for expected_calls in [1, 2] {
            send(&tx, motion()).await;
            assert_eq!(sr.call_count().await, expected_calls);
            tokio::time::advance(Duration::from_secs(2)).await;
            settle().await;
            assert!(
                media.calls().await.contains(&MediaCall::DetachLive),
                "cooldown ended it"
            );
        }

        send(&tx, motion()).await;
        assert_eq!(
            sr.call_count().await,
            2,
            "18 s left: the camera is not woken"
        );

        token.cancel();
        handle.await.unwrap();
    }

    /// The reset deadline was recomputed from the wall clock at every loop:
    /// once the wall clock had passed the boundary ahead of the monotonic
    /// sleep, any event moved it a day further.
    #[tokio::test(start_paused = true)]
    async fn battery_protect_keeps_the_reset_deadline_it_entered_with() {
        let cfg = camera_cfg_budget(60, 300, 10);
        let (mut orch, _tx, _token) = build(
            &cfg,
            StubSignaler::with_responses(vec![]),
            RecordingMedia::new(),
        );
        orch.process_signals(VecDeque::from([StateTransition::BudgetExhausted]))
            .await
            .unwrap();
        let deadline = orch.next_deadline();
        assert!(deadline.is_some());

        tokio::time::advance(Duration::from_mins(5)).await;

        assert_eq!(orch.next_deadline(), deadline, "not recomputed");
    }

    /// The reset deadline has not fired yet but the quota is back (a wall
    /// clock ahead of the monotonic sleep): a pulse leaves `BatteryProtect`.
    #[tokio::test(start_paused = true)]
    async fn pulse_in_battery_protect_with_the_quota_back_resets() {
        let cfg = camera_cfg_budget(60, 300, 3600);
        let (mut orch, _tx, _token) = build(
            &cfg,
            StubSignaler::with_responses(vec![]),
            RecordingMedia::new(),
        );
        orch.state = CameraState::BatteryProtect {
            reset_in: Duration::ZERO,
        };

        assert_eq!(
            orch.motion_signal("motion"),
            Some(StateTransition::BudgetReset)
        );
        assert_eq!(
            orch.debouncer.next_deadline(now()),
            None,
            "the reset pulse does not prime the debouncer"
        );
    }

    /// Only a session that ended armed the manual-wake interval, so a wake
    /// that kept failing could be repeated after each 1 s backoff.
    #[tokio::test(start_paused = true)]
    async fn failed_activation_starts_the_manual_wake_interval() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![Err(DomainError::AdapterTransport(
            "gateway".to_string(),
        ))]);
        let media = RecordingMedia::new();
        let (orch, _tx, admin_tx, token) = build_with_admin(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        let wake = |admin_tx: &mpsc::Sender<crate::admin::AdminCommand>| {
            let (reply, rx) = tokio::sync::oneshot::channel();
            let tx = admin_tx.clone();
            async move {
                tx.send(crate::admin::AdminCommand::ManualWake { reply })
                    .await
                    .unwrap();
                rx.await.unwrap()
            }
        };
        assert_eq!(wake(&admin_tx).await, WakeOutcome::Accepted);
        settle().await; // the attach fails
        tokio::time::advance(backoff_duration(0) + Duration::from_millis(100)).await;
        settle().await; // the backoff ends

        assert!(
            matches!(wake(&admin_tx).await, WakeOutcome::TooSoon { .. }),
            "the failed attempt counts like a session"
        );
        assert_eq!(sr.call_count().await, 1);

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn manual_wake_is_refused_right_after_a_session() {
        let cfg = camera_cfg(1, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer()), Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, admin_tx, token) = build_with_admin(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await;
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
        assert!(media.calls().await.contains(&MediaCall::DetachLive));

        let wake = |admin_tx: &mpsc::Sender<crate::admin::AdminCommand>| {
            let (reply, rx) = tokio::sync::oneshot::channel();
            let tx = admin_tx.clone();
            async move {
                tx.send(crate::admin::AdminCommand::ManualWake { reply })
                    .await
                    .unwrap();
                rx.await.unwrap()
            }
        };
        let outcome = wake(&admin_tx).await;
        assert!(
            matches!(outcome, WakeOutcome::TooSoon { retry_in } if retry_in <= ADMIN_WAKE_MIN_INTERVAL),
            "{outcome:?}"
        );
        assert_eq!(sr.call_count().await, 1, "refused wake negotiates nothing");

        tokio::time::advance(ADMIN_WAKE_MIN_INTERVAL + Duration::from_secs(1)).await;
        assert_eq!(wake(&admin_tx).await, WakeOutcome::Accepted);
        tokio::task::yield_now().await;
        assert_eq!(sr.call_count().await, 2, "accepted wake activates");

        token.cancel();
        handle.await.unwrap();
    }

    /// Wake a camera over the admin mailbox.
    async fn admin_wake(admin_tx: &mpsc::Sender<crate::admin::AdminCommand>) -> WakeOutcome {
        let (reply, rx) = tokio::sync::oneshot::channel();
        admin_tx
            .send(crate::admin::AdminCommand::ManualWake { reply })
            .await
            .unwrap();
        rx.await.unwrap()
    }

    async fn advance_secs(secs: u64) {
        tokio::time::advance(Duration::from_secs(secs)).await;
        settle().await;
    }

    async fn detached(media: &RecordingMedia) -> bool {
        media.calls().await.contains(&MediaCall::DetachLive)
    }

    fn manual_cfg(manual: u64, max: u64) -> CameraConfig {
        let mut cfg = camera_cfg(60, max);
        cfg.cooldown.manual_live_secs = manual;
        cfg
    }

    /// A manual wake is held for `manual_live_secs`, far past the 60 s
    /// motion debounce, and then ends on its own.
    #[tokio::test(start_paused = true)]
    async fn manual_wake_session_lasts_the_manual_length() {
        let cfg = manual_cfg(300, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, _tx, admin_tx, token) = build_with_admin(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        assert_eq!(admin_wake(&admin_tx).await, WakeOutcome::Accepted);
        settle().await;
        advance_secs(299).await;
        assert!(!detached(&media).await, "still live at 299 s");
        advance_secs(2).await;
        assert!(detached(&media).await, "ends after 300 s");
        assert_eq!(sr.call_count().await, 1);

        token.cancel();
        handle.await.unwrap();
    }

    /// Keep-alive wakes during the session do not lengthen it.
    #[tokio::test(start_paused = true)]
    async fn repeated_wakes_do_not_extend_a_manual_session() {
        let cfg = manual_cfg(120, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, _tx, admin_tx, token) = build_with_admin(&cfg, sr, media.clone());
        let handle = tokio::spawn(orch.run());

        admin_wake(&admin_tx).await;
        settle().await;
        for _ in 0..4 {
            advance_secs(25).await;
            assert_eq!(admin_wake(&admin_tx).await, WakeOutcome::Accepted);
            settle().await;
        }
        assert!(!detached(&media).await, "live at 100 s");
        advance_secs(21).await;
        assert!(detached(&media).await, "ends at 120 s despite the wakes");

        token.cancel();
        handle.await.unwrap();
    }

    /// M1: the end of a held live view must not arm the hold-off that
    /// follows a capped motion session.
    #[tokio::test(start_paused = true)]
    async fn motion_right_after_a_held_view_is_recorded() {
        for (manual, max) in [(120, 300), (300, 300)] {
            let cfg = manual_cfg(manual, max);
            let sr = StubSignaler::with_responses(vec![Ok(ok_answer()), Ok(ok_answer())]);
            let media = RecordingMedia::new();
            let (orch, tx, admin_tx, token) = build_with_admin(&cfg, sr.clone(), media.clone());
            let handle = tokio::spawn(orch.run());

            admin_wake(&admin_tx).await;
            settle().await;
            advance_secs(manual + 1).await;
            assert!(detached(&media).await);
            advance_secs(10).await;
            send(&tx, motion()).await;
            assert_eq!(
                sr.call_count().await,
                2,
                "manual={manual}: motion starts a session"
            );

            token.cancel();
            handle.await.unwrap();
        }
    }

    /// Motion just before the hold ends keeps the normal cooldown.
    #[tokio::test(start_paused = true)]
    async fn motion_near_the_end_of_a_hold_is_not_cut() {
        let cfg = manual_cfg(120, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, admin_tx, token) = build_with_admin(&cfg, sr, media.clone());
        let handle = tokio::spawn(orch.run());

        admin_wake(&admin_tx).await;
        settle().await;
        advance_secs(115).await;
        send(&tx, motion()).await;
        advance_secs(50).await;
        assert!(!detached(&media).await, "live 50 s after the pulse");
        advance_secs(11).await;
        assert!(detached(&media).await, "ends at the cooldown");

        token.cancel();
        handle.await.unwrap();
    }

    async fn admin_idle(admin_tx: &tokio::sync::mpsc::Sender<crate::admin::AdminCommand>) {
        let (reply, rx) = tokio::sync::oneshot::channel();
        admin_tx
            .send(crate::admin::AdminCommand::ForceIdle { reply })
            .await
            .unwrap();
        rx.await.unwrap();
        settle().await;
    }

    /// "Parar" drops the manual hold but not the recording of motion.
    #[tokio::test(start_paused = true)]
    async fn admin_idle_leaves_active_motion_to_its_cooldown() {
        let cfg = manual_cfg(300, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, admin_tx, token) = build_with_admin(&cfg, sr, media.clone());
        let handle = tokio::spawn(orch.run());

        admin_wake(&admin_tx).await;
        settle().await;
        advance_secs(10).await;
        send(&tx, motion()).await;
        admin_idle(&admin_tx).await;
        assert!(!detached(&media).await, "motion is being recorded");
        advance_secs(61).await;
        assert!(detached(&media).await, "ends at the cooldown, not at 300 s");

        token.cancel();
        handle.await.unwrap();
    }

    /// Once motion is over, idle ends the session that keep-alives hold.
    #[tokio::test(start_paused = true)]
    async fn admin_idle_ends_a_session_whose_motion_is_over() {
        let cfg = manual_cfg(300, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, admin_tx, token) = build_with_admin(&cfg, sr, media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await;
        advance_secs(40).await;
        admin_wake(&admin_tx).await;
        settle().await;
        advance_secs(30).await;
        assert!(!detached(&media).await);
        admin_idle(&admin_tx).await;
        assert!(detached(&media).await);

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn manual_length_never_exceeds_max_continuous_live() {
        let cfg = manual_cfg(600, 90);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, _tx, admin_tx, token) = build_with_admin(&cfg, sr, media.clone());
        let handle = tokio::spawn(orch.run());

        admin_wake(&admin_tx).await;
        settle().await;
        advance_secs(89).await;
        assert!(!detached(&media).await);
        advance_secs(2).await;
        assert!(detached(&media).await);

        token.cancel();
        handle.await.unwrap();
    }

    /// `idle` ends a manual session at once, and the hold does not leak
    /// into the next motion session.
    #[tokio::test(start_paused = true)]
    async fn force_idle_ends_a_manual_session_early() {
        let cfg = manual_cfg(300, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer()), Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, admin_tx, token) = build_with_admin(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        admin_wake(&admin_tx).await;
        settle().await;
        advance_secs(10).await;
        let (reply, rx) = tokio::sync::oneshot::channel();
        admin_tx
            .send(crate::admin::AdminCommand::ForceIdle { reply })
            .await
            .unwrap();
        rx.await.unwrap();
        settle().await;
        assert!(detached(&media).await);

        send(&tx, motion()).await;
        settle().await;
        assert_eq!(sr.call_count().await, 2);
        advance_secs(61).await;
        assert!(
            detached(&media).await,
            "the motion session ends at its debounce"
        );

        token.cancel();
        handle.await.unwrap();
    }

    /// A wake while a motion session runs only refreshes its debounce.
    #[tokio::test(start_paused = true)]
    async fn wake_during_a_motion_session_does_not_hold_it() {
        let cfg = manual_cfg(300, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, admin_tx, token) = build_with_admin(&cfg, sr, media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await;
        settle().await;
        advance_secs(30).await;
        admin_wake(&admin_tx).await;
        settle().await;
        advance_secs(59).await;
        assert!(!detached(&media).await);
        advance_secs(2).await;
        assert!(detached(&media).await);

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn offline_while_idle_recovers_after_the_backoff() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, offline()).await;
        send(&tx, motion()).await;
        assert_eq!(
            sr.call_count().await,
            0,
            "motion is suppressed while Failed"
        );

        // The first backoff is 1 s; after it the camera is Idle again.
        tokio::time::advance(backoff_duration(0) + Duration::from_millis(100)).await;
        tokio::task::yield_now().await;
        send(&tx, motion()).await;
        assert_eq!(
            sr.call_count().await,
            1,
            "a motion after the backoff activates"
        );

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn offline_then_online_returns_to_idle_at_once() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, offline()).await;
        send(&tx, online()).await;
        send(&tx, motion()).await;
        assert_eq!(sr.call_count().await, 1, "online ends the backoff early");

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn online_event_does_not_drive_state() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());

        let handle = tokio::spawn(orch.run());

        tx.send(CameraEvent::Online {
            device_id: CameraId::new("CAM"),
        })
        .await
        .unwrap();

        tokio::time::sleep(Duration::from_millis(20)).await;
        token.cancel();
        handle.await.unwrap();

        // negotiate was never called.
        assert_eq!(sr.call_count().await, 0);
    }

    // ---------- Battery: shutdown, backoff, budget, stale commands ----------

    /// Let a deadline that `advance` made due fire before the next event:
    /// the loop's `select!` is biased towards events.
    async fn settle() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    /// Each fresh `Failed` used to start at retries 0, so a gateway that
    /// failed every motion pulse was renegotiated after 1 s each time.
    #[tokio::test(start_paused = true)]
    async fn repeated_activation_failures_grow_the_backoff() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![
            Err(DomainError::AdapterTransport("gateway".to_string())),
            Err(DomainError::AdapterTransport("gateway".to_string())),
        ]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await;
        tokio::time::advance(backoff_duration(0) + Duration::from_millis(100)).await;
        settle().await;
        send(&tx, motion()).await;
        assert_eq!(sr.call_count().await, 2, "the first backoff is 1 s");

        // The second failure in a row backs off 5 s, not 1 s again.
        tokio::time::advance(Duration::from_secs(2)).await;
        settle().await;
        send(&tx, motion()).await;
        assert_eq!(sr.call_count().await, 2, "still backing off after 2 s");
        tokio::time::advance(backoff_duration(1)).await;
        settle().await;
        send(&tx, motion()).await;
        assert_eq!(sr.call_count().await, 3, "retried once the 5 s ran out");

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_that_comes_up_resets_the_failure_streak() {
        let cfg = camera_cfg(1, 300);
        let sr = StubSignaler::with_responses(vec![
            Err(DomainError::AdapterTransport("gateway".to_string())),
            Ok(ok_answer()),
            Err(DomainError::AdapterTransport("gateway".to_string())),
        ]);
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await; // fails
        tokio::time::advance(backoff_duration(0) + Duration::from_millis(100)).await;
        settle().await;
        send(&tx, motion()).await; // comes up
        tokio::time::advance(Duration::from_secs(2)).await; // cooldown
        settle().await;
        send(&tx, motion()).await; // fails: a first failure again
        assert_eq!(sr.call_count().await, 3);
        tokio::time::advance(backoff_duration(0) + Duration::from_millis(100)).await;
        settle().await;
        send(&tx, motion()).await;
        assert_eq!(sr.call_count().await, 4, "the streak restarted at 1 s");

        token.cancel();
        handle.await.unwrap();
    }

    /// A pulse refused by the budget in `Idle` used to prime the
    /// debouncer first: its stale `live_since` cut the next session (after
    /// the reset) at the hard cap right after the attach.
    #[tokio::test(start_paused = true)]
    async fn pulse_refused_by_the_budget_does_not_prime_the_debouncer() {
        let cfg = camera_cfg_budget(60, 300, 10);
        let (mut orch, _tx, _token) = build(
            &cfg,
            StubSignaler::with_responses(vec![]),
            RecordingMedia::new(),
        );
        orch.budget.charge(
            now_local(),
            chrono::Duration::seconds(ACTIVATION_SURCHARGE_SECS),
        );

        let signal = orch.motion_signal("motion");

        assert_eq!(signal, Some(StateTransition::BudgetExhausted));
        assert_eq!(orch.debouncer.next_deadline(now()), None);
    }

    #[tokio::test(start_paused = true)]
    async fn leaving_battery_protect_clears_the_debouncer() {
        let cfg = camera_cfg(60, 300);
        let (mut orch, _tx, _token) = build(
            &cfg,
            StubSignaler::with_responses(vec![]),
            RecordingMedia::new(),
        );
        orch.state = CameraState::BatteryProtect {
            reset_in: Duration::ZERO,
        };
        orch.debouncer.on_motion(now());

        orch.process_signals(VecDeque::from([StateTransition::BudgetReset]))
            .await
            .unwrap();

        assert_eq!(orch.state, CameraState::Idle);
        assert_eq!(orch.debouncer.next_deadline(now()), None);
    }

    /// A relay is not charged, but a pulse during it still went through
    /// the budget: with the quota spent it cut the viewers' picture and
    /// held the camera in `BatteryProtect` until the reset.
    #[tokio::test(start_paused = true)]
    async fn motion_during_a_relay_is_not_cut_by_an_exhausted_budget() {
        let cfg = camera_cfg_budget(60, 300, 10);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        let (mut orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        orch.budget.charge(
            now_local(),
            chrono::Duration::seconds(ACTIVATION_SURCHARGE_SECS),
        );
        let snapshots = orch.snapshots();
        let handle = tokio::spawn(orch.run());

        send(&tx, manual()).await;
        assert!(media.calls().await.contains(&MediaCall::AttachUserView));
        send(&tx, motion()).await;

        assert!(
            !media.calls().await.contains(&MediaCall::DetachLive),
            "the relay must survive the pulse"
        );
        assert_eq!(snapshots.borrow().state, "live");
        assert_eq!(sr.stop_count().await, 0);

        token.cancel();
        handle.await.unwrap();
    }

    /// An attach can outlast the drain; shutdown used to wait for it and
    /// the process exited without tearing down the answered session.
    #[tokio::test(start_paused = true)]
    async fn shutdown_during_an_activation_detaches_and_tears_down() {
        let cfg = camera_cfg(60, 300);
        let (sr, _release) = HeldSignaler::new();
        let media = RecordingMedia::new();
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await; // negotiation held open
        token.cancel();
        tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("shutdown must not wait for the negotiation")
            .unwrap();

        assert!(media.calls().await.contains(&MediaCall::DetachLive));
        assert!(
            sr.stops.load(std::sync::atomic::Ordering::Relaxed) >= 1,
            "teardown releases whatever the gateway answered"
        );
    }

    /// A watch-along lookup that never answers, to hold a relay setup open.
    struct HeldUserViews;

    #[async_trait]
    impl UserViewSource for HeldUserViews {
        async fn watch_along_url(
            &self,
            _camera: &CameraId,
        ) -> Result<streamer_domain::stream::WatchAlongUrl, DomainError> {
            std::future::pending().await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_while_a_relay_is_set_up_releases_the_camera() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        let (orch, tx, token) =
            build_with_views(&cfg, sr.clone(), media.clone(), Arc::new(HeldUserViews));
        let handle = tokio::spawn(orch.run());

        send(&tx, manual()).await; // relay setup held open
        token.cancel();
        tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("shutdown must not wait for the relay setup")
            .unwrap();

        assert!(media.calls().await.contains(&MediaCall::DetachLive));
        assert!(sr.stop_count().await >= 1, "the camera is released");
    }

    /// The HTTP caller answers 503 after 2 s, but the command stayed
    /// queued and ran later: a retried wake started a second session.
    #[tokio::test(start_paused = true)]
    async fn admin_commands_whose_caller_gave_up_are_dropped() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![Ok(ok_answer())]);
        let media = RecordingMedia::new();
        let (orch, tx, admin_tx, token) = build_with_admin(&cfg, sr.clone(), media.clone());
        let handle = tokio::spawn(orch.run());

        let (reply, rx) = tokio::sync::oneshot::channel();
        drop(rx);
        admin_tx
            .send(crate::admin::AdminCommand::ManualWake { reply })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(sr.call_count().await, 0, "a stale wake starts nothing");

        send(&tx, motion()).await;
        media.calls().await;
        let (reply, rx) = tokio::sync::oneshot::channel();
        drop(rx);
        admin_tx
            .send(crate::admin::AdminCommand::ForceIdle { reply })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            !media.calls().await.contains(&MediaCall::DetachLive),
            "a stale force-idle ends nothing"
        );

        token.cancel();
        handle.await.unwrap();
    }

    // ---------- An attach that never completes ----------

    /// The camera task keeps draining its mailbox while the attach hangs,
    /// the activation is cut at its deadline, and the camera recovers.
    #[tokio::test(start_paused = true)]
    async fn hanging_activation_times_out_recovers_and_keeps_draining() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        media.hang_attach(true);
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let snapshots = orch.snapshots();
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await;
        assert_eq!(snapshots.borrow().state, "activating");
        for _ in 0..96 {
            tx.try_send(motion())
                .expect("mailbox drained during the attach");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        tokio::time::sleep(ACTIVATION_TIMEOUT + Duration::from_millis(500)).await;
        assert_eq!(snapshots.borrow().state, "failed");
        assert!(media.calls().await.contains(&MediaCall::DetachLive));
        assert!(sr.stop_count().await >= 1);

        media.hang_attach(false);
        tokio::time::sleep(Duration::from_secs(61)).await;
        assert_eq!(snapshots.borrow().state, "idle");
        send(&tx, motion()).await;
        assert_eq!(snapshots.borrow().state, "live");

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn admin_idle_interrupts_a_hanging_activation() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        media.hang_attach(true);
        let (orch, tx, admin_tx, token) = build_with_admin(&cfg, sr.clone(), media.clone());
        let snapshots = orch.snapshots();
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await;
        assert_eq!(snapshots.borrow().state, "activating");
        let (reply, answered) = tokio::sync::oneshot::channel();
        admin_tx
            .send(crate::admin::AdminCommand::ForceIdle { reply })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), answered)
            .await
            .expect("the admin arm is served during the attach")
            .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;

        assert_eq!(snapshots.borrow().state, "idle");
        assert!(media.calls().await.contains(&MediaCall::DetachLive));
        assert!(sr.stop_count().await >= 1);

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn offline_during_activation_fails_it_and_detaches() {
        let cfg = camera_cfg(60, 300);
        let sr = StubSignaler::with_responses(vec![]);
        let media = RecordingMedia::new();
        media.hang_attach(true);
        let (orch, tx, token) = build(&cfg, sr.clone(), media.clone());
        let snapshots = orch.snapshots();
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await;
        assert_eq!(snapshots.borrow().state, "activating");
        send(&tx, offline()).await;

        assert_eq!(snapshots.borrow().state, "failed");
        assert!(media.calls().await.contains(&MediaCall::DetachLive));

        token.cancel();
        handle.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn pulses_during_activation_are_absorbed() {
        let cfg = camera_cfg(60, 300);
        let (sr, release) = HeldSignaler::new();
        let media = RecordingMedia::new();
        let (mut orch, tx, token) = build(&cfg, sr, media.clone());
        let pulses = Arc::new(PulseSpy::default());
        orch.metrics = pulses.clone();
        let snapshots = orch.snapshots();
        let handle = tokio::spawn(orch.run());

        send(&tx, motion()).await;
        send(&tx, motion()).await;
        send(&tx, motion()).await;
        assert_eq!(snapshots.borrow().state, "activating");
        let _ = release.send(());
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(snapshots.borrow().state, "live");

        {
            let seen = pulses.0.lock().unwrap();
            assert!(matches!(seen[0].1, MotionOutcome::Triggered));
            assert!(
                seen[1..]
                    .iter()
                    .all(|(_, outcome)| matches!(outcome, MotionOutcome::Absorbed)),
                "pulses during the activation are absorbed"
            );
        }

        token.cancel();
        handle.await.unwrap();
    }

    #[test]
    fn signal_label_covers_activation_aborted() {
        assert_eq!(
            signal_label(&StateTransition::ActivationAborted),
            "activation-aborted"
        );
    }

    // ---------- now_local just returns naive local time ----------

    #[test]
    fn now_local_returns_naive_local_time() {
        let _ = now_local();
    }
}
