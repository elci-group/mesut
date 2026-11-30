use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Rolling execution-duration statistics for one named, recurring workload.
///
/// Prediction is expected O(1): the mean comes from a rolling sum maintained
/// incrementally at record time (`rolling_sum / count`), never by summing
/// the window, and the maximum is maintained through a monotonic deque so
/// window eviction cannot force a rescan. Scheduling decisions may call this
/// per candidate; the cost must not scale with history length.
#[derive(Debug)]
pub struct ServiceProfile {
    window: usize,
    samples_ns: VecDeque<u64>,
    /// Monotonic non-increasing mirror of `samples_ns`; front is the window
    /// maximum. Same length discipline as `samples_ns`.
    max_frontier: VecDeque<u64>,
    rolling_sum_ns: u128,
    /// Logical observation counter; doubles as the LRU stamp.
    last_observed_tick: u64,
    last_observed: Instant,
}

impl ServiceProfile {
    fn new(window: usize) -> Self {
        Self {
            window: window.max(1),
            samples_ns: VecDeque::with_capacity(window.max(1).min(64)),
            max_frontier: VecDeque::new(),
            rolling_sum_ns: 0,
            last_observed_tick: 0,
            last_observed: Instant::now(),
        }
    }

    fn record(&mut self, duration: Duration, tick: u64, now: Instant) {
        let ns = duration.as_nanos().min(u128::from(u64::MAX)) as u64;
        if self.samples_ns.len() == self.window {
            if let Some(oldest) = self.samples_ns.pop_front() {
                self.rolling_sum_ns -= u128::from(oldest);
                if self.max_frontier.front() == Some(&oldest) {
                    self.max_frontier.pop_front();
                }
            }
        }
        while self
            .max_frontier
            .back()
            .is_some_and(|back| *back <= ns)
        {
            self.max_frontier.pop_back();
        }
        self.max_frontier.push_back(ns);
        self.samples_ns.push_back(ns);
        self.rolling_sum_ns += u128::from(ns);
        self.last_observed_tick = tick;
        self.last_observed = now;
    }

    /// O(1) mean of the current window, or `None` when nothing was observed
    /// since the last reset.
    fn mean(&self) -> Option<Duration> {
        let count = self.samples_ns.len();
        (count > 0).then(|| {
            Duration::from_nanos((self.rolling_sum_ns / count as u128) as u64)
        })
    }

    fn max(&self) -> Option<Duration> {
        self.max_frontier
            .front()
            .map(|ns| Duration::from_nanos(*ns))
    }
}

/// The public snapshot of one label's learned profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkloadProfile {
    pub samples: usize,
    pub mean_service_time: Duration,
    pub max_service_time: Duration,
    /// When the most recent sample for this label was recorded. Exposes
    /// profile staleness so operators can tell whether Adaptive is ordering
    /// by a current or an obsolete workload shape.
    pub last_updated: Instant,
}

/// One label's profile in a point-in-time [`WorkloadObserver::profiles`]
/// snapshot.
#[derive(Debug, Clone)]
pub struct LabeledProfile {
    pub label: String,
    pub profile: WorkloadProfile,
}

/// Observes completed work execution durations, keyed by
/// [`crate::SchedulingCandidate`] label (see [`mesut_core::Work::with_label`]),
/// over a bounded recent window.
///
/// Resource bounds (WS-hardening): at most `max_labels` labels are tracked.
/// Admitting a new label beyond the cap deterministically evicts the least
/// recently observed one (LRU by observation tick); evictions are counted.
/// A TTL may additionally expire profiles whose last observation is too
/// old, so a label whose service shape changed while it runs rarely is not
/// ordered by an indefinitely stale estimate.
pub struct WorkloadObserver {
    window: usize,
    max_labels: usize,
    ttl: Option<Duration>,
    history: Mutex<HashMap<String, ServiceProfile>>,
    observed_tick: AtomicU64,
    evictions: AtomicU64,
}

impl WorkloadObserver {
    pub fn new(window: usize) -> Self {
        Self::with_limits(window, 4096)
    }

    pub fn with_limits(window: usize, max_labels: usize) -> Self {
        Self {
            window: window.max(1),
            max_labels: max_labels.max(1),
            ttl: None,
            history: Mutex::new(HashMap::new()),
            observed_tick: AtomicU64::new(1),
            evictions: AtomicU64::new(0),
        }
    }

    /// Trust a label's profile only for `ttl` after its most recent sample;
    /// expired profiles are removed entirely so post-expiry samples start a
    /// fresh window.
    pub fn with_ttl(mut self, ttl: Option<Duration>) -> Self {
        self.ttl = ttl;
        self
    }

    /// Record one task's measured execution duration under `label`.
    ///
    /// Callers must pass the execution phase only (job start to job return);
    /// recording a queue-inclusive total would poison the service-time
    /// estimate under load, exactly when scheduling decisions matter.
    pub fn record(&self, label: &str, duration: Duration) {
        let tick = self.observed_tick.fetch_add(1, Ordering::AcqRel);
        let now = Instant::now();
        let mut history = self.history.lock();
        let expired = self.ttl.is_some_and(|ttl| {
            history
                .get(label)
                .is_some_and(|profile| now.duration_since(profile.last_observed) > ttl)
        });
        if expired {
            history.remove(label);
        }
        match history.get_mut(label) {
            Some(profile) => profile.record(duration, tick, now),
            None => {
                if history.len() >= self.max_labels {
                    // Deterministic LRU: evict the least recently observed
                    // label. The scan is O(cap) but only runs on the rare
                    // cap-exceeding insertion.
                    if let Some(victim) = history
                        .iter()
                        .min_by_key(|(_, profile)| profile.last_observed_tick)
                        .map(|(label, _)| label.clone())
                    {
                        history.remove(&victim);
                        self.evictions.fetch_add(1, Ordering::AcqRel);
                    }
                }
                let mut profile = ServiceProfile::new(self.window);
                profile.record(duration, tick, now);
                history.insert(label.to_string(), profile);
            }
        }
    }

    /// The current profile for `label`, or `None` if nothing has been
    /// recorded for it recently or the profile expired past the TTL. O(1):
    /// rolling sum and monotonic frontier, never a window iteration.
    pub fn profile(&self, label: &str) -> Option<WorkloadProfile> {
        let history = self.history.lock();
        let profile = history.get(label)?;
        if self.ttl.is_some_and(|ttl| profile.last_observed.elapsed() > ttl) {
            // Reads expire without mutating; record() removes the stale
            // entry so the next sample starts a fresh window.
            return None;
        }
        let mean = profile.mean()?;
        let max = profile.max()?;
        Some(WorkloadProfile {
            samples: profile.samples_ns.len(),
            mean_service_time: mean,
            max_service_time: max,
            last_updated: profile.last_observed,
        })
    }

    /// All tracked labels' profiles, sorted by label. Point-in-time snapshot
    /// for operators and evidence runs. Bounded by the label cap.
    pub fn profiles(&self) -> Vec<LabeledProfile> {
        let history = self.history.lock();
        let mut out: Vec<LabeledProfile> = history
            .iter()
            .filter_map(|(label, profile)| {
                Some(LabeledProfile {
                    label: label.clone(),
                    profile: WorkloadProfile {
                        samples: profile.samples_ns.len(),
                        mean_service_time: profile.mean()?,
                        max_service_time: profile.max()?,
                        last_updated: profile.last_observed,
                    },
                })
            })
            .collect();
        out.sort_by(|a, b| a.label.cmp(&b.label));
        out
    }

    /// Number of distinct labels currently tracked (bounded by the cap).
    pub fn label_count(&self) -> usize {
        self.history.lock().len()
    }

    /// Labels evicted because the cardinality cap was reached.
    pub fn evictions(&self) -> u64 {
        self.evictions.load(Ordering::Acquire)
    }
}

impl Default for WorkloadObserver {
    fn default() -> Self {
        Self::new(16)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unrecorded_label_has_no_profile() {
        let observer = WorkloadObserver::default();
        assert!(observer.profile("unseen").is_none());
    }

    #[test]
    fn profile_reflects_recent_samples_with_rolling_sum() {
        let observer = WorkloadObserver::new(3);
        for millis in [10, 20, 30, 40] {
            observer.record("resize", Duration::from_millis(millis));
        }
        let profile = observer.profile("resize").unwrap();
        // The oldest sample (10ms) rolled out; mean(20,30,40) = 30ms and the
        // max frontier dropped it too.
        assert_eq!(profile.samples, 3);
        assert_eq!(profile.mean_service_time, Duration::from_millis(30));
        assert_eq!(profile.max_service_time, Duration::from_millis(40));
    }

    #[test]
    fn max_tracks_window_eviction_exactly() {
        let observer = WorkloadObserver::new(2);
        observer.record("m", Duration::from_millis(50));
        observer.record("m", Duration::from_millis(10));
        // Window (50, 10): max 50.
        assert_eq!(observer.profile("m").unwrap().max_service_time, Duration::from_millis(50));
        observer.record("m", Duration::from_millis(20));
        // Window (10, 20): 50 rolled out.
        assert_eq!(observer.profile("m").unwrap().max_service_time, Duration::from_millis(20));
        observer.record("m", Duration::from_millis(5));
        // Window (20, 5).
        assert_eq!(observer.profile("m").unwrap().max_service_time, Duration::from_millis(20));
    }

    #[test]
    fn labels_are_independent() {
        let observer = WorkloadObserver::default();
        observer.record("fast", Duration::from_millis(1));
        observer.record("slow", Duration::from_secs(1));
        assert_eq!(
            observer.profile("fast").unwrap().mean_service_time,
            Duration::from_millis(1)
        );
        assert_eq!(
            observer.profile("slow").unwrap().mean_service_time,
            Duration::from_secs(1)
        );
    }

    #[test]
    fn lru_eviction_removes_least_recently_observed_and_counts() {
        let observer = WorkloadObserver::with_limits(4, 2);
        observer.record("a", Duration::from_millis(1));
        observer.record("b", Duration::from_millis(1));
        // Refresh "a" so "b" becomes the LRU label.
        observer.record("a", Duration::from_millis(2));
        observer.record("c", Duration::from_millis(1));
        assert_eq!(observer.label_count(), 2);
        assert_eq!(observer.evictions(), 1);
        assert!(observer.profile("a").is_some(), "recently used label must survive");
        assert!(observer.profile("b").is_none(), "LRU label must be evicted");
        assert!(observer.profile("c").is_some());
    }

    #[test]
    fn evicted_label_relearns_from_scratch() {
        let observer = WorkloadObserver::with_limits(4, 1);
        observer.record("solo", Duration::from_millis(100));
        observer.record("intruder", Duration::from_millis(1));
        assert!(observer.profile("solo").is_none());
        // Re-admission starts a fresh window with only new samples.
        observer.record("solo", Duration::from_millis(4));
        let profile = observer.profile("solo").unwrap();
        assert_eq!(profile.samples, 1);
        assert_eq!(profile.mean_service_time, Duration::from_millis(4));
    }

    #[test]
    fn profiles_snapshot_lists_every_tracked_label() {
        let observer = WorkloadObserver::with_limits(4, 8);
        observer.record("beta", Duration::from_millis(2));
        observer.record("alpha", Duration::from_millis(1));
        let names: Vec<String> = observer.profiles().into_iter().map(|p| p.label).collect();
        assert_eq!(names, vec!["alpha".to_string(), "beta".to_string()]);
    }

    #[test]
    fn profile_expires_after_ttl_so_stale_estimates_cannot_persist() {
        let observer =
            WorkloadObserver::with_limits(4, 8).with_ttl(Some(Duration::from_millis(150)));
        observer.record("regime", Duration::from_secs(1));
        assert!(observer.profile("regime").is_some());
        // Wait out the TTL with polling slack for loaded hosts.
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline && observer.profile("regime").is_some() {
            std::thread::sleep(Duration::from_millis(20));
        }
        // A label that stops completing reads as unseen work: its stale
        // estimate cannot misorder new tasks indefinitely.
        assert!(observer.profile("regime").is_none());
        // One fresh sample restores trust with the NEW shape only.
        observer.record("regime", Duration::from_millis(2));
        let profile = observer.profile("regime").unwrap();
        assert_eq!(profile.mean_service_time, Duration::from_millis(2));
    }

    #[test]
    fn nil_ttl_keeps_profiles_forever() {
        let observer = WorkloadObserver::with_limits(4, 8).with_ttl(None);
        observer.record("steady", Duration::from_millis(5));
        std::thread::sleep(Duration::from_millis(30));
        assert!(observer.profile("steady").is_some());
    }

    #[test]
    fn ten_thousand_labels_stay_bounded() {
        let observer = WorkloadObserver::with_limits(4, 256);
        for index in 0..10_000 {
            observer.record(&format!("label-{index}"), Duration::from_millis(1));
        }
        assert_eq!(observer.label_count(), 256);
        assert_eq!(observer.evictions(), 10_000 - 256);
    }
}
