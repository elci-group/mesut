//! Indexed scheduling structures (WS2): admission classifies each task into
//! its policy's index once; dispatch pops the best eligible candidate
//! without rebuilding or rescanning the whole queue.
//!
//! Complexity contract per mode:
//! - FIFO: O(1) amortized selection (`VecDeque`).
//! - Priority: O(1) amortized (fixed four-tier FIFOs, tiers scanned in a
//!   constant order).
//! - LoadAware: O(k) selection where k is the number of executor classes
//!   (routes), not queue depth; per-route executor introspection is O(1).
//!   Within a route the highest tier wins, FIFO; across routes ties break
//!   on admission sequence.
//! - Adaptive: O(log n) amortized selection (per-tier keyed map) with O(1)
//!   aging promotion through a time frontier, and O(1) service-time
//!   prediction lookups. Stale keys relink lazily with a bounded relink
//!   budget per dispatch, so estimate drift cannot force a rescan.
//!
//! Cancellation and completion leave stale index entries behind; entries
//! are validated against the live task table when popped, so removals are
//! O(1) and bookkeeping never rescans.

use mesut_core::{Priority, TaskId};
use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

use mesut_executor::ArcExecutor;
use mesut_scheduler::SchedulingMode;

/// Priority::Critical sorts first. Matches the `word_enum` declaration
/// order (Low, Normal, High, Critical).
pub(crate) fn tier_of(priority: Priority) -> usize {
    match priority {
        Priority::Critical => 0,
        Priority::High => 1,
        Priority::Normal => 2,
        Priority::Low => 3,
    }
}

/// Selection outcome for one dispatch attempt.
pub(crate) enum Popped {
    /// Dispatch this task (still live at pop time).
    Ready(TaskId),
    /// No eligible candidate.
    Empty,
}

/// LoadAware index: per-route tier FIFOs (task + admission sequence for the
/// stable cross-route tie-break) plus the route's executor, so selection
/// compares load across k executor classes instead of every queued task.
pub(crate) struct RouteIndex {
    pub executor: ArcExecutor,
    pub tiers: [VecDeque<(TaskId, u64)>; 4],
}

pub(crate) enum SchedulingIndex {
    Fifo(VecDeque<TaskId>),
    Priority([VecDeque<TaskId>; 4]),
    LoadAware(BTreeMap<String, RouteIndex>),
    Adaptive {
        tiers: [AdaptiveTier; 4],
        /// Aging frontier: `(promotion_due, sequence) -> (task, tier,
        /// fresh_key)`. Promotion moves the task into its tier's aged FIFO,
        /// bounding queue wait without ever rescanning the queue. The
        /// recorded fresh key makes frontier removal exact even after
        /// relinks.
        aging_frontier: BTreeMap<(Instant, u64), (TaskId, usize, (u32, u64))>,
    },
}

pub(crate) struct AdaptiveTier {
    pub aged: VecDeque<TaskId>,
    pub fresh: BTreeMap<(u32, u64), TaskId>,
}

impl AdaptiveTier {
    fn new() -> Self {
        Self { aged: VecDeque::new(), fresh: BTreeMap::new() }
    }
}

/// Neutral bucket for unseen labels: ~2^20 µs (~1s), matching the policy's
/// historical behaviour — neither favoured nor starved.
pub(crate) const NEUTRAL_BUCKET: u32 = 20;

impl SchedulingIndex {
    pub(crate) fn for_mode(mode: SchedulingMode) -> Self {
        match mode {
            SchedulingMode::Fifo => Self::Fifo(VecDeque::new()),
            SchedulingMode::Priority => {
                Self::Priority(std::array::from_fn(|_| VecDeque::new()))
            }
            SchedulingMode::LoadAware => Self::LoadAware(BTreeMap::new()),
            SchedulingMode::Adaptive => Self::Adaptive {
                tiers: std::array::from_fn(|_| AdaptiveTier::new()),
                aging_frontier: BTreeMap::new(),
            },
        }
    }

    /// Classify an admitted task. Called under the state lock, once, at
    /// admission.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn push(
        &mut self,
        id: TaskId,
        priority: Priority,
        sequence: u64,
        route: &str,
        executor: ArcExecutor,
        bucket: u32,
        aging_due: Option<Instant>,
    ) {
        let tier = tier_of(priority);
        match self {
            Self::Fifo(queue) => queue.push_back(id),
            Self::Priority(tiers) => tiers[tier].push_back(id),
            Self::LoadAware(routes) => {
                routes
                    .entry(route.to_string())
                    .or_insert_with(|| RouteIndex {
                        executor,
                        tiers: std::array::from_fn(|_| VecDeque::new()),
                    })
                    .tiers[tier]
                    .push_back((id, sequence));
            }
            Self::Adaptive { tiers, aging_frontier } => {
                tiers[tier].fresh.insert((bucket, sequence), id);
                if let Some(due) = aging_due {
                    aging_frontier.insert((due, sequence), (id, tier, (bucket, sequence)));
                }
            }
        }
    }

    /// Promote due aging-frontier entries into their tier's aged FIFO.
    /// Called once per dispatch tick; O(promoted × log n) amortized. The
    /// frontier records each entry's admission-time fresh key, so removal
    /// is exact; a task that relinked after admission leaves a duplicate
    /// fresh entry behind, which the live check drops at pop time (the task
    /// is now in `aged`, ahead of fresh work).
    pub(crate) fn promote_aged(
        &mut self,
        now: Instant,
        live: &dyn Fn(&TaskId) -> bool,
    ) {
        let Self::Adaptive { tiers, aging_frontier } = self else {
            return;
        };
        while let Some((&(due, _), _)) = aging_frontier.first_key_value() {
            if due > now {
                break;
            }
            let Some((_, (id, tier, fresh_key))) = aging_frontier.pop_first() else {
                break;
            };
            if !live(&id) {
                continue;
            }
            tiers[tier].fresh.remove(&fresh_key);
            tiers[tier].aged.push_back(id);
        }
    }

    /// Pop the best eligible candidate. `live` reports whether the task is
    /// still queued; `bucket_of` recomputes the live service-time bucket for
    /// Adaptive relinking (O(1) through the rolling-sum profile).
    pub(crate) fn pop(
        &mut self,
        live: &dyn Fn(&TaskId) -> bool,
        bucket_of: &dyn Fn(&TaskId) -> u32,
    ) -> Popped {
        match self {
            Self::Fifo(queue) => pop_live_front(queue, live),
            Self::Priority(tiers) => {
                for tier in tiers.iter_mut() {
                    match pop_live_front(tier, live) {
                        Popped::Empty => continue,
                        popped => return popped,
                    }
                }
                Popped::Empty
            }
            Self::LoadAware(routes) => {
                // O(k): compare load across executor classes; within the
                // chosen route, the highest tier's head wins (FIFO within
                // tier); equal-load routes tie-break on admission sequence.
                let mut best: Option<(u64, usize, u64)> = None;
                let mut best_route: Option<String> = None;
                for (route, index) in routes.iter() {
                    let Some((tier_rank, _, head_seq)) = route_head(index) else {
                        continue;
                    };
                    let key = (
                        u64::try_from(index.executor.active_tasks()).unwrap_or(u64::MAX),
                        tier_rank,
                        head_seq,
                    );
                    if best.is_none_or(|b| key < b) {
                        best = Some(key);
                        best_route = Some(route.clone());
                    }
                }
                let Some(route) = best_route else {
                    return Popped::Empty;
                };
                let Some(index) = routes.get_mut(&route) else {
                    return Popped::Empty;
                };
                for tier in index.tiers.iter_mut() {
                    match pop_live_front_seq(tier, live) {
                        Popped::Empty => continue,
                        popped => return popped,
                    }
                }
                // The snapshot raced a concurrent change; fall through to
                // the caller's next tick rather than looping under load.
                Popped::Empty
            }
            Self::Adaptive { tiers, .. } => {
                for tier in tiers {
                    // Aged first: FIFO among what aging rescued.
                    match pop_live_front(&mut tier.aged, live) {
                        Popped::Empty => {}
                        popped => return popped,
                    }
                    // Fresh: lowest (bucket, sequence). Live-bucket relinks
                    // are bounded per dispatch so estimate drift cannot turn
                    // into a rescan.
                    let mut relinks = 0usize;
                    while let Some((&(bucket, sequence), _)) = tier.fresh.first_key_value() {
                        if !live(&tier.fresh[&(bucket, sequence)]) {
                            tier.fresh.remove(&(bucket, sequence));
                            continue;
                        }
                        let id = tier.fresh.remove(&(bucket, sequence)).unwrap();
                        let live_bucket = bucket_of(&id);
                        if live_bucket == bucket || relinks >= 16 {
                            // Budget exhausted on drift: dispatch anyway —
                            // the estimate is eventually consistent.
                            return Popped::Ready(id);
                        }
                        tier.fresh.insert((live_bucket, sequence), id);
                        relinks += 1;
                    }
                }
                Popped::Empty
            }
        }
    }

    /// Drop all entries (force-termination hygiene).
    pub(crate) fn clear(&mut self) {
        *self = Self::for_mode(match self {
            Self::Fifo(_) => SchedulingMode::Fifo,
            Self::Priority(_) => SchedulingMode::Priority,
            Self::LoadAware(_) => SchedulingMode::LoadAware,
            Self::Adaptive { .. } => SchedulingMode::Adaptive,
        });
    }
}

/// The head candidate of a route index: `(tier_rank, id, sequence)` of its
/// highest-priority non-empty tier, for cross-route comparison.
fn route_head(index: &RouteIndex) -> Option<(usize, TaskId, u64)> {
    for (rank, tier) in index.tiers.iter().enumerate() {
        if let Some(&(id, sequence)) = tier.front() {
            return Some((rank, id, sequence));
        }
    }
    None
}

fn pop_live_front(queue: &mut VecDeque<TaskId>, live: &dyn Fn(&TaskId) -> bool) -> Popped {
    while let Some(id) = queue.pop_front() {
        if live(&id) {
            return Popped::Ready(id);
        }
    }
    Popped::Empty
}

fn pop_live_front_seq(
    queue: &mut VecDeque<(TaskId, u64)>,
    live: &dyn Fn(&TaskId) -> bool,
) -> Popped {
    while let Some((id, _)) = queue.pop_front() {
        if live(&id) {
            return Popped::Ready(id);
        }
    }
    Popped::Empty
}

/// Log2 bucket over microseconds, mirroring the historical policy ranking.
pub(crate) fn bucket_of_duration(duration: Duration) -> u32 {
    (duration.as_micros().max(1) as f64).log2().floor() as u32
}
