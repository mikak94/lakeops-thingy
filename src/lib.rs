//! Cluster admission control for a SQL gateway.
//!
//! A gateway fronts several *groups* of engine clusters (Trino, StarRocks, ...).
//! Every incoming query must be admitted to one cluster of its target group
//! before it is forwarded, and each cluster accepts at most `max_running`
//! concurrent queries. The gateway handles thousands of queries per second,
//! so `try_acquire` sits on the hot path of every request.
//!
//! See README.md for the tasks.

use std::collections::HashMap;
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arc_swap::{ArcSwap, Guard};
use tokio::sync::Notify;
use tokio::time::Instant;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterConfig {
    pub name: String,
    pub max_running: u64,
}

impl ClusterConfig {
    pub fn new(name: impl Into<String>, max_running: u64) -> Self {
        Self {
            name: name.into(),
            max_running,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PoolConfig {
    pub groups: HashMap<String, Vec<ClusterConfig>>,
}

impl PoolConfig {
    #[must_use]
    pub fn group(mut self, name: impl Into<String>, clusters: Vec<ClusterConfig>) -> Self {
        self.groups.insert(name.into(), clusters);
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcquireError {
    /// The group does not exist in the current config.
    UnknownGroup,
    /// Every cluster in the group is at capacity.
    Busy,
    /// `acquire_timeout` waited for its full duration without getting a slot.
    Timeout,
}

/// Callers waiting in `acquire_timeout` for a slot in one group.
///
/// Release must never miss a waiter, but hot path shouldn't touch `Notify`
/// (write to memory shared by whole group) when nobody waits. So:
/// - release: free slot, `SeqCst` fence, read `queued`
/// - waiter: bump `queued`, `SeqCst` fence, look for free slot
///
/// Fences -> at least one side sees the other's write: waiter finds slot, or
/// release sees waiter and notifies.
#[derive(Debug, Default)]
struct Waiters {
    notify: Notify,
    queued: AtomicU64,
}

impl Waiters {
    fn queued(&self) -> u64 {
        self.queued.load(Ordering::Relaxed)
    }

    /// Count caller as queued until guard dropped.
    fn enqueue(&self) -> Queued<'_> {
        self.queued.fetch_add(1, Ordering::Relaxed);
        fence(Ordering::SeqCst);
        Queued(self)
    }

    /// Slot given back: wake one waiter, if any.
    fn slot_freed(&self) {
        fence(Ordering::SeqCst);
        if self.queued() > 0 {
            self.notify.notify_one();
        }
    }

    /// Capacity may have grown (cap raised, clusters added) or group gone: wake
    /// all, each re-checks.
    fn capacity_changed(&self) {
        self.notify.notify_waiters();
    }
}

/// Keeps caller counted in `Waiters::queued`, also when its future is dropped.
struct Queued<'a>(&'a Waiters);

impl Drop for Queued<'_> {
    fn drop(&mut self) {
        self.0.queued.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Own cache line(s): clusters' hot counters don't share lines.
#[derive(Debug)]
#[repr(align(128))]
struct ClusterState {
    name: String,
    max_running: AtomicU64,
    running: AtomicU64,
    /// Total admitted. Next to `running`, which admitting thread just wrote -> no
    /// extra cache miss.
    admissions: AtomicU64,
    /// Group's waiters, woken when a slot here is freed.
    waiters: Arc<Waiters>,
    /// Set while a `reconcile` of this cluster is in flight.
    reconciling: AtomicBool,
}

impl ClusterState {
    fn new(config: ClusterConfig, waiters: Arc<Waiters>) -> Self {
        Self {
            name: config.name,
            max_running: AtomicU64::new(config.max_running),
            running: AtomicU64::new(0),
            admissions: AtomicU64::new(0),
            waiters,
            reconciling: AtomicBool::new(false),
        }
    }

    fn running(&self) -> u64 {
        self.running.load(Ordering::Relaxed)
    }

    fn max_running(&self) -> u64 {
        self.max_running.load(Ordering::Relaxed)
    }

    fn set_max_running(&self, max_running: u64) {
        self.max_running.store(max_running, Ordering::Relaxed);
    }

    /// Free slots. Over cap (e.g. cap just lowered) = 0, not wrap to "nearly empty".
    fn available(&self) -> u64 {
        self.max_running().saturating_sub(self.running())
    }

    /// Take slot if below cap. Check + increment in one CAS: two callers can't
    /// both grab last slot. Lost race retries on fresh value.
    fn try_increment(&self) -> bool {
        let max = self.max_running();
        self.running
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                (current < max).then_some(current + 1)
            })
            .is_ok()
    }

    fn admissions(&self) -> u64 {
        self.admissions.load(Ordering::Relaxed)
    }

    fn record_admission(&self) {
        self.admissions.fetch_add(1, Ordering::Relaxed);
    }

    /// Give one slot back. Stops at 0: after `reconcile` lowered count to
    /// engine's, permits it accounted for still release.
    fn decrement(&self) {
        let _ = self
            .running
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |r| r.checked_sub(1));
    }

    /// Shift `running` by `target - before` on top of current value -> changes
    /// since `before` was read are kept. Floor 0. Never raised above cap; already
    /// above (cap lowered) -> not raised further, not cut to cap either.
    /// Returns whether count went down.
    fn correct(&self, before: u64, target: u64) -> bool {
        let cap = self.max_running();
        self.running
            .update(Ordering::Relaxed, Ordering::Relaxed, |r| {
                r.saturating_add(target)
                    .saturating_sub(before)
                    .min(cap.max(r))
            });
        target < before
    }

    /// Mark reconcile of this cluster in flight until guard dropped. `None` if
    /// one already is.
    fn begin_reconcile(&self) -> Option<Reconciling<'_>> {
        (!self.reconciling.swap(true, Ordering::Acquire)).then_some(Reconciling(&self.reconciling))
    }
}

/// Clears `ClusterState::reconciling`, also when reconcile is cancelled.
struct Reconciling<'a>(&'a AtomicBool);

impl Drop for Reconciling<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

#[derive(Debug)]
struct Group {
    /// In config order.
    clusters: Vec<Arc<ClusterState>>,
    waiters: Arc<Waiters>,
}

type Groups = HashMap<String, Group>;

pub struct ClusterPool {
    /// Current group map. Readers load it without writing shared memory; `reload`
    /// swaps in a new one.
    groups: ArcSwap<Groups>,
    /// Held by `reload` while it builds next map from current one.
    reloading: Mutex<()>,
}

impl ClusterPool {
    #[must_use]
    pub fn new(config: PoolConfig) -> Arc<Self> {
        Arc::new(Self {
            groups: ArcSwap::from_pointee(build_groups(config, &Groups::new())),
            reloading: Mutex::new(()),
        })
    }

    fn read_groups(&self) -> Guard<Arc<Groups>> {
        self.groups.load()
    }

    fn find(&self, group: &str, cluster: &str) -> Option<Arc<ClusterState>> {
        self.read_groups()
            .get(group)?
            .clusters
            .iter()
            .find(|c| c.name == cluster)
            .cloned()
    }

    /// Admit one query to the least-loaded cluster of `group`, or fail fast with `Busy`.
    ///
    /// # Errors
    ///
    /// [`AcquireError::UnknownGroup`] if `group` is not in the current config, and
    /// [`AcquireError::Busy`] if every cluster in it is at capacity.
    pub fn try_acquire(self: &Arc<Self>, group: &str) -> Result<Permit, AcquireError> {
        // Scan loaded map in place. Copying cluster list = alloc + refcount bump per
        // cluster.
        let groups = self.read_groups();
        let clusters = &groups
            .get(group)
            .ok_or(AcquireError::UnknownGroup)?
            .clusters;
        if clusters.is_empty() {
            return Err(AcquireError::Busy);
        }

        // Random start, wrap around: equal loads -> callers break tie differently,
        // no herding.
        let (before, after) = clusters.split_at(rand::random_range(0..clusters.len()));

        // Lost claim -> cluster now full, rescan with fresh counts. Each miss = one
        // cluster seen full. Max one attempt per cluster, then Busy.
        let state = std::iter::repeat_with(|| {
            // Most free wins; tie -> first scanned. Full cluster never beats
            // starting 0, so `None` = all full.
            after
                .iter()
                .chain(before)
                .fold((0, None), |best, c| {
                    let free = c.available();
                    if free > best.0 { (free, Some(c)) } else { best }
                })
                .1
        })
        .take(clusters.len())
        .map_while(|candidate| candidate)
        .find(|c| c.try_increment())
        .ok_or(AcquireError::Busy)?;
        state.record_admission();
        Ok(Permit {
            cluster: Arc::clone(state),
        })
    }

    /// Like `try_acquire`, but when every cluster in `group` is full, wait up to
    /// `wait` for a slot to free up.
    ///
    /// Woken as soon as a slot in the group is released, its cap is raised, or the
    /// config is reloaded. Not strict FIFO: `try_acquire` can grab a freed slot
    /// before the woken waiter, which then waits again. Dropping the future leaves
    /// the queue.
    ///
    /// # Errors
    ///
    /// [`AcquireError::UnknownGroup`] if `group` is not in the current config (or is
    /// removed from it by a reload while waiting), and [`AcquireError::Timeout`] if
    /// no slot freed up within `wait`.
    ///
    /// # Panics
    ///
    /// If called outside a Tokio runtime with the time driver enabled.
    pub async fn acquire_timeout(
        self: &Arc<Self>,
        group: &str,
        wait: Duration,
    ) -> Result<Permit, AcquireError> {
        let deadline = Instant::now() + wait;
        match self.try_acquire(group) {
            Err(AcquireError::Busy) => {}
            done => return done,
        }

        let waiters = match self.read_groups().get(group) {
            Some(g) => Arc::clone(&g.waiters),
            None => return Err(AcquireError::UnknownGroup),
        };
        let _queued = waiters.enqueue();
        loop {
            // Register for wake-up before checking: slot freed between check and
            // `await` still wakes us.
            let mut notified = pin!(waiters.notify.notified());
            notified.as_mut().enable();
            match self.try_acquire(group) {
                Err(AcquireError::Busy) => {}
                done => return done,
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return Err(AcquireError::Timeout);
            }
        }
    }

    /// Current running count for a cluster, or `None` if it is not in the current config.
    pub fn running(&self, group: &str, cluster: &str) -> Option<u64> {
        self.find(group, cluster).map(|c| c.running())
    }

    /// Number of callers currently waiting inside `acquire_timeout` for `group`.
    pub fn queued(&self, group: &str) -> u64 {
        self.read_groups()
            .get(group)
            .map_or(0, |g| g.waiters.queued())
    }

    /// Total queries ever admitted to a cluster (a metric scraped by Prometheus).
    ///
    /// Carries over reloads that keep the cluster. Not in config -> 0; added back
    /// -> starts from 0 (Prometheus: ordinary counter reset).
    pub fn admissions(&self, group: &str, cluster: &str) -> u64 {
        self.find(group, cluster).map_or(0, |c| c.admissions())
    }

    /// Admin API: change a cluster's capacity at runtime.
    pub fn set_max_running(&self, group: &str, cluster: &str, max_running: u64) {
        if let Some(state) = self.find(group, cluster) {
            state.set_max_running(max_running);
            state.waiters.capacity_changed();
        }
    }

    /// Bonus: swap in a new config while queries are in flight.
    ///
    /// A cluster keeps its identity across reloads by (group, name). Clusters removed
    /// from the config take no new queries; clusters added to it take traffic at once.
    ///
    /// Never blocks admissions: they use old map until new one is swapped in. One
    /// already scanning old map at swap may still take slot on removed cluster, as
    /// if admitted just before reload; its permit releases into that cluster.
    /// Reloads serialized: two concurrent ones can't both start from same old map
    /// and drop each other's new clusters.
    ///
    /// Wakes every waiter after: kept groups may have gained capacity, waiters on
    /// removed group get `UnknownGroup` instead of waiting it out.
    pub fn reload(&self, config: PoolConfig) {
        let old = {
            let _reloading = self
                .reloading
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let new = build_groups(config, &self.groups.load());
            self.groups.swap(Arc::new(new))
        };
        for group in old.values() {
            group.waiters.capacity_changed();
        }
    }

    /// Correct a cluster's running counter against the engine's own count.
    /// `fetch` asks the engine how many queries it is running; it is slow.
    ///
    /// Engine's answer = its count when `fetch` is called. Traffic continues during
    /// `fetch`, so answer not stored as is: diff between answer and count read just
    /// before `fetch` applied to current count -> every change in between kept.
    ///
    /// Never raises count above `max_running`: engine reporting more than cap reads
    /// as full. Count already above cap (cap lowered) not cut to it; drains as usual.
    ///
    /// Downward correction frees slots -> wakes waiters. Overlapping reconcile of
    /// same cluster returns without fetching (both would correct same drift).
    /// Cluster not in current config: nothing fetched.
    pub async fn reconcile<F, Fut>(&self, group: &str, cluster: &str, fetch: F)
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = u64>,
    {
        let Some(state) = self.find(group, cluster) else {
            return;
        };
        let Some(_reconciling) = state.begin_reconcile() else {
            return;
        };
        let before = state.running();
        let target = fetch().await;
        if state.correct(before, target) {
            state.waiters.capacity_changed();
        }
    }
}

/// Group map for `config`. Group already in `current` keeps its waiters. Cluster
/// already in `current` (same group, name) keeps its state -> running count
/// carries over, takes new `max_running`. Others start empty. Clusters gone from `config` dropped; in-flight permits keep their state
/// alive and release into it.
fn build_groups(config: PoolConfig, current: &Groups) -> Groups {
    config
        .groups
        .into_iter()
        .map(|(name, clusters)| {
            let existing = current.get(&name);
            let waiters = existing.map_or_else(Arc::default, |g| Arc::clone(&g.waiters));
            let existing = existing.map_or(&[][..], |g| g.clusters.as_slice());
            let clusters = clusters
                .into_iter()
                .map(|cluster| {
                    let Some(state) = existing.iter().find(|s| s.name == cluster.name) else {
                        return Arc::new(ClusterState::new(cluster, Arc::clone(&waiters)));
                    };
                    state.set_max_running(cluster.max_running);
                    Arc::clone(state)
                })
                .collect();
            (name, Group { clusters, waiters })
        })
        .collect()
}

/// Proof of admission. The holder may run one query on `cluster()`.
///
/// Slot back on drop: no leak on early return, panic or cancelled future. Holds
/// cluster state directly: release = no lock, no lookup, same cluster that admitted.
pub struct Permit {
    cluster: Arc<ClusterState>,
}

impl Permit {
    #[must_use]
    pub fn cluster(&self) -> &str {
        &self.cluster.name
    }

    /// Give the slot back once the query has finished. Same as drop: `self` moved
    /// in, dropped on return.
    pub fn release(self) {}
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.cluster.decrement();
        self.cluster.waiters.slot_freed();
    }
}
