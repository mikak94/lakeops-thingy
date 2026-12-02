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
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arc_swap::{ArcSwap, Guard};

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

#[derive(Debug)]
struct ClusterState {
    name: String,
    max_running: AtomicU64,
    running: AtomicU64,
    /// Total admitted. Next to `running`, which admitting thread just wrote -> no
    /// extra cache miss.
    admissions: AtomicU64,
}

impl ClusterState {
    fn new(config: ClusterConfig) -> Self {
        Self {
            name: config.name,
            max_running: AtomicU64::new(config.max_running),
            running: AtomicU64::new(0),
            admissions: AtomicU64::new(0),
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

    fn decrement(&self) {
        self.running.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Each group's clusters, in config order.
type Groups = HashMap<String, Vec<Arc<ClusterState>>>;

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
        let clusters = groups.get(group).ok_or(AcquireError::UnknownGroup)?;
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

    /// Part 3: like `try_acquire`, but wait up to `wait` for a slot to free up.
    ///
    /// # Errors
    ///
    /// [`AcquireError::UnknownGroup`] if `group` is not in the current config, and
    /// [`AcquireError::Timeout`] if no slot freed up within `wait`.
    pub async fn acquire_timeout(
        self: &Arc<Self>,
        group: &str,
        wait: Duration,
    ) -> Result<Permit, AcquireError> {
        let _ = (group, wait);
        todo!("Part 3")
    }

    /// Current running count for a cluster, or `None` if it is not in the current config.
    pub fn running(&self, group: &str, cluster: &str) -> Option<u64> {
        self.find(group, cluster).map(|c| c.running())
    }

    /// Number of callers currently waiting inside `acquire_timeout` for `group`.
    pub fn queued(&self, group: &str) -> u64 {
        let _ = group;
        todo!("Part 3")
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
    pub fn reload(&self, config: PoolConfig) {
        let _reloading = self
            .reloading
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let new = build_groups(config, &self.groups.load());
        self.groups.store(Arc::new(new));
    }

    /// Bonus: correct a cluster's running counter against the engine's own count.
    /// `fetch` asks the engine how many queries it is running; it is slow.
    pub async fn reconcile<F, Fut>(&self, group: &str, cluster: &str, fetch: F)
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = u64>,
    {
        let target = fetch().await;
        if let Some(state) = self.find(group, cluster) {
            state.running.store(target, Ordering::Relaxed);
        }
    }
}

/// Group map for `config`. Cluster already in `current` (same group, name) keeps
/// its state -> running count carries over, takes new `max_running`. Others start
/// empty. Clusters gone from `config` dropped; in-flight permits keep their state
/// alive and release into it.
fn build_groups(config: PoolConfig, current: &Groups) -> Groups {
    config
        .groups
        .into_iter()
        .map(|(group, clusters)| {
            let existing = current.get(&group).map_or(&[][..], Vec::as_slice);
            let states = clusters
                .into_iter()
                .map(|cluster| {
                    let Some(state) = existing.iter().find(|s| s.name == cluster.name) else {
                        return Arc::new(ClusterState::new(cluster));
                    };
                    state.set_max_running(cluster.max_running);
                    Arc::clone(state)
                })
                .collect();
            (group, states)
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
    }
}
