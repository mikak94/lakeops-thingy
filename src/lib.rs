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
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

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
}

impl ClusterState {
    fn new(config: ClusterConfig) -> Self {
        Self {
            name: config.name,
            max_running: AtomicU64::new(config.max_running),
            running: AtomicU64::new(0),
        }
    }

    fn running(&self) -> u64 {
        self.running.load(Ordering::Relaxed)
    }

    fn max_running(&self) -> u64 {
        self.max_running.load(Ordering::Relaxed)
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

    fn decrement(&self) {
        self.running.fetch_sub(1, Ordering::Relaxed);
    }
}

pub struct ClusterPool {
    groups: RwLock<HashMap<String, Vec<Arc<ClusterState>>>>,
    admissions: Mutex<HashMap<String, u64>>,
}

impl ClusterPool {
    #[must_use]
    pub fn new(config: PoolConfig) -> Arc<Self> {
        Arc::new(Self {
            groups: RwLock::new(build_groups(config)),
            admissions: Mutex::new(HashMap::new()),
        })
    }

    fn clusters(&self, group: &str) -> Option<Vec<Arc<ClusterState>>> {
        self.groups
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&group.to_string())
            .cloned()
    }

    fn find(&self, group: &str, cluster: &str) -> Option<Arc<ClusterState>> {
        self.clusters(group)?
            .into_iter()
            .find(|c| c.name == cluster)
    }

    /// Admit one query to the least-loaded cluster of `group`, or fail fast with `Busy`.
    ///
    /// # Errors
    ///
    /// [`AcquireError::UnknownGroup`] if `group` is not in the current config, and
    /// [`AcquireError::Busy`] if every cluster in it is at capacity.
    pub fn try_acquire(self: &Arc<Self>, group: &str) -> Result<Permit, AcquireError> {
        let clusters = self.clusters(group).ok_or(AcquireError::UnknownGroup)?;
        if clusters.is_empty() {
            return Err(AcquireError::Busy);
        }

        // Random start: equal loads -> callers break tie differently, no herding.
        let start = rand::random_range(0..clusters.len());

        // Lost claim -> cluster now full, rescan with fresh counts. Each miss = one
        // cluster seen full. Max one attempt per cluster, then Busy.
        let state = std::iter::repeat_with(|| {
            clusters
                .iter()
                .cycle()
                .skip(start)
                .take(clusters.len())
                .map(|c| (c, c.available()))
                .filter(|&(_, free)| free > 0)
                .max_by_key(|&(_, free)| free)
                .map(|(c, _)| c)
        })
        .take(clusters.len())
        .map_while(|candidate| candidate)
        .find(|c| c.try_increment())
        .ok_or(AcquireError::Busy)?;
        let name = state.name.clone();

        *self
            .admissions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(format!("{group}/{name}"))
            .or_insert(0) += 1;

        Ok(Permit {
            pool: Arc::clone(self),
            group: group.to_string(),
            cluster: name,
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

    fn release(&self, group: &str, cluster: &str) {
        if let Some(state) = self.find(group, cluster) {
            state.decrement();
        }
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
    pub fn admissions(&self, group: &str, cluster: &str) -> u64 {
        self.admissions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&format!("{group}/{cluster}"))
            .copied()
            .unwrap_or(0)
    }

    /// Admin API: change a cluster's capacity at runtime.
    pub fn set_max_running(&self, group: &str, cluster: &str, max_running: u64) {
        if let Some(state) = self.find(group, cluster) {
            state.max_running.store(max_running, Ordering::Relaxed);
        }
    }

    /// Bonus: swap in a new config while queries are in flight.
    ///
    /// A cluster keeps its identity across reloads by (group, name). Clusters removed
    /// from the config take no new queries; clusters added to it take traffic at once.
    pub fn reload(&self, config: PoolConfig) {
        *self.groups.write().unwrap_or_else(PoisonError::into_inner) = build_groups(config);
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

fn build_groups(config: PoolConfig) -> HashMap<String, Vec<Arc<ClusterState>>> {
    config
        .groups
        .into_iter()
        .map(|(group, clusters)| {
            let states = clusters
                .into_iter()
                .map(|c| Arc::new(ClusterState::new(c)))
                .collect();
            (group, states)
        })
        .collect()
}

/// Proof of admission. The holder may run one query on `cluster()`.
pub struct Permit {
    pool: Arc<ClusterPool>,
    group: String,
    cluster: String,
}

impl Permit {
    #[must_use]
    pub fn cluster(&self) -> &str {
        &self.cluster
    }

    /// Give the slot back once the query has finished.
    pub fn release(self) {
        self.pool.release(&self.group, &self.cluster);
    }
}
