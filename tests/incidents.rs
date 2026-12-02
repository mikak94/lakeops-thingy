use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::Duration;

use admission::{AcquireError, ClusterConfig, ClusterPool, Permit, PoolConfig};

const GROUP: &str = "analytics";

fn pool(clusters: &[(&str, u64)]) -> Arc<ClusterPool> {
    let clusters = clusters
        .iter()
        .map(|&(name, max)| ClusterConfig::new(name, max))
        .collect();
    ClusterPool::new(PoolConfig::default().group(GROUP, clusters))
}

/// Many threads race on small cluster: never over cap, counter back to 0 after.
#[test]
fn concurrent_admission_respects_cap_and_returns_to_zero() {
    const MAX: u64 = 4;
    const THREADS: usize = 12;
    const ITERS: usize = 20_000;

    let pool = pool(&[("trino-1", MAX)]);
    let held = AtomicU64::new(0);
    let peak = AtomicU64::new(0);
    let barrier = Barrier::new(THREADS);

    thread::scope(|s| {
        for _ in 0..THREADS {
            s.spawn(|| {
                barrier.wait();
                for _ in 0..ITERS {
                    let Ok(permit) = pool.try_acquire(GROUP) else {
                        continue;
                    };
                    let now = held.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    std::hint::spin_loop();
                    held.fetch_sub(1, Ordering::SeqCst);
                    permit.release();
                }
            });
        }
    });

    let peak = peak.load(Ordering::SeqCst);
    assert!(peak <= MAX, "{peak} permits held at once, cap is {MAX}");
    assert_eq!(pool.running(GROUP, "trino-1"), Some(0));
    assert!(pool.try_acquire(GROUP).is_ok(), "pool wedged after the run");
}

/// Cap cut below running: no panic, cluster not "free". New queries go to idle
/// cluster; busy one takes traffic again only once under new cap.
#[test]
fn cap_cut_below_running_routes_to_idle_cluster() {
    let pool = pool(&[("busy", 40), ("idle", 0)]);
    let mut on_busy: Vec<_> = (0..40).map(|_| pool.try_acquire(GROUP).unwrap()).collect();
    assert!(on_busy.iter().all(|p| p.cluster() == "busy"));

    pool.set_max_running(GROUP, "busy", 10);
    pool.set_max_running(GROUP, "idle", 10);

    let on_idle: Vec<_> = (0..10)
        .map(|_| {
            pool.try_acquire(GROUP)
                .expect("idle cluster has free slots")
        })
        .collect();
    assert!(on_idle.iter().all(|p| p.cluster() == "idle"));
    assert_eq!(pool.try_acquire(GROUP).err(), Some(AcquireError::Busy));

    // Drain busy to 9: takes exactly one more.
    on_busy.drain(..31).for_each(Permit::release);
    assert_eq!(pool.running(GROUP, "busy"), Some(9));
    assert_eq!(pool.try_acquire(GROUP).unwrap().cluster(), "busy");
}

/// Callers together ask <= group capacity: all admitted, even when all race
/// for same cluster at once.
#[test]
fn no_busy_while_group_has_free_slots() {
    const CLUSTERS: usize = 8;
    const ROUNDS: usize = 500;

    let names: Vec<String> = (0..CLUSTERS).map(|i| format!("trino-{i}")).collect();
    let config: Vec<(&str, u64)> = names.iter().map(|n| (n.as_str(), 1)).collect();

    for round in 0..ROUNDS {
        let pool = pool(&config);
        let barrier = Barrier::new(CLUSTERS);
        let permits: Vec<_> = thread::scope(|s| {
            let handles: Vec<_> = (0..CLUSTERS)
                .map(|_| {
                    s.spawn(|| {
                        barrier.wait();
                        pool.try_acquire(GROUP)
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });

        let busy = permits.iter().filter(|p| p.is_err()).count();
        assert_eq!(
            busy, 0,
            "round {round}: {busy} of {CLUSTERS} callers got Busy with free slots"
        );
        for name in &names {
            assert_eq!(pool.running(GROUP, name), Some(1), "round {round}: {name}");
        }
    }
}

/// Permit out of scope, no `release`: slot still back.
#[test]
fn dropped_permit_returns_slot() {
    let pool = pool(&[("trino-1", 1)]);
    let permit = pool.try_acquire(GROUP).unwrap();
    drop(permit);
    assert_eq!(pool.running(GROUP, "trino-1"), Some(0));
    assert!(pool.try_acquire(GROUP).is_ok());
}

/// Query bails with `?` holding permit: slot back.
#[test]
fn permit_released_on_early_return() {
    fn run_query(pool: &Arc<ClusterPool>) -> Result<(), String> {
        let _permit = pool.try_acquire(GROUP).map_err(|e| format!("{e:?}"))?;
        "not a number".parse::<u64>().map_err(|e| e.to_string())?;
        Ok(())
    }

    let pool = pool(&[("trino-1", 1)]);
    assert!(run_query(&pool).is_err());
    assert_eq!(pool.running(GROUP, "trino-1"), Some(0));
}

/// Query panics holding permit: slot back on unwind.
#[test]
fn permit_released_on_panic() {
    let pool = pool(&[("trino-1", 1)]);
    let result = panic::catch_unwind(AssertUnwindSafe(|| {
        let _permit = pool.try_acquire(GROUP).unwrap();
        panic!("query handler crashed");
    }));
    assert!(result.is_err());
    assert_eq!(pool.running(GROUP, "trino-1"), Some(0));
}

/// Client times out, request future dropped mid-query: slot back.
#[tokio::test(start_paused = true)]
async fn permit_released_when_request_future_is_dropped() {
    let pool = pool(&[("trino-1", 1)]);
    let request = async {
        let _permit = pool.try_acquire(GROUP).unwrap();
        std::future::pending::<()>().await;
    };
    let timed_out = tokio::time::timeout(Duration::from_secs(30), request).await;
    assert!(timed_out.is_err());
    assert_eq!(pool.running(GROUP, "trino-1"), Some(0));
}

/// Explicit `release` gives back one slot, not one + another on drop.
#[test]
fn explicit_release_returns_slot_once() {
    let pool = pool(&[("trino-1", 2)]);
    let first = pool.try_acquire(GROUP).unwrap();
    let _second = pool.try_acquire(GROUP).unwrap();
    first.release();
    assert_eq!(pool.running(GROUP, "trino-1"), Some(1));
}

/// Reload keeps cluster -> keeps running count. Cap holds for pre-reload
/// queries; their release brings it to 0.
#[test]
fn reload_keeps_running_count_of_surviving_clusters() {
    let config = || PoolConfig::default().group(GROUP, vec![ClusterConfig::new("trino-1", 2)]);
    let pool = ClusterPool::new(config());
    let permits: Vec<_> = (0..2).map(|_| pool.try_acquire(GROUP).unwrap()).collect();

    pool.reload(config());

    assert_eq!(pool.running(GROUP, "trino-1"), Some(2));
    assert_eq!(pool.try_acquire(GROUP).err(), Some(AcquireError::Busy));
    drop(permits);
    assert_eq!(pool.running(GROUP, "trino-1"), Some(0));
}

/// New cap from reload applies on top of queries already running.
#[test]
fn reload_applies_new_cap_to_surviving_cluster() {
    let pool = pool(&[("trino-1", 2)]);
    let mut permits: Vec<_> = (0..2).map(|_| pool.try_acquire(GROUP).unwrap()).collect();

    pool.reload(PoolConfig::default().group(GROUP, vec![ClusterConfig::new("trino-1", 3)]));

    permits.push(pool.try_acquire(GROUP).expect("one slot was added"));
    assert_eq!(pool.try_acquire(GROUP).err(), Some(AcquireError::Busy));
    assert_eq!(pool.running(GROUP, "trino-1"), Some(3));
}

/// Removed cluster: no new queries, in-flight ones still release. Added
/// cluster: traffic at once. Kept cluster: stays full.
#[test]
fn reload_adds_and_removes_clusters() {
    let pool = pool(&[("removed", 1), ("kept", 1)]);
    let before: Vec<_> = (0..2).map(|_| pool.try_acquire(GROUP).unwrap()).collect();

    pool.reload(PoolConfig::default().group(
        GROUP,
        vec![
            ClusterConfig::new("kept", 1),
            ClusterConfig::new("added", 1),
        ],
    ));

    assert_eq!(pool.running(GROUP, "removed"), None);
    assert_eq!(pool.running(GROUP, "kept"), Some(1));
    let after = pool.try_acquire(GROUP).unwrap();
    assert_eq!(after.cluster(), "added");
    assert_eq!(pool.try_acquire(GROUP).err(), Some(AcquireError::Busy));

    drop(before);
    assert_eq!(pool.running(GROUP, "kept"), Some(0));
    assert_eq!(pool.running(GROUP, "added"), Some(1));
}

/// Same config reloaded non-stop during admissions: never over cap.
#[test]
fn reload_under_load_respects_cap() {
    const MAX: u64 = 1;
    const THREADS: usize = 8;
    const ITERS: usize = 20_000;

    let config = || PoolConfig::default().group(GROUP, vec![ClusterConfig::new("trino-1", MAX)]);
    let pool = ClusterPool::new(config());
    let held = AtomicU64::new(0);
    let peak = AtomicU64::new(0);
    let done = AtomicU64::new(0);
    let barrier = Barrier::new(THREADS + 1);

    thread::scope(|s| {
        for _ in 0..THREADS {
            s.spawn(|| {
                barrier.wait();
                for _ in 0..ITERS {
                    let Ok(permit) = pool.try_acquire(GROUP) else {
                        continue;
                    };
                    let now = held.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    for _ in 0..100 {
                        std::hint::spin_loop();
                    }
                    held.fetch_sub(1, Ordering::SeqCst);
                    drop(permit);
                }
                done.fetch_add(1, Ordering::SeqCst);
            });
        }
        s.spawn(|| {
            barrier.wait();
            while done.load(Ordering::SeqCst) < THREADS as u64 {
                pool.reload(config());
            }
        });
    });

    let peak = peak.load(Ordering::SeqCst);
    assert!(peak <= MAX, "{peak} permits held at once, cap is {MAX}");
    assert_eq!(pool.running(GROUP, "trino-1"), Some(0));
}

/// Admissions metric: each admission counted exactly once under concurrency,
/// keeps counting across reload that keeps cluster.
#[test]
fn admissions_are_exact_under_concurrency_and_survive_reload() {
    const THREADS: u64 = 8;
    const ITERS: u64 = 10_000;

    let config = || {
        PoolConfig::default().group(
            GROUP,
            vec![
                ClusterConfig::new("trino-1", 1_000_000),
                ClusterConfig::new("trino-2", 1_000_000),
            ],
        )
    };
    let pool = ClusterPool::new(config());
    let total = || pool.admissions(GROUP, "trino-1") + pool.admissions(GROUP, "trino-2");

    thread::scope(|s| {
        for _ in 0..THREADS {
            s.spawn(|| {
                for _ in 0..ITERS {
                    drop(pool.try_acquire(GROUP).unwrap());
                }
            });
        }
    });
    assert_eq!(total(), THREADS * ITERS);

    pool.reload(config());
    assert_eq!(total(), THREADS * ITERS);
    drop(pool.try_acquire(GROUP).unwrap());
    assert_eq!(total(), THREADS * ITERS + 1);
}

/// Admitted during fetch: kept. Only engine-vs-before diff applied, not
/// engine's answer as is.
#[tokio::test]
async fn reconcile_keeps_admissions_made_during_fetch() {
    let pool = pool(&[("trino-1", 10)]);
    let held: Vec<_> = (0..5).map(|_| pool.try_acquire(GROUP).unwrap()).collect();
    let admitted_during_fetch = Mutex::new(Vec::new());

    pool.reconcile(GROUP, "trino-1", || async {
        // Engine counted its 5; 2 more admitted before it answers.
        admitted_during_fetch
            .lock()
            .unwrap()
            .extend((0..2).map(|_| pool.try_acquire(GROUP).unwrap()));
        5
    })
    .await;

    assert_eq!(pool.running(GROUP, "trino-1"), Some(7));
    drop((held, admitted_during_fetch));
    assert_eq!(pool.running(GROUP, "trino-1"), Some(0));
}

/// Finished during fetch: not counted again.
#[tokio::test]
async fn reconcile_keeps_releases_made_during_fetch() {
    let pool = pool(&[("trino-1", 10)]);
    let mut held: Vec<_> = (0..5).map(|_| pool.try_acquire(GROUP).unwrap()).collect();
    let finishing: Vec<_> = held.drain(..2).collect();

    pool.reconcile(GROUP, "trino-1", || async move {
        // Engine counted 5; 2 of them finish before it answers.
        drop(finishing);
        5
    })
    .await;

    assert_eq!(pool.running(GROUP, "trino-1"), Some(3));
}

/// Traffic during fetch doesn't stop reconcile freeing leaked slots.
#[tokio::test]
async fn reconcile_frees_leaked_slots_despite_admissions_during_fetch() {
    let pool = pool(&[("trino-1", 10)]);
    let _running: Vec<_> = (0..2).map(|_| pool.try_acquire(GROUP).unwrap()).collect();
    for _ in 0..3 {
        std::mem::forget(pool.try_acquire(GROUP).unwrap());
    }
    let admitted_during_fetch = Mutex::new(Vec::new());

    pool.reconcile(GROUP, "trino-1", || async {
        // Gateway counts 5; engine counts its 2, then 1 more admitted.
        admitted_during_fetch
            .lock()
            .unwrap()
            .push(pool.try_acquire(GROUP).unwrap());
        2
    })
    .await;

    assert_eq!(pool.running(GROUP, "trino-1"), Some(3));
}

/// Gateway counts queries engine isn't running (leaked slot): reconcile frees
/// them, wakes waiters.
#[tokio::test]
async fn reconcile_corrects_drift_and_wakes_waiters() {
    let pool = pool(&[("trino-1", 1)]);
    std::mem::forget(pool.try_acquire(GROUP).unwrap());

    let waiter = {
        let pool = Arc::clone(&pool);
        tokio::spawn(async move { pool.acquire_timeout(GROUP, Duration::from_secs(5)).await })
    };
    while pool.queued(GROUP) == 0 {
        tokio::task::yield_now().await;
    }

    pool.reconcile(GROUP, "trino-1", || async { 0 }).await;

    let permit = tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("waiter was not woken by the freed slot")
        .unwrap()
        .unwrap();
    assert_eq!(permit.cluster(), "trino-1");
    assert_eq!(pool.running(GROUP, "trino-1"), Some(1));
}

/// Reconcile lowered count to engine's; permits it accounted for still release.
/// Count stops at 0, no wrap.
#[tokio::test]
async fn release_after_downward_correction_does_not_wrap() {
    let pool = pool(&[("trino-1", 4)]);
    let held: Vec<_> = (0..3).map(|_| pool.try_acquire(GROUP).unwrap()).collect();

    // Engine already finished these; permits drop later.
    pool.reconcile(GROUP, "trino-1", || async { 0 }).await;
    assert_eq!(pool.running(GROUP, "trino-1"), Some(0));

    drop(held);
    assert_eq!(pool.running(GROUP, "trino-1"), Some(0));
    assert!(pool.try_acquire(GROUP).is_ok());
}

/// Two overlapping reconciles of same cluster: one correction, not drift
/// corrected twice.
#[tokio::test]
async fn overlapping_reconciles_apply_one_correction() {
    let pool = pool(&[("trino-1", 10)]);
    let _running: Vec<_> = (0..2).map(|_| pool.try_acquire(GROUP).unwrap()).collect();
    for _ in 0..3 {
        std::mem::forget(pool.try_acquire(GROUP).unwrap());
    }
    // Gateway counts 5; engine runs 2.
    let engine_answers = tokio::sync::Notify::new();

    let slow = pool.reconcile(GROUP, "trino-1", || async {
        engine_answers.notified().await;
        2
    });
    let fast = async {
        pool.reconcile(GROUP, "trino-1", || async { 2 }).await;
        engine_answers.notify_one();
    };
    tokio::join!(slow, fast);

    assert_eq!(pool.running(GROUP, "trino-1"), Some(2));
}

/// Reconcile dropped mid-fetch doesn't block later ones.
#[tokio::test(start_paused = true)]
async fn cancelled_reconcile_does_not_block_the_next_one() {
    let pool = pool(&[("trino-1", 1)]);
    std::mem::forget(pool.try_acquire(GROUP).unwrap());

    let stuck = pool.reconcile(GROUP, "trino-1", std::future::pending::<u64>);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), stuck)
            .await
            .is_err()
    );

    pool.reconcile(GROUP, "trino-1", || async { 0 }).await;
    assert_eq!(pool.running(GROUP, "trino-1"), Some(0));
}

/// Engine reports more than cap: count not pushed past it. Count already above
/// lowered cap: not cut down to it.
#[tokio::test]
async fn reconcile_never_raises_count_above_cap() {
    let pool = pool(&[("trino-1", 4)]);
    pool.reconcile(GROUP, "trino-1", || async { 100 }).await;
    assert_eq!(pool.running(GROUP, "trino-1"), Some(4));
    pool.reconcile(GROUP, "trino-1", || async { 0 }).await;

    let held: Vec<_> = (0..4).map(|_| pool.try_acquire(GROUP).unwrap()).collect();
    pool.set_max_running(GROUP, "trino-1", 2);
    // Engine runs 2 of its own on top of gateway's 4.
    pool.reconcile(GROUP, "trino-1", || async { 6 }).await;
    assert_eq!(pool.running(GROUP, "trino-1"), Some(4));

    drop(held);
    assert_eq!(pool.running(GROUP, "trino-1"), Some(0));
}
