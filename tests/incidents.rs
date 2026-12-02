use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;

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
