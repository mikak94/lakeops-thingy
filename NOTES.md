# Notes

Before touching any logic, I switched the crate to edition 2024, ran `cargo fmt` over it, and turned on clippy's pedantic lints in `Cargo.toml` for every target, tests and benches included. I keep `cargo fmt --check` and `cargo clippy --all-targets` clean from here on. I also commit `Cargo.lock`, so my benchmark numbers come from pinned dependency versions.

In the same pass I replaced `.unwrap()` on every lock with `.unwrap_or_else(PoisonError::into_inner)`. With `unwrap`, one panic while a lock was held poisoned it, and every later call on the pool panicked too, so the pool stayed unusable until a restart. Recovering is safe here because every critical section is one insert, increment or swap, so a panic can't leave half-written data behind. Since the lock-free rewrite in Part 2, the only lock left is the `Mutex<()>` that serializes `reload`. It guards no data at all, so recovering from poisoning is always safe.

## Part 1: Incidents

| Incident | Root cause | Reproducing test | Fix |
|----------|------------|------------------|-----|
| INC-1 | `try_increment` checks the cap and increments `running` as separate steps, so concurrent admissions overwrite each other | `concurrent_admission_respects_cap_and_returns_to_zero` | Claim the slot with one compare-and-swap |
| INC-2 | `available()` computes `max_running - running`, which underflows once the cap is cut below the running count | `cap_cut_below_running_routes_to_idle_cluster` | Saturate at 0 free slots |
| INC-3 | `try_acquire` claims a slot on one cluster and gives up if it loses the race; ties always go to the same cluster, so concurrent callers herd onto it | `no_busy_while_group_has_free_slots` | Random start for tie-breaks, rescan after a lost claim |
| INC-4 | `Permit` has no `Drop`; only an explicit `release()` gives the slot back, so cancellation, `?` and panics leak it | `permit_released_when_request_future_is_dropped`, plus early-return, panic and plain-drop variants | Release in `Drop`; the permit holds the cluster's state |

All tests are in `tests/incidents.rs`. I wrote each one first and watched it fail on the code as it was, then made the fix.

### INC-1: Cap exceeded, then wedged

**Root cause.** `try_increment` loaded `running`, compared it with the cap, then stored `current + 1`. When two threads both read `n`, both store `n + 1`, and one admission is lost from the count. That has three consequences:

- **Over-admission:** the counter is now lower than the real number of running queries, so the cluster takes more than `max_running`. That's the "cap exceeded" half.
- **Wrap-around:** both permits still decrement on release. The counter drifts below the true count and eventually below zero, where a `u64` wraps to about `u64::MAX`.
- **Wedge:** from then on `current >= max` is always true, so every query to the group gets Busy until the pod restarts. That's the "next morning" half.

**Fix.** I made the check and the increment one compare-and-swap: `try_update(|r| (r < max).then_some(r + 1))`. A caller that loses the race retries against the fresh value, so it only fails when the cluster really is at its cap.

**Test.** In `concurrent_admission_respects_cap_and_returns_to_zero`, 12 threads each do 20k acquire/release cycles against a cap of 4. I check that no more than 4 permits are ever held at once, that `running` comes back to exactly 0, and that the pool still admits afterwards. On the old code the debug build panicked on the subtraction in `available()`, and the release build ended with `running` a few below `u64::MAX`.

### INC-2: Capacity cut

**Root cause.** `available()` computed `max_running - running`. When the cap went from 40 to 10 with 40 queries running, that went negative:

- **Debug build (staging):** the subtraction panicked and took the pod down.
- **Release build (production):** it wrapped to a huge number. The overloaded cluster then looked like the emptiest one in the group, so it was always picked, its `try_increment` always failed, and the group answered Busy while its other clusters sat idle.

The same underflow is also part of INC-1's wedge: once `running` had wrapped, `available()` wrapped too, and that cluster kept winning the selection.

**Fix.** I switched it to `saturating_sub`. A cluster running above its cap has 0 free slots and gets skipped until it drains.

**Test.** In `cap_cut_below_running_routes_to_idle_cluster`, a busy cluster has 40 running and gets cut to 10, while an idle cluster gets raised to 10. The next 10 queries must go to the idle cluster, and the 11th gets Busy because the group really is full now. The busy cluster only takes traffic again once it has drained below its new cap. On the old code the debug build panicked with "attempt to subtract with overflow", and the release build returned Busy on the very first query after the cut.

### INC-3: Busy with free capacity

**Root cause.** `try_acquire` took a snapshot of every cluster's free slots, picked one with `max_by_key`, and tried to claim a slot on it exactly once. Two things made that fail under load:

- **Herding.** `max_by_key` returns the *last* maximum. When loads are equal, which is the common case, every concurrent caller picks the same cluster.
- **No fallback.** Only one caller can win that cluster's last slot. Everyone else got Busy, even with other clusters in the group free. That's what the load test saw: Busy errors while the dashboard showed free slots.

The missing fallback also made INC-2 worse in production: one bad pick was enough for a Busy, even though other clusters were idle.

**Fix.** I rewrote the scan in `try_acquire`:

- It starts from a random cluster, so each caller breaks ties differently.
- It claims with the compare-and-swap `try_increment`.
- If another caller filled the chosen cluster first, it rescans with fresh counts. The full cluster now reads as 0 free and drops out on its own. After one failed claim per cluster it returns Busy, and each of those failures means that cluster really was full at that moment.

I also dropped the copy into a `Candidate` and the lookup back by name; the scan works on the cluster states directly.

**Test.** `no_busy_while_group_has_free_slots` runs 500 rounds. Each round builds a fresh group of 8 clusters with a cap of 1 each, and releases 8 threads together through a barrier, each calling `try_acquire` once. All 8 must be admitted. The old code failed in round 0 or 1 on every run I tried, with 1 to 4 of the 8 callers getting Busy.

### INC-4: Slots never recovered

**Root cause.** The only way to give a slot back was to call `Permit::release()` explicitly. Three common paths skip that call and leak the slot:

- **Early return:** a handler that bails out with `?`.
- **Panic:** a handler that panics.
- **Cancellation:** a request future that gets dropped. That's the Trino outage: clients timed out, the gateway dropped their futures, and the slots leaked. Capacity stayed reduced until a restart.

**Fix.**

- **`Drop` gives the slot back.** I added `impl Drop for Permit`, and `release(self)` now just consumes the permit.
- **The permit holds the cluster's state.** It keeps an `Arc<ClusterState>` instead of the pool plus group and cluster name strings. Releasing takes no lock and no lookup by name, so `Drop` can't panic on a lock. That matters, because a panic inside `Drop` while already unwinding aborts the process.
- **It releases into the cluster that admitted it.** The old `release` looked the cluster up by name again. After a reload that found the new state, which starts at 0, and decremented it: I checked, and a permit taken before a reload and released after it left `running` at `u64::MAX`.

**Tests.** Four tests cover the ways a permit can leave scope without `release()`:

| Test | Scenario |
|---|---|
| `dropped_permit_returns_slot` | plain `drop` |
| `permit_released_on_early_return` | a handler returns early with `?` |
| `permit_released_on_panic` | a handler panics, caught with `catch_unwind` |
| `permit_released_when_request_future_is_dropped` | a client disconnects: `tokio::time::timeout` drops a request future stuck mid-query |

All four failed on the old code. A fifth, `explicit_release_returns_slot_once`, checks that `release()` followed by the drop doesn't give the slot back twice. It passed before too; it's there to guard the new `Drop`.

## Part 2: Performance

Machine (CPU and core count): Apple M3 Pro, 12 cores (6 performance, 6 efficiency).

| Bench | Before | After |
|-------|--------|-------|
| acquire_release/1  | 490 ns | 30.2 ns |
| acquire_release/4  | 1.01 µs | 150 ns |
| acquire_release/16 | 6.17 µs | 0.80 µs |

I ran `cargo bench` on the starter code, with default settings, before changing anything. That is the "Before" column; I put the full output in the appendix at the end. "After" is the same bench, default settings, on the current code.

At 16 threads that's 7.7× the starter's throughput (target: 3×).

**The baseline's multi-thread numbers measure a wedged pool.** After the correctness fixes, the bench looked about 2× *slower* at 4 and 16 threads than the baseline. Benchmarking after each fix put the whole jump on the compare-and-swap in `try_increment`. So I counted results for the bench's own workload, run against the starter code:

| threads | admitted | Busy | `running` afterwards |
|---|---|---|---|
| 1 | 100% | 0% | all 0 |
| 4 | 0.1% | 99.9% | one cluster at `u64::MAX` |
| 16 | 0.0% | 100% | three clusters at about `u64::MAX` |

The race wraps a counter within the first few thousand calls. From then on every call returns Busy after a few reads, and skips the mutex, the `format!`, the permit and the release. Only the single-thread number was a real baseline; the multi-thread ones measured a broken fast path.

Changes, and why each one helps (or didn't):

### Per-cluster atomic admission counter, no allocations in `try_acquire`

**What was slow.** Every admission locked one global `Mutex<HashMap>` and built a `format!("{group}/{name}")` key for it. On top of that, every `try_acquire` call allocated `group.to_string()`, cloned the group's `Vec` of clusters, and incremented and then decremented 8 `Arc` reference counts, one per cluster.

**Change.**

- I moved `admissions` into an `AtomicU64` on each `ClusterState`. It sits next to `running`, which the admitting thread has just written, so incrementing it costs no extra cache miss.
- `try_acquire` now scans the cluster list in place under the read lock, so nothing is copied.
- **Behavior change:** the admissions count carries over reloads that keep the cluster. A removed cluster now reports 0, and one added back starts again from 0. Prometheus treats that as an ordinary counter reset.

**Test.** `admissions_are_exact_under_concurrency_and_survive_reload`: 8 threads make 80,000 admissions. The total must be exact, unchanged by a reload, and the next admission must count. It passed on the old code too; I added it to catch the refactor changing behavior.

**Results.** The "before" and "after" rows used shorter criterion settings: 1 s warm-up and 4 s measurement.

| | 1 thread | 4 threads | 16 threads |
|---|---|---|---|
| starter (multi-thread numbers measure a wedged pool) | 490 ns | 1.01 µs | 6.2 µs |
| before this change, all correctness fixes in | 231 ns | 1.91 µs | 14.8 µs |
| after this change | **32.5 ns** | **0.84 µs** | **6.9 µs** |

- **Single thread:** 15× faster than the starter.
- **Multi-thread:** about where the starter's numbers were, but now every call does a real admission and release instead of failing after a few reads. Against the fixed code it's 2.3× at 4 threads and 2.1× at 16.
- **16 threads** run on 12 cores, so that column is noisy.

**What is still slow.** Every call writes to three pieces of memory that other cores also use, and those writes are what cost time under contention:

- the `RwLock` reader count, shared by the whole pool
- the cluster's `running` counter
- the permit's `Arc` reference count

**Retries are not the cost.** I instrumented the bench workload: 0 rescans in 21M acquires. At 16 threads, 6% of acquires needed one compare-and-swap retry; the mean was 1.07 attempts.

**What didn't help.** Cache-line alignment: I gave each `ClusterState` its own 128-byte cache line. No difference beyond noise, so I didn't keep it.

### Lock-free group map with `arc-swap`

**What was slow.** Multi-thread was still no faster than the starter: 0.84 µs at 4 threads and 6.8 µs at 16. Every `try_acquire` took and released the `RwLock` read lock. Taking a read lock is a write, because it increments and later decrements a reader count. All threads share that count, so its cache line bounced between cores twice per call.

**Change.**

- **The group map is an `ArcSwap<Groups>`.** `load()` records the map's pointer in a slot owned by the calling thread, so a read writes nothing other threads read.
- **`reload`** builds the new map from the current one and swaps it in. A `Mutex` serializes reloads, so as before, two concurrent reloads can't lose each other's clusters.
- **Admissions are never blocked by a reload.** They keep using the old map until the swap.
- **Behavior change.** An admission that loaded the old map just before the swap can still take a slot on a cluster the reload removed, as if it had been admitted just before the reload. Its permit releases into that cluster's state as usual. Kept clusters are the same `ClusterState` in both maps, so their caps still hold. I ran `reload_under_load_respects_cap` 30 times in release; it passed every time.

**A single-thread regression, and the scan rewrite that fixed it.** Just swapping the lock made one thread more than twice as slow, 34 → 77 ns. The load itself wasn't the cause:

- In a microbenchmark, `ArcSwap::load` took 2.7 ns, against 5.5 ns for an uncontended `RwLock` read.
- Calls that only look up the map, such as `running()`, cost the same before and after.

Profiling pointed at the cluster scan.

- **What went wrong.** After the change, the compiler stopped inlining the `max_by_key` chain into `try_acquire` and compiled it as a separate function. `max_by_key` carries its running best as a three-word tuple, and out of line that tuple lives on the stack. Each of the 8 iterations stores it and loads it straight back, so every iteration waits on a memory round trip from the one before.
- **The fix.** I rewrote the scan as a `fold` whose running best is `(free slots, cluster)`. That fits in registers, and one thread is back to 32.5 ns.
- **Also changed.** `split_at` plus `chain` replaces `cycle().skip().take()` for the wrap-around.
- **Tie-breaks.** On a tie, the first cluster scanned now wins instead of the last. From a random start, the two are equivalent.

What didn't help: moving the scan into its own function (still 57 ns), and `split_at` alone (77 → 58 ns).

**Why the `arc-swap` dependency.**

- **The standard library has no cheaper read.** It has no way to read shared, replaceable data without writing to shared memory: `RwLock` and `Mutex` both write on every read.
- **Hand-rolled read-copy-update is the risky alternative.** It needs hazard pointers or epochs to know when the old map can be freed, which is subtle `unsafe` code.
- **`arc-swap` is the standard crate for this pattern.** Its only dependency is the `rustversion` proc macro, which runs at build time, and my code has no `unsafe`.
- **One std-only option I didn't measure:** shard the `RwLock` by thread, with `reload` locking every shard. It's more code, and every call would still write to one shard's cache line.

**Results.** Default `cargo bench` settings, same machine:

| | 1 thread | 4 threads | 16 threads |
|---|---|---|---|
| starter (multi-thread numbers measure a wedged pool) | 490 ns | 1.01 µs | 6.17 µs |
| `RwLock` | 34.0 ns | 0.84 µs | 6.8 µs |
| `ArcSwap`, old scan | 77 ns | 131 ns | 0.75 µs |
| `ArcSwap`, `fold` scan | **32.5 ns** | **98 ns** | **0.83 µs** |

- **4 threads:** 8.5× faster than with the `RwLock`.
- **16 threads:** 8.2× faster than with the `RwLock`, and 7.4× the starter. Against the starter with only the correctness fixes (14.8 µs), it's about 18×.

**What is left on the hot path.** Two writes to the chosen cluster's cache line: the `running` compare-and-swap, which enforces the cap, and the permit's `Arc` reference count. They're in the same allocation, a few dozen bytes apart, so they usually share a line and the reference count adds no extra cache miss. Spread over 8 clusters, they're what remains of the contention.

Selection policy, and why:

`try_acquire` admits to the cluster with the **most free slots** (`max_running − running`, as an absolute number). I break ties at random, and a claim that loses a race leads to a rescan, up to one attempt per cluster.

- **Most free slots, not lowest utilization.** That was already the documented contract ("the candidate with the most free slots wins"), and it sends work where the most absolute headroom is. A cluster with 30 of 100 slots free can absorb more than one with 5 of 10 free, even though the second is less utilized. I didn't want to change routing behavior as part of a bug fix.
- **A full scan rather than power-of-two-choices.** Power-of-two-choices samples two random clusters and takes the less loaded one; it's O(1) and also avoids herding. With groups of about 8 clusters, a full scan is 8 reads of memory other cores rarely write, and it finds the actual least-loaded cluster. I'd switch if groups grew to dozens of clusters.
- **Not round-robin.** It ignores load and caps, so it overloads small clusters and underuses big ones.
- **Rescan after a lost race, bounded by the cluster count.** A failed claim means someone else took that cluster's last slot, so the next scan sees it full and skips it. Stopping after one attempt per cluster means Busy only comes back when every cluster was seen full. Under normal load it never triggers: I counted 0 rescans in 21M bench acquires. It matters near the cap, where `no_busy_while_group_has_free_slots` shows the single-attempt version failing.

Why random tie-breaking. Ties are the common case: idle clusters, equal caps, and in the bench every cluster sits at 0. How a tie is broken decides whether concurrent callers spread out or pile onto one cluster.

| Option | Problem |
|---|---|
| Deterministic, e.g. first or last cluster (the original) | every caller herds onto the same cluster: compare-and-swap contention, and false Busy near the cap |
| Round-robin through a shared `AtomicUsize` | spreads callers, but adds a contended write to one shared cache line on every acquire |
| Round-robin through a per-thread counter | no shared state, but threads that start together move in lockstep and collide; seeding each one differently is just randomness by another name |
| **A random start from a per-thread RNG** | no shared state, and threads make uncorrelated choices |

With random starts, only 6% of acquires at 16 threads needed a compare-and-swap retry.

Why the `rand` dependency. My first version was a hand-rolled xorshift generator seeded from `std::hash::RandomState`. It had no dependency, but it read as magic. `rand::random_range(0..n)` says what it does.

- **What it costs:** the `rand` crate, plus `rand_core`, `chacha20`, `getrandom`, `cfg-if` and `libc`.
- **Why it's cheap at runtime:** `ThreadRng` is per-thread, so the hot path touches no shared state. A complete admission, RNG included, takes about 30 ns on one thread.
- **What I'm aware of:** `ThreadRng` is a cryptographically secure generator, more than tie-breaking needs. If it ever showed up in a profile, `fastrand` or a per-thread `SmallRng` would be drop-in replacements. I picked `rand` because it's the ecosystem default and familiar to reviewers.

## Part 3: Waiting for a slot

**Waiters.** Each group has a `Waiters` struct: a `tokio::sync::Notify` plus a `queued` counter. Every `ClusterState` holds an `Arc` to its group's `Waiters`, so `Permit::drop` can wake a waiter without any lookup. A reload keeps a surviving group's `Waiters`, so callers already waiting stay attached.

**`acquire_timeout`:**

1. It tries `try_acquire` first, so a free slot or an unknown group returns at once.
2. Otherwise it counts itself as queued. A guard holds that count, so a dropped future leaves the queue.
3. Then it loops: register for a wake-up with `Notified::enable()`, re-check for a slot, and wait with `timeout_at` until a fixed deadline.

Registering before re-checking means a slot freed between the check and the `await` still wakes the caller.

**What wakes waiters:**

- **A release** wakes one waiter with `notify_one`, so a single freed slot doesn't wake the whole queue.
- **`set_max_running` and `reload`** wake every waiter with `notify_waiters`, because capacity may have grown.
- **A group removed by a reload:** its waiters wake and get `UnknownGroup` instead of waiting out their timeout.

**No `Notify` on the hot path when nobody waits.** A release only touches `Notify` when `queued > 0`. Calling it every time would be a write to memory shared by the whole group on every release.

The race to close is a release that misses a waiter who is just arriving. I closed it with a `SeqCst` fence on each side:

- the release decrements `running`, issues the fence, then reads `queued`
- the waiter increments `queued`, issues the fence, then reads `running`

The fences guarantee that at least one side sees the other's write: either the waiter finds the freed slot, or the release sees the waiter and notifies.

**Not strictly first-come, first-served.** A plain `try_acquire` can take a freed slot before the woken waiter does. The waiter then goes back to waiting, with its deadline unchanged. Strict ordering would force every `try_acquire` to check the queue first.

**Tests.** `tests/waiting.rs` came with the exercise, and it checks each requirement:

| Test | Checks |
|---|---|
| `free_slot_is_returned_immediately` | a free slot is returned without waiting |
| `unknown_group_fails_without_waiting` | an unknown group fails at once |
| `waiter_gets_the_slot_when_it_is_released` | a waiter is woken promptly (under 100 ms) when a slot is released, and leaves the queue |
| `waiter_times_out` | the call returns `Timeout` after its wait, not much later |
| `cancelled_waiter_leaves_the_queue` | aborting a waiting task drops it from `queued` |
| `no_lost_wakeups_under_load` | 200 callers share 2 slots on 8 worker threads; a lost wakeup would show up as a `Timeout` |

A lost wakeup would be a rare race, so I ran `tests/waiting.rs` 50 times in release and the whole suite 20 times in debug. None failed.

**What it cost on the bench.** The bench never waits, yet it got slower: 92 → 212 ns at 4 threads. It wasn't the fence or the wake-up check; removing either (just to measure) changed nothing. It was layout: the extra `waiters` pointer grew `ClusterState`, so the clusters' hot counters started sharing cache lines. I aligned `ClusterState` to 128 bytes, which brought it to 145 ns at 4 threads and 0.72 µs at 16. 128 is the M3's cache line, and also the pair of 64-byte lines x86's prefetcher pulls together, so it should carry over; I only measured on the M3.

**Known gap.** If a reload removes a group and adds it back while callers are waiting, those waiters stay attached to the old group's `Waiters`. They only get `UnknownGroup` if they happen to re-check while the group is gone; otherwise they time out instead of being woken by the new group's releases.

## Part 4: Global admission across 6 pods

**Design: per-pod grants.** I'd split each cluster's cap into grants, one per pod, kept in etcd.

- Each grant is a key attached to its pod's etcd lease. A transaction keeps a cluster's grants summing to at most `max_running`.
- A background task in each pod applies the pod's grant as its local `max_running` through `set_max_running`. Admission code doesn't change: a shrunk grant reads as 0 free slots, and a grown one wakes waiters.
- A pod asks for more when `running` nears its grant, and hands back unused slots after about a second idle.
- Under contention, every pod is guaranteed at least `max_running / live pods`.

**Hot-path cost: none.** `try_acquire` stays a local compare-and-swap.

- Grant changes are batched per cluster, about every 100 ms, off the hot path.
- A pod that runs out returns Busy, or `acquire_timeout` waits the 1–5 ms for a larger grant.
- The real cost is capacity: slots granted to an idle pod can't be used elsewhere until it returns them.

**A pod dies holding slots.** Its lease expires after the TTL, say 10 s, and etcd deletes its grants. Its queries may still be running on the engine. So the allocator also checks the engine's own count, applied as a delta like `reconcile`, and treats queries no live pod accounts for as using slots.

**The network partitions.** A pod that can't reach etcd stops admitting once `last keep-alive + TTL − margin` has passed on its own monotonic clock. That is before etcd can reassign its grant, so two pods never admit against the same slots. If no pod can reach etcd, every grant lapses and the gateway rejects queries: it fails closed. An operator can then switch every pod to a static `max_running / pods` split.

**Deliberately not built:**

- A central counter updated per query: it adds a network round trip and a single point of failure to every query.
- Redis for the grants: a Lua script can check the sum, but Redis replicates asynchronously, so a failover can lose a grant and hand the same slots to a second pod.
- My own consensus: etcd's leases and transactions provide it.
- Global least-loaded routing, and global first-come, first-served ordering for waiters.
- Automatic fail-open when etcd is down. Pods would disagree about whether it is down, which is exactly when the cap would break.

## Bonus: INC-5 and INC-6

### INC-5: Reconcile makes the counters less accurate

**Root cause.** `reconcile` awaited the slow fetch from the engine, then *stored* the answer as the new count. Every admission and release during the fetch got overwritten:

- **Admissions lost:** a query admitted during the fetch is still running, but the stored value doesn't count it, so the cluster can take one more than its cap.
- **Releases lost:** a query that finished during the fetch is counted again, so its slot is held until the next reconcile.

Under load, many queries come and go during every fetch, so the correction made the counter worse. Overwriting also broke it a second way. When the engine reports fewer queries than the gateway, because some finished on the engine before their permits dropped, the count is set lower, those permits then release, and the count goes below zero and wraps. That wedges the cluster like INC-1.

**Fix.**

- **Delta instead of overwrite.** `reconcile` reads `running` just before the fetch. Afterwards it applies `engine − before` to the *current* count, in one atomic update, so every change made in the meantime is kept.
- **`decrement` stops at 0.** A downward correction leaves outstanding permits that will still release, so `decrement` is now a compare-and-swap with `checked_sub` instead of `fetch_sub`.
- **Never above the cap.** An engine can report more queries than `max_running`, for example ones from other clients. A correction never raises `running` past the cap, so such a cluster just reads as full. A count already above the cap, because the cap was lowered, isn't cut down to it either; its permits drain it as usual. That's one `min(max(cap, r))` in the same atomic update.
- **Waiters are woken** when a correction lowers the count, since that frees slots.
- **One reconcile per cluster at a time.** With deltas, two overlapping reconciles would each apply the same correction and count the drift twice. A per-cluster flag makes an overlapping call return without fetching. A guard clears the flag on drop, so a cancelled reconcile doesn't block the next one.
- **Unknown clusters.** Nothing is fetched for a cluster that isn't in the current config. Before, the slow fetch ran and its answer was thrown away.

**What I assume about `fetch`.** The engine's answer is its count at the moment `fetch` is called; I wrote that into the doc comment. Under that contract the delta is exact. If an engine counts later during the fetch, the result is off by the traffic between those two points, but that error doesn't build up, because the next reconcile measures against the engine again.

I also tried the opposite assumption, that the engine counts at some unknown point during the fetch. That version tracked admissions and releases during the fetch and applied only the part of the correction that held for every possible point. It never overshoots, but it under-corrects in the ordinary case. Say the gateway counts 5, of which 3 are real queries and 2 are leaked slots; during the fetch 2 queries are admitted and 1 finishes; the engine says 3. The delta gives 4, which is right. The cautious version gave 5, because it couldn't rule out that the engine counted late. It also needed a `releases` counter on the release path. I went back to the delta.

**Guarantee.** Given the engine's count at the moment `fetch` is called, the result is exact. It stays within `0 ..= max(max_running, current count)`, and every admission and release made during the fetch is kept.

**Tests.**

| Test | Checks | On the old code |
|---|---|---|
| `reconcile_keeps_admissions_made_during_fetch` | 5 held, 2 admitted during the fetch, engine says 5 → 7 | 5 |
| `reconcile_keeps_releases_made_during_fetch` | 5 held, 2 finish during the fetch, engine says 5 → 3 | 5 |
| `reconcile_frees_leaked_slots_despite_admissions_during_fetch` | 3 leaked slots, 1 admitted during the fetch, engine says 2 → 3 | 2 |
| `reconcile_corrects_drift_and_wakes_waiters` | a leaked slot is freed and a waiting caller gets it within 1 s | the waiter was never woken |
| `release_after_downward_correction_does_not_wrap` | correct down to 0, then 3 permits release → still 0 | `u64::MAX − 2` |
| `reconcile_never_raises_count_above_cap` | engine says 100 with a cap of 4 → 4; 4 held, cap lowered to 2, engine says 6 → stays 4 | 100 |
| `overlapping_reconciles_apply_one_correction` | two overlapping reconciles correct the drift once | passed |
| `cancelled_reconcile_does_not_block_the_next_one` | a reconcile dropped mid-fetch doesn't block the next | passed |

The last two passed on the old code, because overwriting can't double-count; they guard the new design. To check they'd catch a broken guard, I broke it both ways in a throwaway copy. With no guard, the overlap test saw the count drop to 0 instead of 2. With a guard that's never cleared, the next reconcile was blocked and the count stayed at 1.

**Bench.** The compare-and-swap in `decrement` costs a little under contention: 145 → 150 ns at 4 threads, and 16 threads went from about 0.72 to 0.80 µs, inside that column's noise. One thread is unchanged at 30 ns.

### INC-6: Caps exceeded and counts reset during reloads

**Root cause.** `reload` built a fresh `ClusterState` for every cluster, so every surviving cluster's `running` went back to 0. The cluster then accepted a full cap's worth of new queries on top of the ones already running, so it briefly ran above its cap, and the dashboards showed the count reset to zero. On top of that, the old permits released into the new state by name, which decremented 0 and wrapped. That second part is already gone, because permits now release into the state that admitted them.

**Fix.** `build_groups(config, &current)` now builds the new map from the current one:

- **Kept clusters.** A cluster that is in both the old and the new config, matched by (group, name), keeps its `Arc<ClusterState>` and with it its count. It takes the new `max_running` from the config.
- **New clusters** start empty.
- **Removed clusters** drop out of the map. Their in-flight permits keep the old state alive and release into it.
- **Locking.** I hold the write lock while the new map is built, so two concurrent reloads can't both start from the same old map and lose each other's new clusters. Reloads are rare, and building the map is a handful of small allocations.

**Guarantee.** A reload never resets the count of a cluster it keeps, so the cap holds across it, and every permit releases exactly once into the state that admitted it.

**Tests.** All four failed on the old code.

| Test | Checks | On the old code |
|---|---|---|
| `reload_keeps_running_count_of_surviving_clusters` | a full cluster stays full across a reload and drains to 0 afterwards | count reset to 0 |
| `reload_applies_new_cap_to_surviving_cluster` | raising the cap from 2 to 3 admits exactly one more query | count reset to 0 |
| `reload_adds_and_removes_clusters` | a removed cluster reads `None`; an added one takes traffic; a kept one stays full; old permits release cleanly | kept cluster reset to 0 |
| `reload_under_load_respects_cap` | 8 threads admit while another thread reloads non-stop | 5 permits held against a cap of 1 |

**Known gap.** If a cluster is removed and added back while its old permits are still in flight, it comes back with a fresh state, and its count is too low until those permits finish. Fixing that would mean keeping removed states as `Weak` references and reusing one that is still alive. I left it out: removing and re-adding a cluster within a single query's lifetime is rare.

## Before shipping, I would still want

- **A [`loom`](https://github.com/tokio-rs/loom) model** of the wake-up path and of `reconcile`. So far the lost-wakeup race and the reconcile guard are covered by stress runs and targeted tests, not by exploring every interleaving.
- **Engine-by-engine check of the `fetch` contract.** `reconcile` assumes the engine's count is taken when `fetch` is called. I'd confirm what Trino and StarRocks actually report, and when.
- **Clusters removed and re-added while permits are in flight** reusing their old state, via `Weak` references, so the count isn't too low until those permits finish.
- **Groups removed and re-added while callers wait** waking those waiters, instead of leaving them on the old group's `Waiters` until they time out.
- **Benchmarks on the production hardware.** I only measured on the M3; the 128-byte alignment should carry over to x86, but I haven't checked.

## Appendix: my baseline `cargo bench` output

The 4- and 16-thread numbers measure a pool that wedged early in the run; see Part 2.

```
acquire_release/1       time:   [485.86 ns 489.55 ns 493.17 ns]
                        thrpt:  [2.0277 Melem/s 2.0427 Melem/s 2.0582 Melem/s]
acquire_release/4       time:   [1.0034 µs 1.0086 µs 1.0144 µs]
                        thrpt:  [3.9431 Melem/s 3.9657 Melem/s 3.9865 Melem/s]
acquire_release/16      time:   [6.1057 µs 6.1684 µs 6.2228 µs]
                        thrpt:  [2.5712 Melem/s 2.5939 Melem/s 2.6205 Melem/s]
```
