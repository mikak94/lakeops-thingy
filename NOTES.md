# Notes

Before touching any logic, I switched the crate to edition 2024, ran `cargo fmt` over it, and turned on clippy's pedantic lints in `Cargo.toml` for every target, tests and benches included. I keep `cargo fmt --check` and `cargo clippy --all-targets` clean from here on. I also commit `Cargo.lock`, so my benchmark numbers come from pinned dependency versions.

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
| acquire_release/1  | 490 ns | |
| acquire_release/4  | 1.01 µs | |
| acquire_release/16 | 6.17 µs | |

I ran `cargo bench` on the starter code, with default settings, before changing anything. That is the "Before" column; I put the full output in the appendix at the end.

Changes, and why each one helps (or didn't):

-

Selection policy, and why:

`try_acquire` admits to the cluster with the **most free slots** (`max_running − running`, as an absolute number). I break ties at random, and a claim that loses a race leads to a rescan, up to one attempt per cluster.

- **Most free slots, not lowest utilization.** That was already the documented contract ("the candidate with the most free slots wins"), and it sends work where the most absolute headroom is. A cluster with 30 of 100 slots free can absorb more than one with 5 of 10 free, even though the second is less utilized. I didn't want to change routing behavior as part of a bug fix.
- **A full scan rather than power-of-two-choices.** Power-of-two-choices samples two random clusters and takes the less loaded one; it's O(1) and also avoids herding. With groups of about 8 clusters, a full scan is 8 reads of memory other cores rarely write, and it finds the actual least-loaded cluster. I'd switch if groups grew to dozens of clusters.
- **Not round-robin.** It ignores load and caps, so it overloads small clusters and underuses big ones.
- **Rescan after a lost race, bounded by the cluster count.** A failed claim means someone else took that cluster's last slot, so the next scan sees it full and skips it. Stopping after one attempt per cluster means Busy only comes back when every cluster was seen full.

Why random tie-breaking. Ties are the common case: idle clusters, equal caps, and in the bench every cluster sits at 0. How a tie is broken decides whether concurrent callers spread out or pile onto one cluster.

| Option | Problem |
|---|---|
| Deterministic, e.g. first or last cluster (the original) | every caller herds onto the same cluster: compare-and-swap contention, and false Busy near the cap |
| Round-robin through a shared `AtomicUsize` | spreads callers, but adds a contended write to one shared cache line on every acquire |
| Round-robin through a per-thread counter | no shared state, but threads that start together move in lockstep and collide; seeding each one differently is just randomness by another name |
| **A random start from a per-thread RNG** | no shared state, and threads make uncorrelated choices |

Why the `rand` dependency. My first version was a hand-rolled xorshift generator seeded from `std::hash::RandomState`. It had no dependency, but it read as magic. `rand::random_range(0..n)` says what it does.

- **What it costs:** the `rand` crate, plus `rand_core`, `getrandom` and `cpufeatures`.
- **Why it's cheap at runtime:** `ThreadRng` is per-thread, so the hot path touches no shared state.
- **What I'm aware of:** `ThreadRng` is a cryptographically secure generator, more than tie-breaking needs. If it ever showed up in a profile, `fastrand` or a per-thread `SmallRng` would be drop-in replacements. I picked `rand` because it's the ecosystem default and familiar to reviewers.

## Part 3: Waiting for a slot

## Part 4: Global admission across 6 pods

## Bonus: INC-5 and INC-6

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

-

## Appendix: my baseline `cargo bench` output

```
acquire_release/1       time:   [485.86 ns 489.55 ns 493.17 ns]
                        thrpt:  [2.0277 Melem/s 2.0427 Melem/s 2.0582 Melem/s]
acquire_release/4       time:   [1.0034 µs 1.0086 µs 1.0144 µs]
                        thrpt:  [3.9431 Melem/s 3.9657 Melem/s 3.9865 Melem/s]
acquire_release/16      time:   [6.1057 µs 6.1684 µs 6.2228 µs]
                        thrpt:  [2.5712 Melem/s 2.5939 Melem/s 2.6205 Melem/s]
```
