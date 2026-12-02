# Notes

Before touching any logic, I switched the crate to edition 2024, ran `cargo fmt` over it, and turned on clippy's pedantic lints in `Cargo.toml` for every target, tests and benches included. I keep `cargo fmt --check` and `cargo clippy --all-targets` clean from here on. I also commit `Cargo.lock`, so my benchmark numbers come from pinned dependency versions.

## Part 1: Incidents

| Incident | Root cause | Reproducing test | Fix |
|----------|------------|------------------|-----|
| INC-1 | `try_increment` checks the cap and increments `running` as separate steps, so concurrent admissions overwrite each other | `concurrent_admission_respects_cap_and_returns_to_zero` | Claim the slot with one compare-and-swap |
| INC-2 | | | |
| INC-3 | | | |
| INC-4 | | | |

All tests are in `tests/incidents.rs`. I wrote each one first and watched it fail on the code as it was, then made the fix.

### INC-1: Cap exceeded, then wedged

**Root cause.** `try_increment` loaded `running`, compared it with the cap, then stored `current + 1`. When two threads both read `n`, both store `n + 1`, and one admission is lost from the count. That has three consequences:

- **Over-admission:** the counter is now lower than the real number of running queries, so the cluster takes more than `max_running`. That's the "cap exceeded" half.
- **Wrap-around:** both permits still decrement on release. The counter drifts below the true count and eventually below zero, where a `u64` wraps to about `u64::MAX`.
- **Wedge:** from then on `current >= max` is always true, so every query to the group gets Busy until the pod restarts. That's the "next morning" half.

**Fix.** I made the check and the increment one compare-and-swap: `try_update(|r| (r < max).then_some(r + 1))`. A caller that loses the race retries against the fresh value, so it only fails when the cluster really is at its cap.

**Test.** In `concurrent_admission_respects_cap_and_returns_to_zero`, 12 threads each do 20k acquire/release cycles against a cap of 4. I check that no more than 4 permits are ever held at once, that `running` comes back to exactly 0, and that the pool still admits afterwards. On the old code the debug build panicked on the subtraction in `available()`, and the release build ended with `running` a few below `u64::MAX`.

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

## Part 3: Waiting for a slot

## Part 4: Global admission across 6 pods

## Bonus: INC-5 and INC-6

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
