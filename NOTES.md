# Notes

Before touching any logic, I switched the crate to edition 2024, ran `cargo fmt` over it, and turned on clippy's pedantic lints in `Cargo.toml` for every target, tests and benches included. I keep `cargo fmt --check` and `cargo clippy --all-targets` clean from here on. I also commit `Cargo.lock`, so my benchmark numbers come from pinned dependency versions.

## Part 1: Incidents

| Incident | Root cause | Reproducing test | Fix |
|----------|------------|------------------|-----|
| INC-1 | | | |
| INC-2 | | | |
| INC-3 | | | |
| INC-4 | | | |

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
