### E1: crash recovery

| trials | kill -9 only | + torn write | acked records (total) | lost | torn writes cut exactly | serving again, median ms | longest batch wait, max ms | failed batches |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 20 | 10 | 10 | 16,264,650 | 0 | 10 of 10 | 174 | 1,165 | 0 |

Verdict: every acknowledged record survived every crash.

### E3a: throughput and latency by acks level and batch size

| acks | batch | runs | records/s (median) | MB/s | p50 ms | p99 ms | errors |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 1 | 3 | 7,550 | 0.72 | 0.51 | 0.83 | 0 |
| 0 | 10 | 3 | 72,328 | 6.90 | 0.53 | 0.84 | 0 |
| 0 | 100 | 3 | 545,708 | 52.04 | 0.69 | 1.10 | 0 |
| 1 | 1 | 3 | 7,500 | 0.71 | 0.52 | 0.83 | 0 |
| 1 | 10 | 3 | 72,104 | 6.88 | 0.54 | 0.85 | 0 |
| 1 | 100 | 3 | 541,664 | 51.66 | 0.69 | 1.12 | 0 |
| all | 1 | 3 | 2,487 | 0.24 | 1.56 | 2.16 | 0 |
| all | 10 | 3 | 24,934 | 2.38 | 1.52 | 2.20 | 0 |
| all | 100 | 3 | 198,810 | 18.96 | 1.85 | 2.77 | 0 |

### E3b: acknowledged records lost to leader kills

| acks | runs | leader kills | acked records | lost (total) | lost per run | duplicates | records/s (median) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 3 | 9 | 10,981,930 | 110 | 50 / 50 / 10 | 0 | 60,113 |
| all | 3 | 9 | 3,926,730 | 0 | 0 / 0 / 0 | 100 | 21,607 |

### E4: failover time against the session timeout

| session timeout ms | kills | declared dead (median ms) | new leader serving (median ms) | writes back (median ms) | longest batch wait (max ms) | failed batches | lost |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 6 | 1,012 | 1,114 | 1,260 | 1,354 | 0 | 0 |
| 2,000 | 6 | 1,929 | 2,025 | 2,232 | 2,221 | 0 | 0 |
| 3,000 | 6 | 3,052 | 3,107 | 3,278 | 3,375 | 0 | 0 |
| 5,000 | 6 | 5,038 | 5,127 | 5,271 | 5,314 | 0 | 0 |
