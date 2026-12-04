### Crash recovery

| batch | trials | with torn write | acked records | lost | moved or out of order | torn writes cut exactly | log scanned, median MB | serving again, median ms | longest batch wait, max ms | failed batches |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 20 | 10 | 1,561,595 | 0 | 0 | 10 of 10 | 4.1 | 108 | 209 | 0 |
| 10 | 20 | 10 | 14,751,940 | 0 | 0 | 10 of 10 | 35.0 | 204 | 309 | 0 |
| 100 | 20 | 10 | 120,469,200 | 0 | 0 | 10 of 10 | 98.8 | 366 | 1,213 | 0 |
| all | 60 | 30 | 136,782,735 | 0 | 0 | 30 of 30 | 32.2 | 183 | 1,213 | 0 |

Verdict: every acknowledged record survived every crash.

### Acknowledgement levels: throughput and latency

| fsync every append | acks | batch | runs | records/s (median) | MB/s | p50 ms | p99 ms | errors |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| true | 1 | 1 | 3 | 7,372 | 0.70 | 0.52 | 0.95 | 0 |
| true | 1 | 10 | 3 | 70,778 | 6.75 | 0.54 | 0.95 | 0 |
| true | 1 | 100 | 3 | 525,165 | 50.08 | 0.70 | 1.29 | 0 |
| true | all | 1 | 3 | 2,402 | 0.23 | 1.62 | 2.61 | 0 |
| true | all | 10 | 3 | 24,527 | 2.34 | 1.55 | 2.49 | 0 |
| true | all | 100 | 3 | 198,385 | 18.92 | 1.86 | 3.43 | 0 |
| false | 1 | 1 | 3 | 19,010 | 1.81 | 0.20 | 0.36 | 0 |
| false | 1 | 10 | 3 | 181,154 | 17.28 | 0.21 | 0.36 | 0 |
| false | 1 | 100 | 3 | 975,794 | 93.06 | 0.32 | 0.58 | 0 |
| false | all | 1 | 3 | 7,907 | 0.75 | 0.47 | 0.88 | 0 |
| false | all | 10 | 3 | 76,423 | 7.29 | 0.49 | 0.92 | 0 |
| false | all | 100 | 3 | 520,062 | 49.60 | 0.66 | 1.26 | 0 |

### Acknowledgement levels: acknowledged records lost to leader kills

| acks | runs | leader kills | acked records | lost (total) | lost per run | duplicates | records/s (median) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 3 | 9 | 10,981,930 | 110 | 50 / 50 / 10 | 0 | 60,113 |
| all | 3 | 9 | 3,926,730 | 0 | 0 / 0 / 0 | 100 | 21,607 |

### Partitions: throughput and order

| partitions | runs | records/s (median) | p50 ms | p99 ms | out of order | lost | largest / smallest partition (worst run) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 3 | 33,498 | 2.25 | 4.87 | 0 | 0 | 1.000 |
| 3 | 3 | 78,207 | 0.72 | 3.33 | 0 | 0 | 1.000 |
| 6 | 3 | 123,945 | 0.58 | 1.67 | 0 | 0 | 1.000 |
| 12 | 3 | 120,228 | 0.62 | 1.50 | 0 | 0 | 1.000 |

### Failover time against the session timeout

| session timeout ms | kills | declared dead (median ms) | new leader serving (median ms) | writes back (median ms) | longest batch wait (max ms) | failed batches | lost |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 6 | 1,012 | 1,114 | 1,260 | 1,354 | 0 | 0 |
| 2,000 | 6 | 1,929 | 2,025 | 2,232 | 2,221 | 0 | 0 |
| 3,000 | 6 | 3,052 | 3,107 | 3,278 | 3,375 | 0 | 0 |
| 5,000 | 6 | 5,038 | 5,127 | 5,271 | 5,314 | 0 | 0 |
