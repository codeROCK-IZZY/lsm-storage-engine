# Evaluation results

Machine: windows/amd64, 16 CPUs, Go go1.27.5

## Crash safety

| Configuration | Failed trials | Trials losing acknowledged writes (keys) | Values never written | Torn batches | Database won't open |
|---|---|---|---|---|---|
| all safety measures | 0 / 500 | 0 (0) | 0 | 0 | 0 |
| log not fsynced (SyncNever) | 354 / 500 | 354 (8759) | 0 | 0 | 0 |
| no checksums | 0 / 500 | 0 (0) | 0 | 0 | 0 |
| manifest overwritten in place | 15 / 500 | 0 (0) | 0 | 0 | 15 |
| new tables not fsynced | 475 / 500 | 0 (0) | 0 | 0 | 475 |
| directory not fsynced | 499 / 500 | 499 (62641) | 0 | 5 | 0 |

## Bit rot (one flipped bit in one table file)

| Configuration | Harmless | Detected (error returned) | Silent wrong answer |
|---|---|---|---|
| all safety measures | 0 | 500 | 0 |
| no checksums | 72 | 17 | 411 |

## Bloom filters

| Filter | Tables | Block reads per missing-key lookup | us | Block reads per present-key lookup | us | False positive rate |
|---|---|---|---|---|---|---|
| no bloom filter | 22 | 21.99 | 572.3 | 11.47 | 342.1 | 0.0000 |
| 5 bits per key | 22 | 1.99 | 51.9 | 1.97 | 79.1 | 0.0907 |
| 10 bits per key | 22 | 0.18 | 12.6 | 1.09 | 28.1 | 0.0081 |
| 16 bits per key | 22 | 0.01 | 4.8 | 1.00 | 28.1 | 0.0005 |

## Compaction

| Configuration | Write amplification | Space amplification | Tables probed per get | Block reads per get | us per get | Block reads per 100-key scan | us per scan | Tables |
|---|---|---|---|---|---|---|---|---|
| leveled compaction | 3.26 | 1.86 | 1.65 | 0.85 | 38.2 | 13.5 | 545 | 13 |
| no compaction (flush only) | 1.96 | 9.28 | 4.69 | 0.88 | 35.4 | 74.1 | 2748 | 49 |

## Group commit (log fsynced before each write returns)

| Mode | Writers | Writes per second | Writes per fsync |
|---|---|---|---|
| fsync per write | 1 | 998 | 1.0 |
| fsync per write | 4 | 900 | 1.0 |
| fsync per write | 16 | 936 | 1.0 |
| fsync per write | 64 | 838 | 1.0 |
| group commit | 1 | 849 | 1.0 |
| group commit | 4 | 1489 | 2.5 |
| group commit | 16 | 4620 | 9.2 |
| group commit | 64 | 12074 | 33.9 |
| no fsync (SyncNever) | 1 | 24107 | 0.0 |
| no fsync (SyncNever) | 4 | 23990 | 0.0 |
| no fsync (SyncNever) | 16 | 24126 | 0.0 |
| no fsync (SyncNever) | 64 | 24158 | 0.0 |
