# PBM-1880 resync memory comparison

This benchmark measures how much Go heap PBM uses to rediscover a large point-in-time recovery (PITR) timeline. The three revisions are ancestors of this benchmark branch.

| Label | Implementation | Git commit |
| --- | --- | --- |
| base | Upstream dev at rebase | b03b438b7d7cf464e765c957f80a596ac5b311ff |
| patch | Reuse listed sizes through a per-object map | ae911bbc52db48bad95f88bb4693fb9797c443b4 |
| optimized | Read ordinary PITR sizes directly and index potential split files | 99ef3e4cdf9e029f1eeb906e5afe52378a1197a7 |

## Reproduce

Use Git, tar, Python 3.9 or later, and Go 1.27.5 on macOS or Linux. Use a full clone so Git can export each commit. The Go dependencies are vendored. No storage credentials, MongoDB, or Docker are required.

```sh
git clone --single-branch --branch PBM-1880-memory-benchmarks https://github.com/atlassian-forks/percona-backup-mongodb.git
cd percona-backup-mongodb
python3 benchmarks/PBM-1880/run.py ./pbm-1880-run
```

Choose a new output directory for each run. The runner builds two binaries per revision from temporary Git archives and prints medians in MiB. It writes individual observations to results.txt and root-results.txt in the output directory. Compare these with the original [PITR observations](results.txt) and [root listing observations](root-results.txt).

Each space-delimited row contains the revision label, number of objects, mode, sampled peak heap increase in bytes, cumulative allocated bytes, and backend FileStat call count. Each group has three independent processes. The runner checks the number of returned records and backend stat calls.

## Workload and measurement

[run.py](run.py) extracts the PITR loop and listing helpers from each pinned revision into [main.go.tmpl](main.go.tmpl). Errors abort the run. The real storage middleware and oplog parser operate on an in-memory storage fixture. The generator creates five-minute chunks across ten replica sets starting at 2025-01-01 UTC. Each object reports 1 MiB with a 1 GiB split threshold.

- The PITR run measures listing, processing file sizes, parsing paths and building MongoDB documents for 10,000, 100,000 and 1,000,000 unsplit chunks. It stops before database insertion.
- In listed mode, sizes are available for reuse. In fallback mode every entry requires a live stat, simulating the decision made for SSE-C. The base implementation always performs live stats, so its listed row also serves as the fallback baseline. Each live lookup of an unsplit file calls the fixture twice through the split middleware.
- The root run lists 1,000,000 PITR objects with no backup metadata and keeps the returned storage view alive. It isolates the cost of indexing unrelated PITR entries during backup discovery.

The original measurements used Go 1.27.5 on macOS ARM64 with GOMAXPROCS=4, GOGC=100 and GOMEMLIMIT=off. The runner generates names before forcing GC and measuring the baseline. It samples Go heap object bytes every millisecond and includes the final HeapAlloc reading. Total allocation is the change in TotalAlloc. Sampling can miss short peaks, and garbage collection timing affects the results. These measures exclude fixture setup, cloud SDK behavior, network latency and database writes. They do not measure process RSS or validate encryption keys.

## Original medians at one million objects

| Phase and mode | Base | Patch | Optimized |
| --- | ---: | ---: | ---: |
| PITR listed peak MiB | 284.04 | 440.44 | 280.79 |
| PITR listed allocated MiB | 701.57 | 838.83 | 427.29 |
| PITR listed stat calls | 2,000,000 | 0 | 0 |
| PITR fallback peak MiB | 284.04 | 400.04 | 297.44 |
| PITR fallback allocated MiB | 701.57 | 777.95 | 518.85 |
| PITR fallback stat calls | 2,000,000 | 2,000,000 | 2,000,000 |
| Root listing peak MiB | 22.93 | 83.89 | 30.56 |

The original run used Go source overlays for the older revisions. The published runner exports complete commits instead, so it can run independently of the current checkout.

A second run with this runner produced median peak heap increases of 281.54, 443.69 and 280.97 MiB respectively for one million chunks in listed mode. The raw [PITR rerun](reproduction/results.txt) and [root rerun](reproduction/root-results.txt) use the same format.
