# Local physical PITR replay benchmark

Requires Git, Bash, Python 3, Go 1.27.1 or newer, and Docker on arm64 or amd64. Allow at least 4.1 GiB free inside Docker for the smoke test or 8 GiB for the full sweep. The default image is PSMDB 8.0.4-1, pinned to a multi-platform digest in the runner.

## Quick start

```sh
git clone -b qmoon/pbm-physical-pitr-benchmark https://github.com/atlassian-forks/percona-backup-mongodb.git
cd percona-backup-mongodb
./dev/physical-pitr-benchmark/run.sh
```

This runs 1,000 entries through both engines. The runner uses PBM 2.17.0 as the custom baseline and checks out native commit `5f11b0192fae415a412de28651108d2eca04f0dc` in a temporary clone. The native checkout and test binaries are cleaned up after each run. The printed artifacts directory contains the results and environment details.

For the four-size sweep or the single-collection comparison:

```sh
ENTRY_COUNTS='1000 10000 100000 1000000' ./dev/physical-pitr-benchmark/run.sh
COLLECTIONS=1 ENTRY_COUNTS=100000 ./dev/physical-pitr-benchmark/run.sh
```

Set `GO` to override the Go executable or `IMAGE` to test a different image. For local development, pass an existing native checkout as the optional argument.

A disposable container generates one real physical snapshot with `$backupCursor` and an uncompressed BSON oplog slice per count. The source server disables transactional grouping of vectored inserts. The generator verifies the exact count of individual insert entries and divides them across 32 pre-created collections. Distinct document IDs and interleaved collection batches let native recovery distribute work among writers. The small snapshot and repeated payload keep the benchmark focused on replay. `COLLECTIONS` and `TRIALS` can override the collection and repeat counts.

Go overlays call PBM's existing `patchSysData` and the experimental checkout's `patchNativePITR`. Each attempt gets a fresh copy of the same snapshot and sees the same oplog and cutoff. The two engines run serially in a fixed order. The fixture generator and both restore engines use a 1 GiB WiredTiger cache to fit the largest run in the local Docker VM. The snapshot and oplog are generated locally and removed after each size. The runner retains timings, MongoDB logs, cutoff, oplog size and SHA-256, and build identities in the printed temporary artifacts directory.

Each size produces a `results.tsv` with two timers.

- `apply_ms` measures PBM's `OplogRestore.Apply` call for custom replay, including BSON reading and its per-operation database calls. For native replay it measures the MongoDB recovery log interval from the start of oplog application through the completion entry for the exact operation count. Both exclude server startup and shutdown. Native staging happens before its apply timer begins.
- `patch_ms` measures the complete local patch from preparation through replica-set configuration reset. It includes staging, recovery, and server restarts. Fixture generation, snapshot copying, and post-restore document count checks are outside the timer. The raw log also records staging and recovery phase durations, which include server startup and shutdown.

This is a favorable case for native concurrency on a single-member replica set. Sharded restores, compressed PITR archives, production document distributions, transactions, and backup download time require separate benchmarks.

## Development results

One successful run per engine and size on PSMDB 8.0.4-1, built with Go 1.27.2 and run on an arm64 Docker VM with 14 CPUs and about 16 GiB RAM. These measurements predate the handoff commits. Timings are in seconds. Native staging includes server startup and shutdown. Patch timings are recorded in the raw `results.tsv` and `run.log` files.

| Oplog entries | Custom apply | Native apply | Native staging |
| ---: | ---: | ---: | ---: |
| 1,000 | 0.110 | 0.021 | 2.555 |
| 10,000 | 0.929 | 0.038 | 2.642 |
| 100,000 | 12.955 | 0.273 | 3.401 |
| 1,000,000 | 93.636 | 2.668 | 11.299 |

At 100,000 entries in one collection, custom apply took **9.295 s**, native apply **0.240 s**, and native staging **3.417 s**. Both engines passed the document count check. The inserts used distinct document IDs.
