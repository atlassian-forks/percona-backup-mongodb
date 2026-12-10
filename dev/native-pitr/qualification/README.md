# Multi-member native physical PITR qualification

This optional repository test uses actual PBM CLI commands, agents, physical backup cursors and PITR archives. It creates a dedicated CSRS and two data shards, each with three voting, data-bearing members, plus a mongos. All processes live in one disposable Docker container; no host ports are published.

## Run

Requires Docker, Python 3 and Go 1.27.1 or newer. Use a Go executable matching the host architecture and a PSMDB image matching `GOARCH` (default `arm64`). The default image is `perconalab/percona-server-mongodb:8.0.4-multi`.

```sh
GO=/path/to/go make test-native-pitr-qualification
```

The repository entry point runs `baseline` and `recovery-crash` sequentially, with separate artifact directories. Run one case explicitly while diagnosing a failure:

```sh
GO=/path/to/go OUT=/tmp/native-pitr-baseline \
  e2e-tests/run-native-pitr-qualification --case baseline
GO=/path/to/go OUT=/tmp/native-pitr-crash \
  e2e-tests/run-native-pitr-qualification --case recovery-crash
python3 -B -m unittest discover -s dev/native-pitr/qualification -p 'test_*.py' -v
```

`GO`, `GOARCH`, `IMAGE`, `OUT` and `CONTAINER` are configurable. Container names must retain the `pbm-native-qualification` prefix. The runner removes only a container it successfully created; a conflicting existing name is an error. Logs and results are written outside the source tree by default. The Linux fixture binaries use `CGO_ENABLED=0`; production `gssapi` builds are checked separately.

## Assertions

Both cases exercise a real collection split across the two shards, ordinary suffix writes, an index build, cutoff exclusions and a genuine cross-shard transaction that spans the copied physical backup:

1. Hold the coordinator before writing its decision. Verify both participants are prepared, the participant list is durable, and prepared state has replicated to every shard member.
2. Advance all replica-set oplogs with acknowledged, journaled writes to all three members and checkpoint every member. Take a real PBM physical backup while the transaction remains prepared.
3. Require the recorded prepares to precede each shard backup's `first_write_ts` and `last_write_ts`, as well as the common backup boundary. `first_write_ts` is the backup cursor's oplog endpoint, not a claimed WiredTiger checkpoint timestamp.
4. Release the coordinator after backup and PITR activation. Require source participant commit records strictly after the common backup boundary, then choose a common cutoff and write excluded sentinels afterward.
5. Restore through the actual CLI/agents. Inspect native state and exact target on all nine nodes. Start the cluster, run the native cluster verifier and compare data across every member. Fresh operational logs and initial-sync counters must prove members used their restored files rather than repairing them through initial sync.
6. Verify majority-journaled writes, a different elected primary in each replica set, and another complete cluster restart. Repeat target-state and per-member checks.

`recovery-crash` additionally uses a test-only mongod wrapper on one shard member. It waits for an insert failpoint followed by a real unstable checkpoint, records the original recovery state/log, sends SIGKILL and requires exit status 137. The test rejects missing, unfired, wrong-namespace or misordered evidence. It requires preserved recovery files and invokes the actual `pbm-agent native-recovery-resume` command before operational startup. It does not edit MongoDB recovery markers or manufacture PBM ready/heartbeat/status records.

This is local recovery resumption. A failed or partial original restore's distributed metadata is not silently rewritten to Done; successful local resume and subsequent cluster verification are recorded separately.

## Evidence and limits

Each run writes `result.json` starting with `pass: false`; only the complete acceptance path may set it true. Keep the phase/error, source prepare/commit timestamps, backup node/boundaries, target, all-member checks, primary changes, binary digests and diagnostics together. A skipped or untriggered fault is not a successful interruption test.

These tests qualify correctness on one fixed-topology, no-authentication, filesystem-backed PSMDB test configuration. They do not qualify TLS/encryption, arbitrary server patches, active shard addition/removal, production scale or performance. Test failpoints and fault wrappers are confined to the disposable fixture.
