# Experimental native physical PITR

Implementation branch: `qmoon/pbm-native-pitr`, based on PBM 2.17.0 (`e7f0a0f3`).

## Usage and supported scope

Deploy the same modified CLI and agents to every target replica-set member. Mixed old/new agents are unsupported. The default replay engine remains `applyops`.

```
pbm restore --time '<seconds>,<increment>' --base-snapshot '<backup>' --pitr-replay=native
```

Native replay accepts full physical backups plus a PITR target on PSMDB 8.0, including standard sharded clusters with a dedicated CSRS. Logical, incremental and external restores are rejected. Namespace selection and cloning remain logical-only. No MongoDB changes or proprietary Ops Manager behavior are required. This is an experimental implementation; live acceptance uses PSMDB 8.0.4-1 and includes three voting data-bearing members in each of a CSRS and two shards. Multi-member restore, forced primary changes, prepared transactions spanning backup and checkpointed interruption/local resume pass the repo qualification suite. Config shards are rejected; authentication/TLS/encryption, other storage backends and server patches, topology transitions and scale/performance require further qualification.

Each node copies its physical snapshot, prepares replication metadata with the final truncation boundary, stages raw BSON oplog history, and invokes native restore recovery. PBM preserves the snapshot's earlier stable checkpoint and embedded oplog. Overlap records must match, batches remain ordered, capped capacity is enlarged, and required transaction history is validated. Staging permits MongoDB internal oplog BSON sizes (16 MiB + 16 KiB); the near-user-limit record was checked in a standalone staging experiment. MongoDB must persist `local.replset.minvalid.begin` (appliedThrough) at the recovered endpoint. Native recovery performs oplog application, transaction-chain traversal, prepared-transaction reconstruction and index/DDL recovery. PBM supplies complete bounded history, cutoff policy and destination topology.

## Target and distributed transaction semantics

The BSON timestamp target is inclusive, with the same target on all replica sets. Archive entries after it are not staged. Recovery truncates any later embedded snapshot oplog suffix. Ordinary writes after the target are excluded; unfinished unprepared transactions use MongoDB's recovery behavior.

For distributed transactions PBM uses the **durable coordinator decision recovered through the target**:

- A commit decision at/before the target is preserved. Native primary step-up finishes committing all prepared participants, even if their source commit records occur after the cutoff.
- A persisted abort decision is preserved.
- A coordinator with participants but no decision receives a schema-valid abort decision during offline finalization. Native coordinator recovery delivers the abort and releases prepared participants. This update is idempotent and leaves existing decisions unchanged.

The last rule is necessary: an observed negative test proved that unmodified coordinator failover can choose a new commit after the cutoff when all participants are prepared. A runtime health check alone cannot detect that semantic error. MongoDB 8.0's coordinator persists/majority-confirms its participant list before prepare and removes its document after decision acknowledgements. Complete common-cut input consequently retains the authority for normal unresolved 2PC. Orphan/manual prepared transactions without such authority are not silently resolved: a plain RS rejects local readiness, and a sharded verifier cannot complete while prepares remain.

This decision-based boundary is explicit; do not assume it is identical to every legacy applyOps edge case. There is no per-operation Go replay or cross-shard `.partTxn` exchange on the native path.

## Sharded finalization and operational startup

Finalization preserves `config.transactions` and `config.transaction_coordinators`. It rewrites destination replica-set/shard identities, routing primaries/chunk owners/history, placement-history shard arrays and coordinator participant arrays. A journaled local ledger makes replacement safe for swaps and repeated finalization. Fresh staging clears bookkeeping inherited from an earlier native restore; resume retains the current ledger. The balancer and automerger remain disabled after restore.

Shard count and source topology must remain fixed for the backed-up history. When shard IDs change, recovered active migration/range-deletion/resharding/DDL protocol records (including collection resharding fields) are rejected because they carry additional references. No add/remove-shard or active topology-transition qualification is claimed.

PBM follows its normal physical-restore lifecycle: all user mongod instances finish stopped. `StatusDone`/`--wait` means the files on participating nodes are ready. Sharded metadata also reports `native_cluster_verification_required` and a startup action. Start the isolated restored cluster, keep application traffic stopped, then run:

```
pbm-agent native-recovery-verify --restore '<restore-name>' \
  --mongodb-uri 'mongodb://<restored-mongos>' --timeout 10m
```

The verifier requires a mongos URI; it checks local restore markers on the selected CSRS/shard primaries for the same restore, exact target and complete expected topology, establishes majority+journal barriers, waits for prepared/coordinator records to drain, then establishes final barriers. It rejects a different restore identity. This command establishes operational recovery completion; it does not change the original storage metadata status or replace workload-specific data validation. Credentials must authorize reads of local/config state, `getCmdLineOpts`, `listShards` and `appendOplogNote`; PBM's anyAction test role covers these. URI authentication/TLS options are retained for direct replica-set connections.

## Local recovery restart

After durable staging, private `pbm.native-recovery.json` and `pbm.native-recovery.yaml` files are written into the dbpath with mode `0600`. The YAML contains existing encryption configuration when used. Keep them on the same node with the restored data and the same PSMDB build; do not change the target, staged oplog or markers between attempts.

```
pbm-agent native-recovery-resume /path/to/dbpath/pbm.native-recovery.json
```

Stop any existing restore mongod first. A local exclusive lock protects `recovering`/`finalizing`; successful local recovery records `ready`. MongoDB owns batch/checkpoint progress. Finalization may safely repeat topology/boundary updates. A successful mid-batch SIGKILL test resumes without recopying the snapshot. `ready` means local disk readiness, followed by the normal cluster startup/verification procedure.

Snapshot-copy and interrupted staging resume remain outside this version. Failures before a durable recovery record use normal cleanup; later failures preserve data and phase instead of legacy fallback. Local resume does not repair an original failed restore's global/storage Error metadata or rerun its coordination barriers. Inspect all local results and run cluster verification before traffic. This is local native-recovery resumability, not automatic end-to-end PBM retry.

## Tests and qualification

Use Go 1.27.1 or newer. Run the focused tests with:

```sh
go test -mod=vendor ./pbm/restore -run 'Test(Native|ReadNative|ValidateNative|ParseNative|VerifyNative|NormalizeNative)' -bench '^$'
go test -mod=vendor ./cmd/pbm ./cmd/pbm-agent -run 'Test(PITRReplay|Native|Wait.*PhysicalRestore)'
python3 -B -m unittest discover -s dev/native-pitr/qualification -p 'test_*.py'
```

The sharded qualification uses Docker, the PBM CLI and agents, and real physical backups and PITR archives. Its two cases passed on PSMDB 8.0.4-1 on arm64 during development. Both cases restored a prepared cross-shard transaction across the backup boundary, checked cutoff exclusions and indexes, verified all nine members without initial sync, elected new primaries and restarted the entire cluster. The recovery-crash case also interrupted a shard member after an unstable checkpoint and resumed with the actual agent command. The original distributed restore metadata stayed unchanged during local resume.

Run both cases with `make test-native-pitr-qualification`. See the [qualification instructions](qualification/README.md) for system requirements, individual commands and output.

The [local replay benchmark](https://github.com/atlassian-forks/percona-backup-mongodb/tree/qmoon/pbm-physical-pitr-benchmark/dev/physical-pitr-benchmark) compares custom apply and native recovery on insert-only fixtures. The sharded qualification covers correctness independently of those timings.
