#!/usr/bin/env bash
set -euo pipefail
cd "$PBM_BENCHMARK_DIR"
mkdir source snapshot
# Keep the raw history plus journal and restore working space inside the VM.
oplog_mib=$((1024 + (ENTRIES + 1023) / 1024))
required_kib=$((4 * oplog_mib * 1024))
available_kib=$(df -Pk . | awk 'END { print $4 }')
echo "entries=$ENTRIES available_kib=$available_kib oplog_capacity_mib=$oplog_mib"
if ((available_kib < required_kib)); then
    echo "Docker filesystem needs at least $required_kib free KiB for this fixture" >&2
    exit 1
fi
mongod --dbpath "$PWD/source" --bind_ip 127.0.0.1 --port 27017 --fork --logpath "$PWD/source.log" \
    --pidfilepath "$PWD/source.pid" --replSet rs --oplogSize "$oplog_mib" --wiredTigerCacheSizeGB 1 \
    --setParameter ttlMonitorEnabled=false --setParameter writePeriodicNoops=false \
    --setParameter featureFlagReplicateVectoredInsertsTransactionally=false
mongosh --quiet --eval '
    assert.equal(rs.initiate({_id:"rs",members:[{_id:0,host:"127.0.0.1:27017"}]}).ok, 1);
    const deadline = Date.now() + 30000;
    while (!db.hello().isWritablePrimary && Date.now() < deadline) sleep(100);
    assert(db.hello().isWritablePrimary);
'
mongosh --quiet --file ../bin/fixture.js
mongodump --quiet --db local --collection oplog.rs --queryFile query.json --out dump
mv dump/local/oplog.rs.bson history.bson
du -sk snapshot
wc -c history.bson
sha256sum history.bson
source_pid=$(cat source.pid)
mongosh --quiet --eval 'db.adminCommand({shutdown:1,force:true})' >/dev/null 2>&1 || true
for _ in {1..100}; do
    if [[ ! -r /proc/$source_pid/stat ]] || [[ $(awk '{ print $3 }' "/proc/$source_pid/stat" 2>/dev/null) == Z ]]; then break; fi
    sleep 0.1
done

for ((trial=1; trial<=TRIALS; trial++)); do
    for engine in custom native; do
        cp -a snapshot restore
        : > phases.log
        echo "trial=$trial engine=$engine"
        "../bin/$engine.test" -test.run '^TestPhysicalPITRBenchmark$' -test.bench '^$' -test.v -test.timeout 55m
        cat restore/pbm.restore.log* > "$engine-$trial.mongod.log"
        awk -v engine="$engine" '
            $1 == "standalone" { standalone = $3 }
            $1 == "native_stage" { stage = $3 }
            $1 == "native_recovery" { recovery = $3 }
            $1 == "reset" {
                if (engine == "custom")
                    printf "custom_replay_phase_ms=%d\n", $3 - standalone
                else
                    printf "native_stage_phase_ms=%d native_recovery_phase_ms=%d\n", recovery - stage, $3 - recovery
            }
        ' phases.log
        if [[ $engine == native ]]; then
            awk '/"id":(21536|21545|21548),/ { print }' "$engine-$trial.mongod.log" > "$engine-$trial.recovery.jsonl"
        fi
        mv phases.log "$engine-$trial.phases.log"
        cat "$engine-$trial.phases.log"
        rm -r restore
    done
done
