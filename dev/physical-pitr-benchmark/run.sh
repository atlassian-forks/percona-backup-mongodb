#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
native_ref=5f11b0192fae415a412de28651108d2eca04f0dc
image=${IMAGE:-perconalab/percona-server-mongodb@sha256:57f6cbfb22876ff78c9aa4c1aba7163437256ad08f3c9b0bbd0a70b59596b182}
go_bin=${GO:-go}
collections=${COLLECTIONS:-32}
trials=${TRIALS:-1}
read -r -a counts <<< "${ENTRY_COUNTS:-1000}"
if (($# > 1)); then
    echo "Usage: $0 [native-PBM-checkout]" >&2
    exit 2
fi
for number in "$collections" "$trials" "${counts[@]}"; do
    [[ $number =~ ^[1-9][0-9]*$ ]] || { echo "COLLECTIONS, TRIALS and ENTRY_COUNTS must be positive integers" >&2; exit 2; }
done

out=$(mktemp -d "${TMPDIR:-/tmp}/pbm-pitr-benchmark.XXXXXXXX")
name=
cleanup() {
    rm -rf "$out/native"
    rm -f "$out/custom.test" "$out/native.test"
    if [[ -n $name ]]; then docker rm -fv "$name" >/dev/null; fi
}
trap cleanup EXIT
echo "Artifacts: $out"
if (($#)); then
    native=$(cd "$1" && pwd)
else
    if ! git -C "$root" cat-file -e "$native_ref^{commit}" 2>/dev/null; then
        echo "Pinned native commit is missing. Run git fetch origin qmoon/pbm-native-pitr, then retry." >&2
        exit 1
    fi
    native=$out/native
    git clone --quiet --shared --no-checkout "$root" "$native"
    git -C "$native" checkout --quiet --detach "$native_ref"
fi
"$go_bin" version | tee "$out/environment.log"
printf 'image_ref=%s\n' "$image" | tee -a "$out/environment.log"
docker image inspect "$image" >/dev/null || docker pull "$image"
arch=$(docker image inspect --format '{{.Architecture}}' "$image")
docker image inspect --format 'image={{.Id}} arch={{.Architecture}}' "$image" | tee -a "$out/environment.log"
docker info --format 'Docker VM cores={{.NCPU}} memory_bytes={{.MemTotal}}' | tee -a "$out/environment.log"
cp "$here/restore_test.go.in" "$out/restore_test.go"
for engine in custom native; do
    checkout=$root
    call='runCustomBenchmarkPatch(r, target, ranges)'
    if [[ $engine == native ]]; then
        checkout=$native
        call='r.patchNativePITR(ctx, target, ranges)'
    fi
    git -C "$checkout" log -1 --format="$engine commit=%H" | tee -a "$out/environment.log"
    git -C "$checkout" status --porcelain --untracked-files=normal -- pbm | tee -a "$out/environment.log"
    printf 'package restore\nimport ("context"; "go.mongodb.org/mongo-driver/v2/bson")\nfunc runBenchmarkPatch(ctx context.Context, r *PhysRestore, target bson.Timestamp, ranges []oplogRange) error { return %s }\n' \
        "$call" > "$out/$engine-adapter.go"
    python3 - "$checkout" "$out" "$engine" <<'PY'
import json, pathlib, sys
checkout, out = map(pathlib.Path, sys.argv[1:3])
engine = sys.argv[3]
package = checkout / "pbm" / "restore"
overlay = {
    str(package / "physical_pitr_benchmark_test.go"): str(out / "restore_test.go"),
    str(package / "physical_pitr_benchmark_adapter_test.go"): str(out / f"{engine}-adapter.go"),
}
if engine == "custom":
    source = package / "restore.go"
    original = source.read_text()
    call = "lts, err := oplog.Apply(oplogReader)"
    if original.count(call) != 1:
        raise SystemExit("Could not locate the custom oplog apply timing point")
    timed = original.replace(call, "applying := time.Now()\n\t" + call + "\n\tlogBenchmarkApply(time.Since(applying))")
    (out / "timed-restore.go").write_text(timed)
    overlay[str(source)] = str(out / "timed-restore.go")
(out / "overlay.json").write_text(json.dumps({"Replace": overlay}))
PY
    (cd "$checkout" && GOOS=linux GOARCH="$arch" CGO_ENABLED=0 "$go_bin" test -mod=vendor \
        -overlay "$out/overlay.json" -c -o "$out/$engine.test" ./pbm/restore)
done
(cd "$out"
    if command -v sha256sum >/dev/null; then
        sha256sum custom.test native.test
    else
        shasum -a 256 custom.test native.test
    fi
) | tee -a "$out/environment.log"

name=$(docker run -d --entrypoint bash "$image" -c 'sleep infinity')
docker exec "$name" mongod --version | tee -a "$out/environment.log"
docker exec "$name" mkdir -p /tmp/benchmark/bin
for file in custom.test native.test; do docker cp "$out/$file" "$name:/tmp/benchmark/bin/$file"; done
for file in container.sh fixture.js mongod; do docker cp "$here/$file" "$name:/tmp/benchmark/bin/$file"; done
for entries in "${counts[@]}"; do
    case_dir=/tmp/benchmark/fixture
    mkdir -p "$out/$entries"
    docker exec "$name" mkdir "$case_dir"
    status=0
    docker exec -e PBM_BENCHMARK_DIR="$case_dir" -e COLLECTIONS="$collections" -e ENTRIES="$entries" -e TRIALS="$trials" \
        "$name" bash /tmp/benchmark/bin/container.sh | tee "$out/$entries/run.log" || status=$?
    docker exec "$name" bash -c 'cd /tmp/benchmark/fixture && shopt -s nullglob; files=(*.log *.jsonl *.json restore/pbm.restore.log*); tar -cf - "${files[@]}"' \
        > "$out/$entries/logs.tar"
    if ((status)); then
        docker exec "$name" bash -c 'for file in /sys/fs/cgroup/memory.events /sys/fs/cgroup/memory.peak /sys/fs/cgroup/memory/memory.failcnt; do
            if [[ -r $file ]]; then echo "$file"; cat "$file"; fi
        done' | tee "$out/$entries/memory.log"
        exit "$status"
    fi
    python3 "$here/report.py" "$out/$entries" | tee "$out/$entries/results.tsv"
    docker exec "$name" rm -r "$case_dir"
done
