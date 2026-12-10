"""Test-only native recovery interruption and evidence validation.

The generated wrapper is for the isolated Linux PSMDB fixture, never a deployed
mongod. It does not edit MongoDB recovery markers or PBM's recovery phase.
"""

import json
from pathlib import Path
import shlex

WRAPPER_PATH = "/tmp/qualification/mongod-crash-once"
EVIDENCE_DIR = "/tmp/qualification/crash"
TARGET_DBPATH = "/tmp/sa0"
TARGET_NAMESPACE = "a.recoveryProbe"


def wrapper_script(real_mongod="/usr/bin/mongod", dbpath=TARGET_DBPATH,
                   namespace=TARGET_NAMESPACE, evidence_dir=EVIDENCE_DIR,
                   attempts=180, interval="0.5"):
    """Return a once-only wrapper that kills a checkpointed, hung recovery child."""
    failpoint = "failpoint.hangAfterCollectionInserts=" + json.dumps({
        "mode": "alwaysOn", "data": {"collectionNS": namespace},
    }, separators=(",", ":"))
    base = {"version": 1, "dbpath": dbpath, "namespace": namespace,
            "signal": 9, "child_pid": 0, "hung_line": 0, "checkpoint_line": 0}
    armed = json.dumps(base, separators=(",", ":")).replace("%", "%%")
    armed = armed.replace('"child_pid":0', '"child_pid":%s')
    armed = armed.replace('"hung_line":0', '"hung_line":%s')
    armed = armed.replace('"checkpoint_line":0', '"checkpoint_line":%s')
    fired = json.dumps(dict(base, child_exit_status=137), separators=(",", ":")).replace("%", "%%")
    fired = fired.replace('"child_pid":0', '"child_pid":%s')
    fired = fired.replace('"hung_line":0', '"hung_line":%s')
    fired = fired.replace('"checkpoint_line":0', '"checkpoint_line":%s')
    assignments = {
        "real": real_mongod, "dbpath": dbpath, "namespace": namespace,
        "evidence": evidence_dir, "log": dbpath + "/pbm.restore.log",
        "failpoint": failpoint, "armed_format": armed + "\n", "fired_format": fired + "\n",
    }
    script = "#!/bin/sh\nset -u\numask 077\n"
    script += "".join(key + "=" + shlex.quote(value) + "\n" for key, value in assignments.items())
    script += r'''
case " $* " in
  *startupRecoveryForRestore=true*) ;;
  *) exec "$real" "$@" ;;
esac
# A durable arm record is enough to prevent reinjection, including a wrapper
# interrupted between killing its child and writing the final fired evidence.
if [ -f "$evidence/armed.json" ]; then exec "$real" "$@"; fi
mkdir -p "$evidence"
"$real" "$@" --syncdelay 1 --setParameter enableTestCommands=true \
  --setParameter "$failpoint" \
  --setParameter 'logComponentVerbosity={"storage":{"recovery":2}}' &
child=$!
reaped=0
trap 'if [ "$reaped" -eq 0 ]; then kill -KILL "$child" 2>/dev/null || true; wait "$child" 2>/dev/null || true; fi' EXIT
trap 'exit 143' TERM INT
attempt=0
while [ "$attempt" -lt ATTEMPTS ]; do
  lines=$(awk -v ns="$namespace" '
    /hangAfterCollectionInserts fail point enabled/ && index($0, ns) { hung=NR; next }
    hung && /Completed unstable checkpoint/ { print hung " " NR; exit }
  ' "$log" 2>/dev/null || true)
  if [ -n "$lines" ]; then
    set -- $lines
    hung=$1
    checkpoint=$2
    # Preserve exactly the observed log prefix and original PBM phase. The
    # global syncfs on this disposable filesystem is intentional test plumbing.
    awk -v end="$checkpoint" 'NR <= end' "$log" > "$evidence/checkpoint.log.tmp"
    mv "$evidence/checkpoint.log.tmp" "$evidence/checkpoint.log"
    cp "$dbpath/pbm.native-recovery.json" "$evidence/state-before-kill.json" || exit 126
    printf "$armed_format" "$child" "$hung" "$checkpoint" > "$evidence/armed.json.tmp"
    mv "$evidence/armed.json.tmp" "$evidence/armed.json"
    sync -f "$evidence" || exit 126
    kill -KILL "$child" || exit 125
    status=0
    wait "$child" || status=$?
    reaped=1
    if [ "$status" -ne 137 ]; then exit 125; fi
    printf "$fired_format" "$child" "$hung" "$checkpoint" > "$evidence/fired.json.tmp"
    mv "$evidence/fired.json.tmp" "$evidence/fired.json"
    sync -f "$evidence" || exit 126
    exit 137
  fi
  if ! kill -0 "$child" 2>/dev/null; then
    status=0
    wait "$child" || status=$?
    reaped=1
    printf '%s\n' "$status" > "$evidence/child-exited-before-checkpoint"
    exit 125
  fi
  attempt=$((attempt + 1))
  sleep INTERVAL
done
kill -KILL "$child" 2>/dev/null || true
wait "$child" 2>/dev/null || true
reaped=1
: > "$evidence/injection-timeout"
exit 124
'''
    return script.replace("ATTEMPTS", str(int(attempts))).replace("INTERVAL", shlex.quote(interval))


def validate_evidence(directory, expected_target=None, expected_name=None,
                      dbpath=TARGET_DBPATH, namespace=TARGET_NAMESPACE):
    """Reject an unfired/uncorroborated injection; return its proven checkpoint."""
    directory = Path(directory)
    armed = json.loads((directory / "armed.json").read_text())
    fired = json.loads((directory / "fired.json").read_text())
    if fired != dict(armed, child_exit_status=137):
        raise ValueError("fault did not record the same armed child exiting from SIGKILL")
    if (fired.get("version") != 1 or fired.get("signal") != 9
            or fired.get("child_exit_status") != 137 or fired.get("child_pid", 0) <= 0
            or fired.get("dbpath") != dbpath or fired.get("namespace") != namespace):
        raise ValueError("unexpected fault identity or exit status")
    lines = (directory / "checkpoint.log").read_text().splitlines()
    hung, checkpoint = fired.get("hung_line", 0), fired.get("checkpoint_line", 0)
    if not 0 < hung < checkpoint <= len(lines):
        raise ValueError("fault has no ordered insert-hang and checkpoint proof")
    if ("hangAfterCollectionInserts fail point enabled" not in lines[hung - 1]
            or namespace not in lines[hung - 1]
            or "Completed unstable checkpoint" not in lines[checkpoint - 1]):
        raise ValueError("fault log does not prove the required checkpoint after the hung insert")
    state = json.loads((directory / "state-before-kill.json").read_text())
    if state.get("Phase") != "recovering" or state.get("DBPath") != dbpath:
        raise ValueError("fault did not interrupt the original recovering dbpath")
    if expected_target is not None and state.get("Target") != expected_target:
        raise ValueError("fault recovery target changed")
    if expected_name is not None and state.get("Name") != expected_name:
        raise ValueError("fault restore identity changed")
    return {"child_pid": fired["child_pid"], "checkpoint_line": checkpoint,
            "hung_line": hung, "state": state}
