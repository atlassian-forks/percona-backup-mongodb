#!/usr/bin/env python3
"""Run native physical PITR qualification on an isolated nine-member cluster.

This fixture uses real PBM CLI/control/agents and filesystem backup/PITR storage.
It deliberately preserves an unresolved prepared transaction across the backup.
No host ports are published and only the container created here is removed.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

# Keep generated Python bytecode out of the source worktree.
sys.dont_write_bytecode = True

ROOT = Path(__file__).resolve().parents[3]
HERE = Path(__file__).resolve().parent
SETS = {"cs": [27100, 27101, 27102], "sa": [27200, 27201, 27202], "sb": [27300, 27301, 27302]}
ROUTER = 27400
NODES = [(rs, i, port) for rs, ports in SETS.items() for i, port in enumerate(ports)]
WORKED = """
function worked(r) {
  if (!r || r.ok !== 1 || r.writeConcernError || r.writeErrors?.length) {
    throw Error(EJSON.stringify(r));
  }
  return r;
}
"""
TXN = "EJSON.parse(require('fs').readFileSync('/tmp/qualification/transaction.json', 'utf8'))"


def stamp():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def ts_tuple(value):
    value = value["$timestamp"]
    return int(value["t"]), int(value["i"])


class Fixture:
    def __init__(self, args):
        self.args = args
        self.container = os.environ.get("CONTAINER", "pbm-native-qualification")
        if not self.container.startswith("pbm-native-qualification"):
            raise ValueError("CONTAINER must start with pbm-native-qualification")
        self.out = Path(os.environ.get("OUT") or tempfile.mkdtemp(prefix="pbm-native-qualification-"))
        self.out.mkdir(parents=True, exist_ok=True)
        self.created = False
        self.transaction_driver_started = False
        self.result = {"pass": False, "case": args.case, "started": stamp(), "phase": "initializing"}
        self.log = (self.out / "run.log").open("w", buffering=1)
        self.result_path = self.out / "result.json"
        runner_source = Path(__file__).read_bytes()
        (self.out / "runner.py").write_bytes(runner_source)
        self.result["runner_sha256"] = hashlib.sha256(runner_source).hexdigest()
        self.write_result()
        print("ARTIFACTS=" + str(self.out), flush=True)

    def write_result(self):
        temporary = self.result_path.with_suffix(".tmp")
        temporary.write_text(json.dumps(self.result, indent=2) + "\n")
        temporary.replace(self.result_path)

    def phase(self, name):
        self.result["phase"] = name
        self.write_result()
        self.note("PHASE " + name)

    def note(self, message):
        message = stamp() + " " + message
        print(message, flush=True)
        self.log.write(message + "\n")

    def run(self, args, timeout=300, input=None, check=True, **kwargs):
        args = list(map(str, args))
        self.log.write("+ " + " ".join(args) + "\n")
        completed = subprocess.run(args, input=input, text=True, stdout=subprocess.PIPE,
                                   stderr=subprocess.STDOUT, timeout=timeout, **kwargs)
        self.log.write(completed.stdout or "")
        if check and completed.returncode:
            self.note("FAILED command: " + " ".join(args[:8]))
            print(completed.stdout, flush=True)
            raise subprocess.CalledProcessError(completed.returncode, args, completed.stdout)
        return completed.stdout.strip()

    def execute(self, *args, timeout=300, check=True, input=None):
        command = ["docker", "exec"]
        if input is not None:
            command.append("-i")
        return self.run([*command, self.container, *args], timeout=timeout, check=check, input=input)

    def put(self, path, value, mode="600"):
        self.execute("bash", "-c", 'cat > "$1"; chmod "$2" "$1"', "fixture", path, mode, input=value)

    def js(self, port, code, timeout=30):
        return self.execute("mongosh", "--quiet", "--host", "127.0.0.1", "--port", port,
                            "--eval", WORKED + code, timeout=timeout)

    def value(self, port, expression, timeout=30):
        output = self.js(port, "print('PBM_TEST_JSON='+EJSON.stringify((" + expression + "),null,0,{relaxed:false}));",
                         timeout=timeout)
        for line in reversed(output.splitlines()):
            if line.startswith("PBM_TEST_JSON="):
                return json.loads(line[len("PBM_TEST_JSON="):])
        raise RuntimeError("missing JSON response: " + output)

    def wait(self, label, condition, timeout=180):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                if self.transaction_driver_started:
                    error = self.execute("bash", "-c", "if [ -f /tmp/qualification/transaction-error.json ]; then "
                                         "cat /tmp/qualification/transaction-error.json; fi", timeout=15)
                    if error:
                        raise RuntimeError("detached transaction failed: " + error)
                if condition():
                    self.note("READY " + label)
                    return
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired, ValueError) as exc:
                last = str(exc)
            time.sleep(1)
        raise RuntimeError("timeout waiting for " + label + (": " + last if last else ""))

    def wait_expr(self, label, port, expression, timeout=180):
        self.wait(label, lambda: self.value(port, expression) is True, timeout)

    def primary(self, rs):
        address = self.value(SETS[rs][0], "db.hello().primary")
        if not address:
            raise ValueError("no primary for " + rs)
        return int(address.rsplit(":", 1)[1])

    def pbm(self, *args, timeout=600):
        output = self.execute("/tmp/pbm", "--mongodb-uri", "mongodb://127.0.0.1:" + str(self.primary("cs")),
                              *args, timeout=timeout)
        self.note("PBM " + " ".join(map(str, args)) + "\n" + output)
        return output

    def start_node(self, rs, index, port, phase):
        self.execute("mongod", "--dbpath", "/tmp/" + rs + str(index), "--port", port,
                     "--bind_ip", "127.0.0.1", "--wiredTigerCacheSizeGB", ".25", "--logpath",
                     "/tmp/qualification/" + phase + "-" + rs + str(index) + ".log", "--fork", "--replSet", rs,
                     "--configsvr" if rs == "cs" else "--shardsvr", "--setParameter", "enableTestCommands=true",
                     "--setParameter", "transactionLifetimeLimitSeconds=1800",
                     "--setParameter", "orphanCleanupDelaySecs=0", timeout=90)

    def start_nodes(self, phase):
        for rs, index, port in NODES:
            self.start_node(rs, index, port, phase)

    def start_router(self, phase):
        seeds = ",".join("127.0.0.1:" + str(p) for p in SETS["cs"])
        self.execute("mongos", "--configdb", "cs/" + seeds, "--port", ROUTER, "--bind_ip", "127.0.0.1",
                     "--logpath", "/tmp/qualification/" + phase + "-mongos.log", "--fork", timeout=90)
        self.wait_expr("router " + phase, ROUTER, 'db.hello().msg === "isdbgrid"')

    def stop_router(self):
        self.execute("pkill", "-TERM", "mongos", check=False)
        self.execute("bash", "-c", 'for i in $(seq 1 60); do '
                     'pgrep -f "^mongos --configdb " >/dev/null || exit 0; sleep 1; done; exit 1', timeout=75)

    def wait_topology(self, phase):
        expression = """(() => {
          const sets = %s;
          return Object.values(sets).every(ports => {
            const m = new Mongo('mongodb://127.0.0.1:'+ports[0]+'/?directConnection=true');
            const s = m.getDB('admin').runCommand({replSetGetStatus:1});
            return s.ok===1 && s.members.length===3 &&
              s.members.filter(x=>x.state===1).length===1 &&
              s.members.every(x=>x.health===1 && (x.state===1 || x.state===2));
          });
        })()""" % json.dumps(SETS)
        self.wait_expr("nine healthy members " + phase, SETS["cs"][0], expression, timeout=240)

    def majority_barriers(self):
        for rs in SETS:
            self.js(self.primary(rs), "worked(db.adminCommand({appendOplogNote:1,"
                    "data:{nativeQualification:true},writeConcern:{w:3,j:true,wtimeout:60000}}));", timeout=75)

    def build_and_start(self):
        self.phase("build-and-bootstrap")
        go = os.environ.get("GO") or shutil.which("go")
        if not go:
            raise RuntimeError("Go is required; set GO to a Go1.27.1+ executable")
        environment = dict(os.environ, GOOS="linux", GOARCH=os.environ.get("GOARCH", "arm64"),
                           CGO_ENABLED="0", GOTOOLCHAIN="local")
        self.result["go_version"] = self.run([go, "version"], cwd=ROOT)
        self.result["git_head"] = self.run(["git", "rev-parse", "HEAD"], cwd=ROOT)
        self.result["git_diff_sha256"] = hashlib.sha256(
            self.run(["git", "diff", "--", ":(exclude)dev"], cwd=ROOT).encode()).hexdigest()
        binaries = {}
        self.result["binary_sha256"] = {}
        for binary in ("pbm", "pbm-agent"):
            binaries[binary] = self.out / binary
            self.run([go, "build", "-mod=vendor", "-o", binaries[binary], "./cmd/" + binary],
                     cwd=ROOT, env=environment, timeout=600)
            self.result["binary_sha256"][binary] = hashlib.sha256(binaries[binary].read_bytes()).hexdigest()
        image = os.environ.get("IMAGE", "perconalab/percona-server-mongodb:8.0.4-multi")
        self.run(["docker", "run", "-d", "--name", self.container, "--entrypoint", "bash", image,
                  "-c", "sleep infinity"])
        self.created = True
        self.result["image"] = image
        self.result["image_id"] = self.run(["docker", "inspect", "--format", "{{.Image}}", self.container])
        for binary, path in binaries.items():
            self.run(["docker", "cp", path, self.container + ":/tmp/" + binary])
        self.execute("mkdir", "-p", "/tmp/qualification", "/tmp/backups",
                     *["/tmp/" + rs + str(index) for rs, index, _ in NODES])
        self.result["mongod_version"] = self.execute("mongod", "--version")
        self.start_nodes("source")
        for rs, ports in SETS.items():
            config = {"_id": rs, "members": [
                {"_id": i, "host": "127.0.0.1:" + str(p), "priority": 2 if i == 0 else 1,
                 "votes": 1} for i, p in enumerate(ports)]}
            if rs == "cs":
                config["configsvr"] = True
            self.js(ports[0], "worked(rs.initiate(" + json.dumps(config) + "));")
        self.wait_topology("source")
        for rs, ports in SETS.items():
            self.wait("preferred source primary " + rs,
                      lambda rs=rs, port=ports[0]: self.primary(rs) == port, timeout=120)
        self.start_router("source")
        for rs in ("sa", "sb"):
            uri = rs + "/" + ",".join("127.0.0.1:" + str(p) for p in SETS[rs])
            self.js(ROUTER, "worked(sh.addShard(" + json.dumps(uri) + "));")
        self.js(ROUTER, """
          worked(db.adminCommand({enableSharding:'a',primaryShard:'sa'}));
          worked(db.adminCommand({enableSharding:'b',primaryShard:'sb'}));
          worked(db.adminCommand({enableSharding:'c',primaryShard:'sa'}));
          db.getSiblingDB('a').items.insertOne({_id:'baseline',v:1});
          db.getSiblingDB('b').items.insertOne({_id:'baseline',v:1});
          db.getSiblingDB('a').recoveryProbe.insertOne({_id:-1,v:-1});
          worked(sh.shardCollection('c.items',{_id:1}));
          worked(sh.splitAt('c.items',{_id:0}));
          worked(sh.moveChunk('c.items',{_id:1},'sb'));
          worked(db.adminCommand({balancerStop:1}));
          db.getSiblingDB('c').items.insertMany([{_id:-2,v:1},{_id:2,v:2}]);
          const meta=db.getSiblingDB('config').collections.findOne({_id:'c.items'});
          const owners=db.getSiblingDB('config').chunks.distinct('shard',{uuid:meta.uuid}).sort();
          if (JSON.stringify(owners)!==JSON.stringify(['sa','sb'])) throw Error('missing chunk owner');
        """, timeout=120)
        for rs in ("sa", "sb"):
            self.wait_expr("settled routing " + rs, self.primary(rs),
                           "db.getSiblingDB('config').rangeDeletions.countDocuments({})===0 && "
                           "db.getSiblingDB('config').migrationCoordinators.countDocuments({})===0")
        for rs, index, port in NODES:
            self.run(["docker", "exec", "-d", self.container, "bash", "-c",
                      f"exec /tmp/pbm-agent --mongodb-uri mongodb://127.0.0.1:{port} "
                      f"> /tmp/qualification/agent-{rs}{index}.log 2>&1"])
        self.config = ("storage:\n  type: filesystem\n  filesystem:\n    path: /tmp/backups\n"
                       "pitr:\n  enabled: false\n  oplogSpanMin: 0.1\n"
                       "restore:\n  fallbackEnabled: false\n")
        if self.args.case == "recovery-crash":
            import fault
            self.put(fault.WRAPPER_PATH, fault.wrapper_script(), mode="700")
            fault_source = Path(fault.__file__).read_bytes()
            (self.out / "fault.py").write_bytes(fault_source)
            self.result["fault_sha256"] = hashlib.sha256(fault_source).hexdigest()
            self.config += ("  mongodLocationMap:\n    \"127.0.0.1:27200\": " + fault.WRAPPER_PATH + "\n")
        self.put("/tmp/qualification/pbm.yaml", self.config)
        self.pbm("config", "--file", "/tmp/qualification/pbm.yaml")
        self.wait_expr("nine healthy agents", self.primary("cs"),
                       "db.getSiblingDB('admin').pbmAgents.countDocuments({"
                       "'pbms.ok':true,'nodes.ok':true,'stors.ok':true})===9", timeout=240)
        self.majority_barriers()
        self.write_result()

    def prepare_spanning_transaction(self):
        self.phase("prepare-before-backup")
        self.wait_expr("empty source coordinator state", self.primary("sa"),
                       "db.getSiblingDB('config').transaction_coordinators.countDocuments({})===0 && "
                       "db.getSiblingDB('config').transactions.countDocuments({state:'prepared'})===0")
        self.js(self.primary("sa"), "worked(db.adminCommand({configureFailPoint:'hangBeforeWritingDecision',"
                "mode:'alwaysOn'}));")
        driver = WORKED + """
          const fs=require('fs');
          try {
            const s=db.getMongo().startSession({causalConsistency:false});
            s.startTransaction({writeConcern:{w:'majority',j:true}});
            s.getDatabase('a').items.insertOne({_id:'spanning',v:9});
            s.getDatabase('b').items.insertOne({_id:'spanning',v:9});
            s.commitTransaction();
            fs.writeFileSync('/tmp/qualification/transaction-committed','committed');
          } catch(e) {
            fs.writeFileSync('/tmp/qualification/transaction-error.json',JSON.stringify({message:e.message,stack:e.stack}));
            throw e;
          }
        """
        self.put("/tmp/qualification/transaction.js", driver)
        self.run(["docker", "exec", "-d", self.container, "bash", "-c",
                  f"mongosh --quiet --port {ROUTER} /tmp/qualification/transaction.js "
                  "> /tmp/qualification/transaction-driver.log 2>&1"])
        self.transaction_driver_started = True
        self.wait_expr("unique undecided coordinator", self.primary("sa"),
                       "db.getSiblingDB('config').transaction_coordinators.countDocuments({decision:{$exists:false}})===1")
        identity = self.value(self.primary("sa"), "db.getSiblingDB('config').transaction_coordinators.findOne({decision:{$exists:false}})._id")
        self.put("/tmp/qualification/transaction.json", json.dumps(identity))
        self.wait_expr("two prepared participants", self.primary("sa"), """(() => {
          const txn=%s;
          return [27200,27300].every(port=>{
            const m=new Mongo('mongodb://127.0.0.1:'+port+'/?directConnection=true');
            const cfg=m.getDB('config');
            const row=cfg.transactions.findOne({'_id.id':txn.lsid.id,state:'prepared'});
            if(!row) return false;
            const op=m.getDB('local').oplog.rs.findOne({ts:row.lastWriteOpTime.ts});
            return op?.o?.prepare===true && op.o.applyOps.some(x=>x.o?._id==='spanning');
          });
        })()""" % TXN)
        self.majority_barriers()
        prepared = {}
        for rs, _, port in NODES:
            self.js(port, "worked(db.adminCommand({fsync:1}));", timeout=75)
            if rs != "cs":
                row = self.value(port, "(() => {db.getMongo().setReadPref('secondaryPreferred');"
                                 "const txn=" + TXN + ";return db.getSiblingDB('config').transactions.findOne("
                                 "{'_id.id':txn.lsid.id,state:'prepared'});})()")
                if not row:
                    raise RuntimeError("prepare absent from member " + str(port))
                prepared[str(port)] = row
        coordinator = self.value(self.primary("sa"), "(() => {const txn=" + TXN + ";return "
                                 "db.getSiblingDB('config').transaction_coordinators.findOne({'_id.lsid.id':txn.lsid.id});})()")
        if not coordinator or "decision" in coordinator:
            raise RuntimeError("source coordinator must be durable and undecided before backup")
        if sorted(coordinator["participants"]) != ["sa", "sb"]:
            raise RuntimeError("unexpected coordinator participants")
        self.result["prepared_members_before_backup"] = prepared
        self.result["coordinator_before_backup"] = coordinator
        self.result["transaction"] = json.loads(self.execute("cat", "/tmp/qualification/transaction.json"))
        self.write_result()

    def backup_and_suffix(self):
        self.phase("physical-backup-with-prepared-transaction")
        source_primaries = {rs: "127.0.0.1:" + str(self.primary(rs)) for rs in SETS}
        self.pbm("backup", "--type", "physical", "--compression", "none", "--wait", "--wait-time", "5m")
        backup = self.value(self.primary("cs"), "db.getSiblingDB('admin').pbmBackups.find({status:'done'})"
                            ".sort({start_ts:-1}).limit(1).next()")
        self.result["backup"] = backup["name"]
        self.result["backup_boundaries"] = {r["name"]: {
            key: r[key] for key in ("first_write_ts", "last_write_ts", "node")
        } for r in backup["replsets"]}
        self.result["backup_last_write"] = backup["last_write_ts"]
        self.result["source_primaries_at_backup"] = source_primaries
        for rs, boundary in self.result["backup_boundaries"].items():
            if boundary["node"] == source_primaries[rs]:
                raise RuntimeError("qualification must exercise a secondary backup source: " + rs)
        for rs in ("sa", "sb"):
            prepare = self.result["prepared_members_before_backup"][str(SETS[rs][0])]["lastWriteOpTime"]["ts"]
            boundary = self.result["backup_boundaries"][rs]
            for key in ("first_write_ts", "last_write_ts"):
                if ts_tuple(boundary[key]) <= ts_tuple(prepare):
                    raise RuntimeError("prepare must strictly predate snapshot " + rs + " " + key)
            if ts_tuple(backup["last_write_ts"]) <= ts_tuple(prepare):
                raise RuntimeError("prepare must predate common backup boundary")
        self.wait_expr("backup operation locks released", self.primary("cs"),
                       "db.getSiblingDB('admin').pbmLock.countDocuments({})===0")
        # Require prepared state still present when backup has finished, not merely before it.
        for rs in ("sa", "sb"):
            self.js(self.primary(rs), "const txn=" + TXN + ";if(db.getSiblingDB('config').transactions."
                    "countDocuments({'_id.id':txn.lsid.id,state:'prepared'})!==1)throw Error('prepare lost during backup');")
        self.pbm("config", "--set", "pitr.enabled=true")
        self.js(self.primary("sa"), "worked(db.adminCommand({configureFailPoint:'hangBeforeWritingDecision',mode:'off'}));")
        self.wait_expr("transaction committed after backup", self.primary("sa"),
                       "require('fs').existsSync('/tmp/qualification/transaction-committed')")
        self.transaction_driver_started = False
        commits = {}
        for rs in ("sa", "sb"):
            commit = self.value(self.primary(rs), "(() => {const txn=" + TXN + ";return "
                                "db.getSiblingDB('local').oplog.rs.find({'lsid.id':txn.lsid.id,'o.commitTransaction':1})"
                                ".sort({$natural:-1}).limit(1).next();})()")
            if ts_tuple(commit["ts"]) <= ts_tuple(backup["last_write_ts"]):
                raise RuntimeError("commit must occur strictly after copied backup boundary")
            commits[rs] = commit
        self.result["source_commit_records"] = commits
        self.phase("suffix-and-target")
        self.js(ROUTER, """
          db.getSiblingDB('c').items.insertMany([{_id:-1,v:11},{_id:1,v:12}],{writeConcern:{w:'majority',j:true}});
          for(let i=0;i<128;i++) db.getSiblingDB('a').recoveryProbe.insertOne({_id:i,v:i,payload:'x'.repeat(256)});
          db.getSiblingDB('a').items.updateOne({_id:'baseline'},{$set:{v:3}});
          db.getSiblingDB('a').items.createIndex({v:1},{name:'v_1'});
        """, timeout=120)
        self.majority_barriers()
        tips = [self.value(self.primary(rs), "db.getSiblingDB('local').oplog.rs.find()"
                           ".sort({$natural:-1}).limit(1).next().ts") for rs in SETS]
        target = max(tips, key=ts_tuple)
        self.result["target"] = target
        self.result["target_cli"] = ",".join(map(str, ts_tuple(target)))
        self.js(ROUTER, """
          db.getSiblingDB('a').items.insertOne({_id:'outside',v:100});
          db.getSiblingDB('b').items.insertOne({_id:'outside',v:100});
          db.getSiblingDB('c').items.insertMany([{_id:-3,v:100},{_id:3,v:100}]);
        """)
        t, i = ts_tuple(target)
        self.wait_expr("all replica-set PITR archives cover target", self.primary("cs"),
                       "db.getSiblingDB('admin').pbmPITRChunks.distinct('rs',{end_ts:{$gte:Timestamp({t:"
                       + str(t) + ",i:" + str(i) + "})}}).length===3", timeout=240)
        self.pbm("config", "--set", "pitr.enabled=false")
        self.wait_expr("PITR locks released", self.primary("cs"),
                       "db.getSiblingDB('admin').pbmLock.countDocuments({})===0")
        self.write_result()

    def wait_stopped_mongods(self):
        self.execute("bash", "-c", "for i in $(seq 1 60); do "
                     "if ps -eo stat=,comm= | awk '$2==\"mongod\" && $1 !~ /^Z/ {found=1} "
                     "END {exit found ? 0 : 1}'; then sleep 1; else exit 0; fi; done; exit 1", timeout=75)

    def recover_interrupted_member(self, cli_exit):
        import fault
        self.phase("validate-interrupted-native-recovery")
        self.execute("bash", "-c", 'for i in $(seq 1 120); do '
                     'pgrep -f "^/tmp/pbm-agent --mongodb-uri " >/dev/null || exit 0; sleep 1; done; exit 1',
                     timeout=135)
        evidence_dir = self.out / "crash-evidence"
        if evidence_dir.exists():
            raise RuntimeError("crash evidence destination already exists; use a fresh OUT directory")
        self.run(["docker", "cp", self.container + ":" + fault.EVIDENCE_DIR, evidence_dir], timeout=60)
        self.execute("test", "-s", fault.TARGET_DBPATH + "/WiredTiger.wt")
        retained_wt_bytes = int(self.execute("stat", "-c", "%s", fault.TARGET_DBPATH + "/WiredTiger.wt"))
        state_path = fault.TARGET_DBPATH + "/pbm.native-recovery.json"
        original_bytes = self.execute("cat", state_path)
        original = json.loads(original_bytes)
        target = {"T": ts_tuple(self.result["target"])[0], "I": ts_tuple(self.result["target"])[1]}
        if original["Phase"] != "recovering" or original["Target"] != target:
            raise RuntimeError("fault must retain original recovering state and target")
        proof = fault.validate_evidence(evidence_dir, expected_target=target, expected_name=original["Name"])
        phases = {}
        for rs, index, port in NODES:
            state = json.loads(self.execute("cat", "/tmp/" + rs + str(index) + "/pbm.native-recovery.json"))
            phases[str(port)] = state["Phase"]
            if port != 27200 and state["Phase"] != "ready":
                raise RuntimeError("unaffected member did not finish recovery: " + str(port))
        if phases["27200"] != "recovering":
            raise RuntimeError("interrupted member was unexpectedly reported ready")
        meta_path = "/tmp/backups/.pbm.restore/" + original["Name"] + ".json"
        meta_before = self.execute("cat", meta_path)
        status_directory = "/tmp/backups/.pbm.restore/" + original["Name"]
        manifest_script = ('set -euo pipefail; test -d "$1"; '
                           'find "$1" -type f -print0 | sort -z | xargs -0 -r sha256sum; sha256sum "$2"')
        manifest_before = self.execute("bash", "-c", manifest_script, "fixture", status_directory, meta_path)
        fired_before = self.execute("sha256sum", fault.EVIDENCE_DIR + "/fired.json")
        (self.out / "original-status-files.sha256").write_text(manifest_before + "\n")
        metadata = json.loads(meta_before)
        if metadata["status"] == "done":
            raise RuntimeError("original interrupted restore incorrectly reported all nodes done")
        (self.out / "original-restore-metadata.json").write_text(meta_before + "\n")
        self.result["interruption"] = {
            "restore_cli_exit": cli_exit, "original_global_status": metadata["status"],
            "original_member_phases": phases, "proof": proof,
            "original_state_sha256": hashlib.sha256(original_bytes.encode()).hexdigest(),
            "retained_wiredtiger_bytes": retained_wt_bytes,
            "external_status_manifest_sha256": hashlib.sha256(manifest_before.encode()).hexdigest(),
        }
        self.write_result()
        self.phase("resume-original-native-recovery")
        output = self.execute("/tmp/pbm-agent", "native-recovery-resume", state_path, timeout=300)
        self.note(output)
        after = json.loads(self.execute("cat", state_path))
        if after["Phase"] != "ready" or after["Name"] != original["Name"] or after["Target"] != target:
            raise RuntimeError("local resume did not preserve original restore identity and target")
        if self.execute("cat", meta_path) != meta_before:
            raise RuntimeError("local recovery must not fabricate global restore-status reconciliation")
        manifest_after = self.execute("bash", "-c", manifest_script, "fixture", status_directory, meta_path)
        if manifest_after != manifest_before:
            raise RuntimeError("local resume changed original external status files")
        if self.execute("sha256sum", fault.EVIDENCE_DIR + "/fired.json") != fired_before:
            raise RuntimeError("recovery resume unexpectedly injected another crash")
        self.result["interruption"]["local_resume_ready"] = True
        self.result["interruption"]["original_global_metadata_unchanged"] = True
        self.result["interruption"]["original_external_status_files_unchanged"] = True
        self.result["interruption"]["crash_injected_once"] = True
        self.write_result()

    def restore(self):
        self.phase("native-physical-pitr-restore")
        self.stop_router()
        cli_exit = 0
        try:
            self.pbm("restore", "--time", self.result["target_cli"], "--base-snapshot", self.result["backup"],
                     "--pitr-replay", "native", "--yes", "--wait", "--wait-time", "8m", timeout=540)
        except subprocess.CalledProcessError as exc:
            if self.args.case != "recovery-crash":
                raise
            cli_exit = exc.returncode
            self.note("Original interrupted CLI attempt returned " + str(cli_exit))
        self.wait_stopped_mongods()
        if self.args.case == "recovery-crash":
            self.recover_interrupted_member(cli_exit)
        states = {}
        for rs, index, port in NODES:
            state = json.loads(self.execute("cat", "/tmp/" + rs + str(index) + "/pbm.native-recovery.json"))
            if state["Phase"] != "ready" or state["Target"] != {"T": ts_tuple(self.result["target"])[0],
                                                                  "I": ts_tuple(self.result["target"])[1]}:
                raise RuntimeError("node did not reach native readiness at exact target: " + str(port))
            states[str(port)] = {"phase": state["Phase"], "rs_config": state["RSConfig"], "name": state["Name"]}
        names = {s["name"] for s in states.values()}
        if len(names) != 1:
            raise RuntimeError("nodes disagree on restore name")
        self.result["restore"] = names.pop()
        self.result["local_ready_members"] = states
        self.write_result()

    def verify_router_data(self):
        self.js(ROUTER, """
          for(const name of ['a','b']) {
            const c=db.getSiblingDB(name).items;
            if(c.findOne({_id:'spanning'})?.v!==9) throw Error('missing spanning transaction '+name);
            if(c.findOne({_id:'outside'})) throw Error('postcutoff write '+name);
          }
          const c=db.getSiblingDB('c').items;
          if(c.findOne({_id:-1})?.v!==11 || c.findOne({_id:1})?.v!==12) throw Error('missing routed data');
          if(c.findOne({_id:-3}) || c.findOne({_id:3})) throw Error('routed postcutoff writes');
          if(db.getSiblingDB('a').items.findOne({_id:'baseline'})?.v!==3) throw Error('missing suffix update');
          if(db.getSiblingDB('a').recoveryProbe.countDocuments({})!==129) throw Error('probe count');
          if(db.getSiblingDB('a').recoveryProbe.countDocuments({_id:{$gte:0},$expr:{$ne:['$_id','$v']}}))
            throw Error('probe values');
          if(!db.getSiblingDB('a').items.getIndexes().some(x=>x.name==='v_1')) throw Error('missing suffix index');
        """, timeout=90)

    def assert_no_initial_sync(self, phase):
        prefix = "restarted" if phase == "after-restart" else "restored"
        report = self.value(SETS["cs"][0], """(() => {
          const fs=require('fs');
          const names=%s;
          const forbidden=new Set([4280513,4280514,21327,21164,21163,21200]);
          const result={};
          for(const name of names) {
            const file='/tmp/qualification/'+%s+'-'+name+'.log';
            const records=fs.readFileSync(file,'utf8').split('\\n').flatMap(line=>{
              try {return [JSON.parse(line)];} catch(_) {return [];}
            });
            const events=records.filter(item=>forbidden.has(item.id));
            const steady=records.filter(item=>item.id===4280512);
            if(events.length) throw Error('unexpected initial sync '+file+' '+EJSON.stringify(events));
            if(!steady.length) throw Error('missing explicit no-initial-sync startup '+file);
            result[name]={log:file,initialSyncEvents:events.length,noInitialSyncEvents:steady.length};
          }
          return result;
        })()""" % (json.dumps([rs + str(i) for rs, i, _ in NODES]), json.dumps(prefix)))
        self.result.setdefault("initial_sync_log_checks", {})[phase] = report

    def verify_members(self, phase):
        self.wait_topology(phase)
        self.majority_barriers()
        observations = {}
        for rs, index, port in NODES:
            result = self.value(port, """(() => {
              db.getMongo().setReadPref('secondaryPreferred');
              const status=worked(db.adminCommand({replSetGetStatus:1}));
              if(status.members.length!==3 || status.initialSyncStatus) throw Error('incorrect member configuration');
              const cfg=worked(db.adminCommand({replSetGetConfig:1})).config;
              const expected=%s;
              if(JSON.stringify(cfg.members.map(x=>x.host).sort())!==JSON.stringify(expected.sort()))
                throw Error('replica set membership changed');
              const marker=db.getSiblingDB('local').pbmNativeRecovery.findOne({_id:'ready'});
              if(!marker || marker.name!==%s || marker.rsName!==%s) throw Error('restore marker missing');
              const metrics=worked(db.serverStatus()).metrics.repl.initialSync;
              if(!metrics || Number(metrics.completed)!==0 || Number(metrics.failedAttempts)!==0)
                throw Error('restored member performed initial sync');
              const data={};
              const databases=%s;
              for(const name of databases) {
                data[name]={};
                for(const coll of db.getSiblingDB(name).getCollectionNames().sort()) {
                  const collection=db.getSiblingDB(name).getCollection(coll);
                  data[name][coll]={documents:collection.find().sort({_id:1}).toArray(),
                                    indexes:collection.getIndexes().sort((a,b)=>a.name.localeCompare(b.name))};
                }
              }
              if(data.a && !data.a.items.indexes.some(x=>x.name==='v_1'))
                throw Error('missing suffix index on restored member');
              return {state:status.myState,hosts:cfg.members.map(x=>x.host),marker,initialSync:metrics,data};
            })()""" % (json.dumps(["127.0.0.1:" + str(p) for p in SETS[rs]]),
                       json.dumps(self.result["restore"]), json.dumps(rs),
                       json.dumps([] if rs == "cs" else (["a", "c"] if rs == "sa" else ["b", "c"]))), timeout=60)
            if result["marker"]["target"] != self.result["target"]:
                raise RuntimeError("member marker target mismatch")
            data = result.pop("data")
            result["data_sha256"] = hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()
            observations[str(port)] = result
        for rs in ("sa", "sb"):
            hashes = {observations[str(p)]["data_sha256"] for p in SETS[rs]}
            if len(hashes) != 1:
                raise RuntimeError("restored secondary data diverged on " + rs)
        self.result.setdefault("member_checks", {})[phase] = observations
        self.verify_router_data()
        self.assert_no_initial_sync(phase)
        self.write_result()

    def verify_cluster(self):
        output = self.execute("/tmp/pbm-agent", "native-recovery-verify", "--restore", self.result["restore"],
                              "--mongodb-uri", "mongodb://127.0.0.1:" + str(ROUTER), "--timeout", "3m", timeout=210)
        self.note(output)

    def operational_start_and_failover(self):
        self.phase("operational-start")
        self.start_nodes("restored")
        self.wait_topology("restored")
        self.start_router("restored")
        self.verify_cluster()
        self.verify_members("restored")
        self.js(ROUTER, "db.getSiblingDB('a').items.insertOne({_id:'postrestore',v:200},"
                "{writeConcern:{w:'majority',j:true,wtimeout:60000}});", timeout=75)
        self.phase("forced-primary-changes")
        elections = {}
        for rs, ports in SETS.items():
            old = self.primary(rs)
            try:
                self.js(old, "worked(db.adminCommand({replSetStepDown:60,force:true}));", timeout=75)
            except subprocess.CalledProcessError:
                # A successful forced stepdown may close this direct connection.
                pass
            self.wait("different primary " + rs, lambda rs=rs, old=old: self.primary(rs) != old)
            new = self.primary(rs)
            if old == new:
                raise RuntimeError("stepdown did not change primary")
            elections[rs] = {"before": old, "after": new}
        self.result["primary_changes"] = elections
        self.verify_cluster()
        self.verify_members("after-failover")
        self.js(ROUTER, "db.getSiblingDB('a').items.insertOne({_id:'postfailover',v:201},"
                "{writeConcern:{w:'majority',j:true,wtimeout:60000}});", timeout=75)
        self.phase("full-cluster-restart")
        self.stop_router()
        # Stop secondaries first; force each shutdown and await all operational processes.
        for rs, ports in SETS.items():
            primary = self.primary(rs)
            for port in [p for p in ports if p != primary] + [primary]:
                try:
                    self.js(port, "db.adminCommand({shutdown:1,force:true});", timeout=45)
                except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                    pass
        self.execute("bash", "-c", 'for i in $(seq 1 60); do '
                     'pgrep -f "^mongod --dbpath /tmp/" >/dev/null || exit 0; sleep 1; done; exit 1', timeout=75)
        self.start_nodes("restarted")
        self.wait_topology("restarted")
        self.start_router("restarted")
        self.verify_cluster()
        self.verify_members("after-restart")
        self.js(ROUTER, "for(const [id,v]of [['postrestore',200],['postfailover',201]]){"
                "if(db.getSiblingDB('a').items.findOne({_id:id})?.v!==v)throw Error('lost majority write '+id);}")

    def cleanup(self):
        if not self.created:
            return
        try:
            self.execute("bash", "-c", "find /tmp -maxdepth 3 -type f \\( -name '*.log' "
                         "-o -name 'pbm.native-recovery.json' -o -name '*.json' \\) -print0 "
                         "| tar --null -T - -czf /tmp/qualification-diagnostics.tgz", timeout=60, check=False)
            self.run(["docker", "cp", self.container + ":/tmp/qualification-diagnostics.tgz",
                      self.out / "diagnostics.tgz"], timeout=60, check=False)
            listing = self.execute("find", "/tmp/backups", "-type", "f", timeout=60, check=False)
            (self.out / "artifact-list.log").write_text(listing + "\n")
        except (subprocess.SubprocessError, OSError) as exc:
            self.note("diagnostics collection failed: " + str(exc))
        finally:
            self.run(["docker", "rm", "-fv", self.container], timeout=90, check=False)
            self.created = False

    def main(self):
        try:
            self.build_and_start()
            self.prepare_spanning_transaction()
            self.backup_and_suffix()
            self.restore()
            self.operational_start_and_failover()
            self.result.update({"pass": True, "finished": stamp(), "phase": "complete"})
            self.write_result()
            self.note("PASS " + json.dumps(self.result, sort_keys=True))
        except BaseException as exc:
            self.result.update(finished=stamp(), error=str(exc))
            self.write_result()
            self.note("FAIL " + str(exc))
            raise
        finally:
            self.cleanup()
            self.log.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=("baseline", "recovery-crash"), default="baseline")
    Fixture(parser.parse_args()).main()


if __name__ == "__main__":
    main()
