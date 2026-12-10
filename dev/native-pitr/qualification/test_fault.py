"""Fault evidence must fail closed; this does not substitute for live SIGKILL tests."""

import json
from pathlib import Path
import subprocess
import tempfile
import unittest

import fault


class RecoveryFaultEvidenceTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.directory = Path(self.tmp.name)
        self.target = {"T": 100, "I": 7}
        self.state = {"Phase": "recovering", "DBPath": fault.TARGET_DBPATH,
                      "Target": self.target, "Name": "restore-test"}
        self.armed = {"version": 1, "signal": 9, "child_pid": 123,
                      "dbpath": fault.TARGET_DBPATH, "namespace": fault.TARGET_NAMESPACE,
                      "hung_line": 2, "checkpoint_line": 3}
        self.write_json("armed.json", self.armed)
        self.write_json("fired.json", dict(self.armed, child_exit_status=137))
        self.write_json("state-before-kill.json", self.state)
        (self.directory / "checkpoint.log").write_text(
            'startup\n{"msg":"hangAfterCollectionInserts fail point enabled",'
            '"attr":{"ns":"a.recoveryProbe"}}\n'
            '{"msg":"Completed unstable checkpoint."}\n')

    def write_json(self, name, value):
        (self.directory / name).write_text(json.dumps(value))

    def test_complete_proof_and_matching_restore_required(self):
        proof = fault.validate_evidence(self.directory, self.target, "restore-test")
        self.assertEqual(proof["checkpoint_line"], 3)
        self.assertEqual(proof["state"], self.state)
        for kwargs in ({"expected_target": {"T": 101, "I": 7}}, {"expected_name": "different"}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                fault.validate_evidence(self.directory, **kwargs)

    def test_armed_without_actual_kill_is_not_success(self):
        (self.directory / "fired.json").unlink()
        with self.assertRaises(FileNotFoundError):
            fault.validate_evidence(self.directory)

    def test_graceful_or_other_child_exit_is_not_fault_success(self):
        for status in (0, 1, 124, 143):
            self.write_json("fired.json", dict(self.armed, child_exit_status=status))
            with self.subTest(status=status), self.assertRaises(ValueError):
                fault.validate_evidence(self.directory)

    def test_checkpoint_before_hung_insert_is_not_success(self):
        (self.directory / "checkpoint.log").write_text(
            '{"msg":"Completed unstable checkpoint."}\n'
            '{"msg":"hangAfterCollectionInserts fail point enabled",'
            '"attr":{"ns":"a.recoveryProbe"}}\n'
            '{"msg":"another message"}\n')
        with self.assertRaises(ValueError):
            fault.validate_evidence(self.directory)

    def test_wrong_namespace_and_recovery_phase_are_not_success(self):
        text = (self.directory / "checkpoint.log").read_text()
        (self.directory / "checkpoint.log").write_text(text.replace("a.recoveryProbe", "wrong.items"))
        with self.assertRaises(ValueError):
            fault.validate_evidence(self.directory)
        (self.directory / "checkpoint.log").write_text(text)
        self.write_json("state-before-kill.json", dict(self.state, Phase="ready"))
        with self.assertRaises(ValueError):
            fault.validate_evidence(self.directory)

    def test_non_recovery_and_already_armed_invocations_pass_through(self):
        # Execute the wrapper guard on the host without starting MongoDB. Neither
        # invocation may add recovery failpoints or produce new fault evidence.
        real = self.directory / "real-mongod"
        real.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
        real.chmod(0o700)
        wrapper = self.directory / "wrapper"
        evidence = self.directory / "guard-evidence"
        wrapper.write_text(fault.wrapper_script(str(real), evidence_dir=str(evidence)))
        wrapper.chmod(0o700)
        version = subprocess.check_output([str(wrapper), "--version"], text=True, timeout=5)
        self.assertEqual(version, "--version\n")
        self.assertFalse(evidence.exists())
        evidence.mkdir()
        (evidence / "armed.json").write_text("{}")
        args = ["--setParameter", "startupRecoveryForRestore=true", "--dbpath", "/tmp/sa0"]
        resumed = subprocess.check_output([str(wrapper), *args], text=True, timeout=5)
        self.assertEqual(resumed.splitlines(), args)
        self.assertFalse((evidence / "fired.json").exists())


if __name__ == "__main__":
    unittest.main()
