"""Summarize the apply and patch timers for one verified fixture."""

import json
import re
import sys
import tarfile
from datetime import datetime
from pathlib import Path


def native_apply(archive, trial, entries):
    with archive.extractfile(f"native-{trial}.recovery.jsonl") as stream:
        events = [json.loads(line) for line in stream]
    timestamp = lambda event: datetime.fromisoformat(event["t"]["$date"])
    start = None
    for event in sorted(events, key=timestamp):
        if event["id"] in (21545, 21548):
            start = timestamp(event)
        elif event["attr"]["numOpsApplied"] == entries and start is not None:
            return (timestamp(event) - start).total_seconds() * 1000
    raise ValueError(f"No native recovery log interval for {entries} entries")


def report(directory):
    with tarfile.open(directory / "logs.tar") as archive:
        with archive.extractfile("fixture.json") as stream:
            entries = json.load(stream)["Entries"]
        print("entries\ttrial\tengine\tapply_ms\tpatch_ms")
        log = (directory / "run.log").read_text()
        attempts = re.split(r"^trial=(\d+) engine=(custom|native)$", log, flags=re.MULTILINE)
        for trial, engine, attempt in zip(attempts[1::3], attempts[2::3], attempts[3::3]):
            patch = float(re.search(r"verified_patch_ms=([\d.]+)", attempt)[1])
            if engine == "custom":
                apply = float(re.search(r"custom_apply_ms=([\d.]+)", attempt)[1])
            else:
                apply = native_apply(archive, trial, entries)
            print(f"{entries}\t{trial}\t{engine}\t{apply:.3f}\t{patch:.3f}")


if __name__ == "__main__":
    report(Path(sys.argv[1]))
