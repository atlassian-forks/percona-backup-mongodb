"""Build pinned PBM revisions in temporary directories and emit raw observations."""

import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parents[1]
REVISIONS = {
    "base": "b03b438b7d7cf464e765c957f80a596ac5b311ff",
    "patch": "ae911bbc52db48bad95f88bb4693fb9797c443b4",
    "optimized": "99ef3e4cdf9e029f1eeb906e5afe52378a1197a7",
}
ENV = dict(os.environ, GOMAXPROCS="4", GOGC="100", GOMEMLIMIT="off")


def generate(source, version, root):
    """Extract the actual loop, replacing logging and error returns with panics."""
    helpers = ""
    if version != "base":
        start = "func statChunk" if version == "optimized" else "func listResyncFiles"
        helpers = source[source.index(start):source.index("func getAllBackupMetaFromStorage")]

    if root:
        code = 'chunks, err := stg.List("", defs.MetadataFileSuffix)'
        if version != "base":
            code = 'chunks, stg, err := listResyncFiles(stg, "", defs.MetadataFileSuffix)'
        code += "\nif err != nil { panic(err) }"
    else:
        code = source[source.index("chunkFiles,"):source.index("if len(chunks) == 0")]
        code = code.replace('return errors.Wrap(err, "get list of pitr chunks")', 'panic(err)')
        code = code.replace(
            'l.Warning("skip pitr chunk %s/%s because of %v", defs.PITRfsPrefix, file.Name, err)\n\t\t\tcontinue',
            'panic(err)',
        )

    template = (HERE / "main.go.tmpl").read_text()
    substitutions = {
        "OPLOG_IMPORT": '' if root else '"github.com/percona/percona-backup-mongodb/pbm/oplog"',
        "FALLBACK_FIELD": "" if version == "base" else ", NeedsStat: s.fallback",
        "RESYNC_HELPERS": helpers,
        "ROOT_PREFIX": "pbmPitr/" if root else "",
        "MEASURED_CODE": code,
        "EXPECTED_COUNT": "0" if root else "n",
        "KEEP_VIEW": "runtime.KeepAlive(stg)" if root else "",
    }
    for marker, value in substitutions.items():
        template = template.replace(marker, value)
    return template


def build(directory):
    for version, revision in REVISIONS.items():
        with tempfile.TemporaryDirectory(dir=directory) as tmp:
            checkout = Path(tmp)
            with tempfile.TemporaryFile() as archive:
                subprocess.run(["git", "archive", revision], cwd=REPO_ROOT, stdout=archive, check=True)
                archive.seek(0)
                subprocess.run(["tar", "-xf", "-"], stdin=archive, cwd=checkout, check=True)
            source = (checkout / "pbm/resync/rsync.go").read_text()
            for phase in ("pitr", "root"):
                main = checkout / "measure.go"
                main.write_text(generate(source, version, phase == "root"))
                binary = directory / f"{version}-{phase}"
                subprocess.run(["go", "build", "-mod=vendor", "-o", binary, main],
                               cwd=checkout, check=True)


def measure(directory, phase, count, version, kind, output):
    binary = directory / f"{version}-{phase}"
    rows = []
    expected = 0 if phase == "root" or (version != "base" and kind == "listed") else 2 * count
    for _ in range(3):
        line = subprocess.check_output([binary, str(count), kind], env=ENV, text=True).strip()
        peak, allocated, stats = map(int, line.split()[2:])
        if stats != expected:
            raise RuntimeError(f"{version} {phase} expected {expected} stat calls, got {stats}")
        print(version, line, file=output, flush=True)
        rows.append((peak, allocated))
    medians = [round(statistics.median(values) / 2**20, 2) for values in zip(*rows)]
    print(phase, count, version, kind, *medians, expected, flush=True)


def main():
    if len(sys.argv) != 2:
        sys.exit("Usage: python3 run.py NEW_OUTPUT_DIRECTORY")
    output = Path(sys.argv[1])
    output.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp)
        build(directory)
        print("phase objects version mode peak_MiB allocated_MiB stat_calls")
        with (output / "results.txt").open("w") as results:
            for count in (10000, 100000, 1000000):
                for version in REVISIONS:
                    measure(directory, "pitr", count, version, "listed", results)
                for version in ("patch", "optimized"):
                    measure(directory, "pitr", count, version, "fallback", results)
        with (output / "root-results.txt").open("w") as results:
            for version in REVISIONS:
                measure(directory, "root", 1000000, version, "listed", results)


if __name__ == "__main__":
    main()
