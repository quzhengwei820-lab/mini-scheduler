#!/bin/sh
# Build the official scheduler for an arm64 kind node. Uses Go's configured proxy.
set -eu
if [ "$#" -ne 1 ] || [ -z "$1" ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY" >&2
    exit 2
fi
export GOWORK=off
python3 - "$1" <<'PY'
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import textwrap

dest = Path(sys.argv[1]).resolve()
version = "volcano.sh/volcano@v1.11.2"
expected = "h1:ZEBV7GnVG1TIxyIQjej3t29oV1PPhwPRrx0b/7Cxypo="
# Keep go mod download outside any caller's go.mod.
with tempfile.TemporaryDirectory() as tmp:
    info = json.loads(subprocess.check_output(
        ["go", "mod", "download", "-json", version], cwd=tmp))
if info.get("Sum") != expected:
    raise SystemExit("Unexpected Go module checksum for " + version)

src = Path(info["Dir"])
manifest = (src / "installer/volcano-development.yaml").read_text()
docs = re.split(r"^---\n", manifest, flags=re.M)
crds = []
for name in ("podgroups.scheduling", "queues.scheduling", "numatopologies.nodeinfo"):
    doc, = [d for d in docs if "\nkind: CustomResourceDefinition\n" in d
            and f"\n  name: {name}.volcano.sh\n" in d]
    crds.append(doc + "---\n")
marker = "\n  volcano-scheduler.conf: |\n"
config, = [textwrap.dedent(d.split(marker, 1)[1]) for d in docs if marker in d]

(dest / "volc").mkdir(parents=True, exist_ok=True)
subprocess.run(["go", "build", "-mod=readonly", "-o", str(dest / "vc-scheduler"),
                "./cmd/scheduler"], cwd=src, check=True,
               env=dict(os.environ, GOOS="linux", GOARCH="arm64", CGO_ENABLED="0"))
(dest / "volc/sched-crds.yaml").write_text("".join(crds))
(dest / "volc/scheduler.conf").write_text(config)
print(f"Prepared {version} (linux/arm64) in {dest}")
PY
