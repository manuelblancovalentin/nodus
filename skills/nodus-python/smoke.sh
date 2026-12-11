#!/usr/bin/env bash
# Smoke test of skills/nodus-python/SKILL.md: runs the commands of the skill with the real nodus in a scratch store (NODUS_HOME). Writes nothing outside the scratch folder, needs no sudo, takes a few seconds.
#   NODUS_BIN=/path/to/nodus bash skills/nodus-python/smoke.sh        (default: `nodus` on PATH; "skip" and exit 0 when it is not installed)
set -u
NODUS=${NODUS_BIN:-$(command -v nodus 2>/dev/null || true)}
[ -x "${NODUS:-}" ] || { echo "skip nodus is not installed on this machine"; exit 0; }
S=$(mktemp -d); trap 'rm -rf "$S"' EXIT
export NODUS_HOME="$S/store" NODUS_PROJECT=demo PATH="$(dirname "$NODUS"):$PATH"; cd "$S" || exit 1
fail=0
is() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1: got '$2', wanted '$3'"; fail=1; fi; }
state() { nodus show --json "$1" | /usr/bin/python3 -I -c 'import json,sys; print(json.load(sys.stdin)["status"]["state"])'; }
PY=$(head -1 "$(readlink -f "$NODUS")" | sed 's/^#!//; s/ .*//')       # the interpreter nodus itself runs on: it can import nodus
out=$("$PY" -I - <<'P'
import nodus
from nodus import JobManager, Project, Scope
with JobManager():
    with Project("vision"):
        with Scope("sweep", time_limit="1m"):
            prep = nodus.submit(["true"], name="prep")
            check = nodus.submit("exit 1", name="check")
            train = nodus.submit("echo trained", name="train", when=prep & ~check)
            print(train.wait(timeout=60)["state"], train.ref, train.logs().strip())
try:
    bool(prep)
except TypeError:
    print("TypeError")
P
)
is "conditions, scopes and logs from Python" "$(sed -n 1p <<<"$out")" "succeeded @vision/sweep/train trained"
is "a job used as a Python truth value is refused" "$(sed -n 2p <<<"$out")" TypeError
exit $fail
