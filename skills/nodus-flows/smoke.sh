#!/usr/bin/env bash
# Smoke test of skills/nodus-flows/SKILL.md: runs the commands of the skill with the real nodus in a scratch store (NODUS_HOME). Writes nothing outside the scratch folder, needs no sudo, takes a few seconds.
#   NODUS_BIN=/path/to/nodus bash skills/nodus-flows/smoke.sh        (default: `nodus` on PATH; "skip" and exit 0 when it is not installed)
set -u
NODUS=${NODUS_BIN:-$(command -v nodus 2>/dev/null || true)}
[ -x "${NODUS:-}" ] || { echo "skip nodus is not installed on this machine"; exit 0; }
S=$(mktemp -d); trap 'rm -rf "$S"' EXIT
export NODUS_HOME="$S/store" NODUS_PROJECT=demo PATH="$(dirname "$NODUS"):$PATH"; cd "$S" || exit 1
fail=0
is() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1: got '$2', wanted '$3'"; fail=1; fi; }
state() { nodus show --json "$1" | /usr/bin/python3 -I -c 'import json,sys; print(json.load(sys.stdin)["status"]["state"])'; }
cat > sweep.toml <<'T'
name = "sweep"
max_parallel = 2
[defaults]
time_limit = "1m"
[[task]]
name = "prep"
cmd = ["true"]
[[task]]
name = "train"
cmd = "echo lr={lr} seed={seed}"
matrix = { lr = [0.1, 0.01], seed = [1, 2] }
after = ["prep"]
[[task]]
name = "report"
cmd = "echo report"
when = "done(train) && !failed(prep)"
T
nodus submit -q --json < sweep.toml >/dev/null; nodus wait -q sweep; is "the flow succeeds" $? 0
is "the matrix makes four tasks" "$(nodus ls -a --json | grep -o '"train\[[^"]*"' | sort -u | wc -l)" 4
is "one run is picked by its values" "$(nodus logs sweep/train:lr=0.1,seed=2)" "lr=0.1 seed=2"
nodus submit -q -n bad -- false >/dev/null; nodus submit -q -n needs --after bad -- true >/dev/null; nodus submit -q -n cleanup --when '!ok(bad)' -- true >/dev/null; nodus submit -q -n other --after-fail cleanup -- true >/dev/null
nodus wait -q cleanup; nodus wait -q needs; is "a failed dependency gives 123" $? 123
is "its state" "$(state needs)" dependency_failed
is "an untaken branch is skipped" "$(nodus wait -q other; state other)" skipped
nodus submit --after no_such_job -- true >/dev/null 2>&1; is "an unknown name is refused" $? 2
exit $fail
