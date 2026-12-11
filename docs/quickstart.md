# Quick start (two minutes)

Install nodus first ([install.md](install.md)). Every command below runs as written, and the test
suite runs this page (`tests/test_docs.py`) against a throw-away store.

**1. Check your machine.** `doctor` says which isolation tier you get and why, and whether your
jobs survive when you log out.

```bash
nodus doctor
```

On a server, read its *linger* line before you rely on a job outliving your SSH session. With
linger off, systemd stops your user manager after your last session ends, and every tier A job
with it. Turn it on with `loginctl enable-linger`. Most systems let you do that for yourself; if
it is refused, ask an administrator.

**2. Run a job, then one that waits for it.** nodus detaches them, so don't add `&` or `nohup`.

```bash
nodus submit -n prep -- sh -c 'echo preparing; sleep 2; echo ready'
nodus submit -n train --after prep -- sh -c 'for i in 1 2 3; do nodus progress $i/3; sleep 1; done; echo trained'
nodus ls
```

`train` waits until `prep` succeeds. If `prep` failed, `train` would never start: it would end
as `dependency_failed`.

**3. Follow and inspect.**

```bash
nodus wait train
nodus show train
nodus logs train
```

`wait` exits 0 only if the job succeeded. `show` gives the evidence behind the state, the
attempts and the CPU and wall time.

**4. The same from Python.**

```bash
python - <<'EOF'
import nodus

with nodus.JobManager():
    a = nodus.submit(["sh", "-c", "exit 3"], name="fails")
    b = nodus.submit("echo cleanup", name="cleanup", when=a.done)  # runs whatever a's outcome
    print(a.wait()["state"], b.wait()["state"])  # failed succeeded
EOF
```

**5. Open the panel** with `nodus` (no arguments) in a terminal. `q` quits. See
[the monitor panel](https://github.com/manuelblancovalentin/nodus#the-monitor-panel).

Next:
- [conditions](https://github.com/manuelblancovalentin/nodus#conditions-jobs-that-start-on-logic)
  and [flows](https://github.com/manuelblancovalentin/nodus#flows-a-whole-graph-as-one-job);
- [states, failures and reruns](states.md);
- [observing processes you started before nodus](observation.md);
- the [CLI reference](reference/cli.md).
