# nodus

> Run commands as supervised background jobs, grouped by project, with dependencies and a live monitor.
> Jobs can be named and referred to as paths: `name`, `scope/name`, `flow/task`, `flow/task:0`, or `@project/scope/name`.
> More information: <https://github.com/manuelblancovalentin/nodus>.

- Submit a named job in the background (prints its ID):

`nodus submit -n {{name}} -- {{command}} {{arguments}}`

- Submit a job that starts only after another one succeeds:

`nodus submit -n {{train}} --after {{prep}} -- {{python train.py}}`

- Submit a job with a boolean condition and a time window:

`nodus submit --when '{{ok(a) && !failed(b)}} && after("{{02:00}}")' -- {{command}}`

- Submit a whole graph of tasks (a flow) from a TOML or JSON file:

`nodus submit < {{path/to/flow.toml}}`

- Define 4 GPUs and run a job on 2 free ones (set in `CUDA_VISIBLE_DEVICES`):

`nodus resource add gpu --devices 0,1,2,3 --env CUDA_VISIBLE_DEVICES && nodus submit --needs gpu=2 -- {{python train.py}}`

- List active jobs of a project:

`nodus ls -p {{project}} -s active`

- Follow a job's output:

`nodus logs -f {{name}}`

- Cancel a job and its whole process tree:

`nodus cancel {{name}}`

- Report progress from inside a job (optionally per milestone):

`nodus progress {{3/10}} --step {{train}}`

- Start a job once another reports a state (`nodus progress --state ready` inside it):

`nodus submit --when 'state({{server}}, "{{ready}}")' -- {{command}}`

- Evaluate once a training job's loss stops improving (`nodus progress --metric loss=0.2` inside it):

`nodus submit --when 'plateau({{train}}, "loss")' -- {{command}}`

- Submit with a CPU-time budget for the whole process tree and a memory limit:

`nodus submit -n {{name}} --cpu-limit {{40h}} --memory-max {{8G}} -- {{command}}`

- Submit a tool that writes its own log file, then read that file:

`nodus submit -n {{name}} --also-log {{out/tool.log}} -- {{command}}`

`nodus logs {{name}} --file 1`

- Rerun a finished job (it waits for a free slot and its dependencies like a new job):

`nodus rerun {{name}}`

- Watch without affecting anything, and without opening any job output (blinded experiments):

`nodus --progress-only watch`

- Observe a process started outside nodus (never signalled; outcome from its owner's record, else unknown):

`nodus adopt {{pid}} -n {{name}} --completion-file {{done.json}} --progress-from tqdm`

- Observe a blinded experiment without recording its command, directory or output:

`nodus adopt {{pid}} --blind -p {{project}} -n {{name}} --progress-file {{state.json}}`

- Show where this installation keeps its man page, tldr page and agent skills:

`nodus paths`

- Wait for a job and everything that runs after it, then exit with the first failure's code:

`nodus wait --tree {{job}}`

- Run a command once a job ends, however it ends:

`nodus submit --on-end '{{notify-send "done"}}' -- {{command}}`

- Show what ended since you last looked:

`nodus recap`

- Show run-time histograms of finished jobs per project:

`nodus stats --hist wall --by project`

- List the stores you have used, with each project's job counts:

`nodus stores --projects`

- Open the live monitor panel:

`nodus`
