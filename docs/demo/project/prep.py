"""Demo: data preparation. Reports plain progress (3/4) through nodus."""
import time

import nodus

for i, step in enumerate(["download", "decode", "resize", "shard"], 1):
    time.sleep(0.6)
    print(f"[prep] {step:<8} {i}/4", flush=True)
    nodus.progress(i, 4, message=step)
print("[prep] wrote 12 shards to data/", flush=True)
