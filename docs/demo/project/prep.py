"""Demo: data preparation."""
import time

for i, step in enumerate(["download", "decode", "resize", "shard"], 1):
    time.sleep(0.6)
    print(f"[prep] {step:<8} {i}/4", flush=True)
print("[prep] wrote 12 shards to data/", flush=True)
