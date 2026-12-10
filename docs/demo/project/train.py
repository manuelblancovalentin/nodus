"""Demo: a training run with three milestones (load, train, evaluate) reported to nodus, and
some CPU and memory to show. Outside nodus the progress calls do nothing."""
import argparse
import math
import random
import time

import nodus

ap = argparse.ArgumentParser()
ap.add_argument("--lr", type=float, default=0.01)
ap.add_argument("--epochs", type=int, default=6)
ap.add_argument("--steps", type=int, default=8)
a = ap.parse_args()

nodus.steps("load", "train", "evaluate")
chunks = []
for i in range(1, 6):  # load: some memory to show
    chunks.append(bytearray(int(24 * 2**20 * min(1.0, 0.02 / a.lr + 0.5))))
    time.sleep(0.2)
    nodus.progress(i / 5, step="load")
random.seed(int(a.lr * 1e4))
loss = 2.3
total = a.epochs * a.steps
for epoch in range(1, a.epochs + 1):
    for step in range(1, a.steps + 1):
        t = time.time()
        while time.time() - t < 0.25:  # some CPU to show
            math.sqrt(random.random())
        time.sleep(0.15)
        loss *= 1 - a.lr * 4 * random.uniform(0.5, 1.5)
        bar = "#" * step + "." * (a.steps - step)
        print(f"epoch {epoch}/{a.epochs} [{bar}] loss={loss:.4f} lr={a.lr}", flush=True)
        nodus.progress((epoch - 1) * a.steps + step, total, step="train", message=f"epoch {epoch}, loss {loss:.3f}")
    print(f"epoch {epoch} done: val_acc={1 - loss / 3:.3f}", flush=True)
for i in range(1, 4):
    time.sleep(0.4)
    nodus.progress(i, 3, step="evaluate")
print("saved checkpoints/model.pt", flush=True)
