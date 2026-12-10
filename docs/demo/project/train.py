"""Demo: a training run that prints progress and uses some CPU and memory."""
import argparse
import math
import random
import time

ap = argparse.ArgumentParser()
ap.add_argument("--lr", type=float, default=0.01)
ap.add_argument("--epochs", type=int, default=6)
ap.add_argument("--steps", type=int, default=8)
a = ap.parse_args()

weights = bytearray(int(120 * 2**20 * min(1.0, 0.02 / a.lr + 0.5)))  # some memory to show
random.seed(int(a.lr * 1e4))
loss = 2.3
for epoch in range(1, a.epochs + 1):
    for step in range(1, a.steps + 1):
        t = time.time()
        while time.time() - t < 0.25:  # some CPU to show
            math.sqrt(random.random())
        time.sleep(0.15)
        loss *= 1 - a.lr * 4 * random.uniform(0.5, 1.5)
        bar = "#" * step + "." * (a.steps - step)
        print(f"epoch {epoch}/{a.epochs} [{bar}] loss={loss:.4f} lr={a.lr}", flush=True)
    print(f"epoch {epoch} done: val_acc={1 - loss / 3:.3f}", flush=True)
print("saved checkpoints/model.pt", flush=True)
