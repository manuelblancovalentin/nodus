"""Record the README demos: runs a real shell and the real panel in a pseudo-terminal, emulates the
screen with pyte, renders frames with Pillow and encodes GIFs with ffmpeg.

    pip install pyte pillow fonttools      # plus ffmpeg on PATH
    python docs/demo/record.py             # writes docs/imgs/demo-cli.gif, demo-watch.gif, *.png

Everything runs in a throw-away HOME (so the store is ~/.local/state/nodus there and paths in the
recording are short and anonymous). Jobs are cancelled and the store's units stopped at the end.
"""

from __future__ import annotations

import fcntl
import json
import os
import pty
import select
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import termios
import time

import pyte
from fontTools.ttLib import TTFont
from PIL import Image, ImageDraw, ImageFont

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
OUT = os.path.join(REPO, "docs", "imgs")

FONTS = [  # (regular, bold), then fallbacks for symbols
    ("/usr/share/fonts/adwaita-mono-fonts/AdwaitaMono-Regular.ttf",
     "/usr/share/fonts/adwaita-mono-fonts/AdwaitaMono-Bold.ttf"),
    ("/usr/share/fonts/google-noto-vf/NotoSansMono[wght].ttf",) * 2,
    ("/usr/share/fonts/google-noto-vf/NotoSansSymbols[wght].ttf",) * 2,
    ("/usr/share/fonts/google-noto/NotoSansSymbols2-Regular.ttf",) * 2,
]
SIZE = 15
FPS = 12

BG, FG = (30, 32, 40), (220, 223, 228)
ANSI = {  # one-dark-ish
    "black": (40, 44, 52), "red": (224, 108, 117), "green": (152, 195, 121), "brown": (229, 192, 123),
    "yellow": (229, 192, 123), "blue": (97, 175, 239), "magenta": (198, 120, 221), "cyan": (86, 182, 194),
    "white": (200, 204, 212),
}
BRIGHT = {k: tuple(min(255, int(c * 1.15) + 20) for c in v) for k, v in ANSI.items()}


class Fonts:
    def __init__(self):
        self.faces = []
        for paths in FONTS:
            if os.path.exists(paths[0]):
                cmap = TTFont(paths[0], fontNumber=0).getBestCmap()
                self.faces.append((ImageFont.truetype(paths[0], SIZE), ImageFont.truetype(paths[1], SIZE), cmap))
        reg = self.faces[0][0]
        self.w = round(reg.getlength("M"))
        asc, desc = reg.getmetrics()
        self.h = asc + desc + 3
        self.cache: dict = {}

    def get(self, ch: str, bold: bool):
        key = (ch, bold)
        if key not in self.cache:
            face = next((f for f in self.faces if ord(ch[0]) in f[2]), self.faces[0])
            self.cache[key] = face[1] if bold else face[0]
        return self.cache[key]


def color(c: str, default, bold=False):
    if c == "default":
        return default
    if c.startswith("bright"):
        return BRIGHT.get(c[6:], default)
    if c in ANSI:
        return BRIGHT[c] if bold and default is FG else ANSI[c]
    try:
        return tuple(int(c[i:i + 2], 16) for i in (0, 2, 4))
    except ValueError:
        return default


class Recorder:
    def __init__(self, argv, cols, rows, env, cwd, title):
        self.cols, self.rows, self.title = cols, rows, title
        self.screen = pyte.Screen(cols, rows)
        self.stream = pyte.ByteStream(self.screen)
        self.fonts = Fonts()
        self.frames: list[list] = []  # [image, duration_s]
        self.pid, self.fd = pty.fork()
        if self.pid == 0:
            os.chdir(cwd)
            os.execvpe(argv[0], argv, env)
        fcntl.ioctl(self.fd, termios.TIOCSWINSZ, struct.pack("HHHH", rows, cols, 0, 0))
        self.last_key = None
        self.shown_at = time.monotonic()  # when the newest frame appeared

    # -- driving
    def pump(self, seconds: float) -> None:
        end = time.monotonic() + seconds
        next_frame = time.monotonic()
        while True:
            now = time.monotonic()
            if now >= end:
                break
            r, _, _ = select.select([self.fd], [], [], max(0.0, min(end, next_frame) - now))
            if r:
                try:
                    data = os.read(self.fd, 65536)
                except OSError:
                    data = b""
                if data:
                    self.stream.feed(data)
            if time.monotonic() >= next_frame:
                self.capture()
                next_frame = time.monotonic() + 1 / FPS  # rendering can be slower than FPS: never catch up

    def type(self, text: str, cps: float = 18, then: float = 0.4) -> None:
        for ch in text:
            os.write(self.fd, ch.encode())
            self.pump(1 / cps)
        self.pump(then)

    def key(self, seq: str, then: float = 0.6) -> None:
        os.write(self.fd, seq.encode())
        self.pump(then)

    def run(self, cmd: str, wait: float = 1.5) -> None:
        self.type(cmd, then=0.3)
        self.key("\r", then=wait)

    # -- frames
    def snapshot_key(self):
        sc = self.screen
        return (tuple(tuple((c.data, c.fg, c.bg, c.bold, c.reverse) for c in (sc.buffer[y][x] for x in range(sc.columns)))
                      for y in range(sc.lines)), (sc.cursor.x, sc.cursor.y, sc.cursor.hidden))

    def capture(self) -> None:
        """Each frame lasts as long as it really was on screen, however long rendering takes."""
        now = time.monotonic()
        if self.frames:
            self.frames[-1][1] += now - self.shown_at
        self.shown_at = now
        key = self.snapshot_key()
        if key == self.last_key and self.frames:
            return
        self.last_key = key
        self.frames.append([self.render(), 0.0])

    def render(self) -> Image.Image:
        f, sc = self.fonts, self.screen
        pad, bar = 18, 34
        W, H = self.cols * f.w + 2 * pad, self.rows * f.h + 2 * pad + bar
        img = Image.new("RGB", (W + 40, H + 40), (246, 247, 249))
        d = ImageDraw.Draw(img)
        d.rounded_rectangle((20, 20, 20 + W, 20 + H), radius=12, fill=BG)
        d.rounded_rectangle((20, 20, 20 + W, 20 + bar + 6), radius=12, fill=(48, 51, 61))
        d.rectangle((20, 20 + bar - 6, 20 + W, 20 + bar), fill=(48, 51, 61))
        for i, c in enumerate(((255, 95, 87), (254, 188, 46), (40, 200, 64))):
            d.ellipse((38 + i * 22, 20 + bar / 2 - 6, 50 + i * 22, 20 + bar / 2 + 6), fill=c)
        tf = f.faces[0][0]
        d.text((20 + W / 2, 20 + bar / 2), self.title, fill=(170, 174, 184), font=tf, anchor="mm")
        ox, oy = 20 + pad, 20 + bar + pad
        for y in range(sc.lines):
            row = sc.buffer[y]
            wide = []  # two-cell markers, drawn after the row's backgrounds
            for x in range(sc.columns):
                c = row[x]
                fg, bg = color(c.fg, FG, c.bold), color(c.bg, BG)
                if c.reverse:
                    fg, bg = bg, fg
                px, py = ox + x * f.w, oy + y * f.h
                if bg != BG:
                    d.rectangle((px, py, px + f.w - 1, py + f.h - 1), fill=bg)
                ch = c.data
                if ch in EMOJI:
                    wide.append((ch, px, py, fg, c.bold))
                elif ch and ch != " ":
                    self._glyph(d, ch, px, py, fg, c.bold)
            for args in wide:
                self._glyph(d, *args)
        if not sc.cursor.hidden and self.title.startswith("$"):
            px, py = ox + sc.cursor.x * f.w, oy + sc.cursor.y * f.h
            d.rectangle((px, py + 1, px + f.w - 1, py + f.h - 2), fill=(200, 204, 212))
        return img

    def _glyph(self, d, ch, px, py, fg, bold):
        f = self.fonts
        # box drawing: draw lines so borders join seamlessly
        box = BOX.get(ch)
        if box:
            cx, cy = px + f.w // 2, py + f.h // 2
            w = max(3, f.h // 6) if ch in HEAVY else 1  # heavy lines: progress bars
            if "l" in box:
                d.line((px, cy, cx, cy), fill=fg, width=w)
            if "r" in box:
                d.line((cx, cy, px + f.w, cy), fill=fg, width=w)
            if "u" in box:
                d.line((cx, py, cx, cy), fill=fg, width=w)
            if "d" in box:
                d.line((cx, cy, cx, py + f.h), fill=fg, width=w)
            return
        if ch in EMOJI:  # the recap's markers, drawn: the fonts here have no colour emoji
            fill, mark = EMOJI[ch]
            x0, y0, s = px + 1, py + 2, f.h - 4
            if mark == "o":
                d.ellipse((x0, y0, x0 + s, y0 + s), fill=fill)
            elif mark == "v":
                d.rounded_rectangle((x0, y0, x0 + s, y0 + s), radius=3, fill=fill)
                d.line((x0 + s * .22, y0 + s * .52, x0 + s * .42, y0 + s * .72, x0 + s * .78, y0 + s * .3),
                       fill=(255, 255, 255), width=2)
            else:
                d.line((x0 + 2, y0 + 2, x0 + s - 2, y0 + s - 2), fill=fill, width=3)
                d.line((x0 + 2, y0 + s - 2, x0 + s - 2, y0 + 2), fill=fill, width=3)
            return
        if ch in "▁▂▃▄▅▆▇█":
            frac = ("▁▂▃▄▅▆▇█".index(ch) + 1) / 8
            d.rectangle((px, py + f.h * (1 - frac), px + f.w - 1, py + f.h - 1), fill=fg)
            return
        d.text((px, py + 1), ch, fill=fg, font=f.get(ch, bold))

    def save_gif(self, path: str, scale: float = 1.0) -> None:
        tmp = tempfile.mkdtemp(prefix="nodus-demo-")
        lines = []
        for i, (im, dur) in enumerate(self.frames):
            p = os.path.join(tmp, f"f{i:05d}.png")
            if scale != 1.0:
                im = im.resize((int(im.width * scale), int(im.height * scale)), Image.LANCZOS)
            im.save(p)
            lines += [f"file '{p}'", f"duration {max(dur, 0.02):.3f}"]
        lines.append(f"file '{p}'")
        with open(os.path.join(tmp, "list.txt"), "w") as fh:
            fh.write("\n".join(lines) + "\n")
        subprocess.run(["ffmpeg", "-loglevel", "error", "-y", "-f", "concat", "-safe", "0", "-i",
                        os.path.join(tmp, "list.txt"), "-vf",
                        "split[a][b];[a]palettegen=stats_mode=full:max_colors=128[p];"
                        "[b][p]paletteuse=dither=none:diff_mode=rectangle", "-loop", "0", path], check=True)
        shutil.rmtree(tmp)

    def save_png(self, path: str, index: int = -1) -> None:
        self.frames[index][0].save(path, optimize=True)

    def close(self) -> None:
        """Stop the child: SIGHUP (an interactive bash ignores SIGTERM), then SIGKILL after 5 s."""
        for sig in (signal.SIGHUP, signal.SIGTERM, signal.SIGKILL):
            try:
                os.kill(self.pid, sig)
            except ProcessLookupError:
                return
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                try:
                    if os.waitpid(self.pid, os.WNOHANG)[0]:
                        return
                except ChildProcessError:
                    return
                time.sleep(0.05)


BOX = {"─": "lr", "━": "lr", "│": "ud", "┃": "ud", "┌": "rd", "┐": "ld", "└": "ru", "┘": "lu",
       "├": "udr", "┤": "udl", "┬": "lrd", "┴": "lru", "┼": "lrud", "╭": "rd", "╮": "ld", "╰": "ru",
       "╯": "lu", "┏": "rd", "┓": "ld", "┗": "ru", "┛": "lu", "╴": "l", "╶": "r", "╵": "u", "╷": "d",
       "╸": "l", "╺": "r",
       "▔": "", "▁": ""}
BOX = {k: v for k, v in BOX.items() if v}
HEAVY = set("━┃┏┓┗┛╸╺")
EMOJI = {"✅": ((88, 181, 74), "v"), "❌": ((224, 82, 82), "x"), "🔵": ((64, 140, 235), "o")}


# --------------------------------------------------------------------------- scenes


def environment(home: str) -> dict:
    env = {k: v for k, v in os.environ.items() if k in ("PATH", "XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS",
                                                       "LANG", "LC_ALL")}
    env.update(HOME=home, TERM="xterm-256color", COLORTERM="truecolor", NODUS_PROJECT="vision",
               PS1="$ ", PATH=os.path.dirname(sys.executable) + ":" + env.get("PATH", "/usr/bin:/bin"),
               LANG=env.get("LANG", "C.UTF-8"), PYTHONDONTWRITEBYTECODE="1")
    return env


def scene_cli(home: str, proj: str) -> Recorder:
    r = Recorder(["bash", "--norc", "--noprofile"], 100, 32, environment(home), proj, "$ nodus")
    r.pump(0.5)
    r.key("clear\r", then=0.3)
    r.frames.clear()
    r.run("nodus submit -n prep -- python prep.py", 0.9)
    r.run("nodus submit -n train --after prep -- python train.py --epochs 3", 0.9)
    r.run("nodus submit -n report --when 'ok(train) || failed(prep)' -- python report.py", 1.2)
    r.run("nodus ls", 2.5)
    r.run("cat sweep.toml", 3.0)
    r.run("nodus slots 3", 1.5)
    r.run("nodus submit < sweep.toml", 1.0)
    r.run("clear", 0.3)
    r.run("nodus ls --all", 3.5)
    r.run("nodus tree sweep", 3.5)
    r.run("nodus wait --any sweep/train", 1.0)
    r.pump(9.0)                    # returns when the first training run ends
    r.run("nodus logs -n 4 train", 3.5)
    r.run("clear", 0.3)
    r.run("nodus submit -n publish --when 'delay(ok(report), \"10m\")' --on-end 'echo done >> ended.txt' -- python report.py", 1.2)
    r.run("nodus show publish | grep condition", 3.0)
    r.run("nodus stats --hist wall --bins 6", 4.0)
    r.run("nodus recap --since 5m", 4.0)
    return r


def scene_watch(home: str, proj: str) -> Recorder:
    env = environment(home)
    r = Recorder(["nodus", "watch"], 150, 42, env, proj, "nodus watch")
    r.pump(4.5)                    # what ended while you were away
    r.key("\x1b", 2.5)             # any key closes it; the first running job, its log streaming
    for _ in range(3):
        r.key("\x1b[B", 0.45)      # down, to publish: its details show the delay it waits for
    r.pump(2.5)
    r.key("\x1b[B", 0.6)           # the sweep flow
    r.key("p", 2.5)                # processes of all its running tasks
    r.key("g", 2.5)                # its graph
    r.key("\x1b[B", 0.6)           # first training task
    r.key("l", 3.0)                # live log
    r.mark = len(r.frames)         # the still for the guide: a training run's log streaming
    r.key("p", 2.5)                # its process tree
    r.key("l", 0.6)
    r.type("/lr=0.0", cps=8, then=1.2)  # filter
    r.key("\r", 0.8)
    r.key("\x1b[B", 2.5)
    r.key("\x1b", 1.2)             # clear filter
    r.key("k", 2.0)                # cancel: confirmation
    r.key("n", 1.0)
    r.key("a", 2.0)                # active only
    r.key("a", 1.5)
    r.key("2", 3.5)                # stats: how jobs ended, per project
    r.key("m", 4.5)                # run time
    r.key("3", 3.5)                # the stores you use, with their projects
    r.key("1", 2.0)                # back to the jobs
    return r


def prepare(env: dict, proj: str) -> None:
    """Jobs that are running/queued when the panel scene starts."""
    def nodus(*args, stdin=None):
        subprocess.run(["nodus", *args], env=env, cwd=proj, check=True, stdout=subprocess.DEVNULL,
                       input=stdin, text=True)
    nodus("slots", "6")
    nodus("recap")                 # "last looked": now; what ends from here on is in the recap
    nodus("submit", "-q", "-p", "audio", "-n", "align", "--", "sh", "-c", "sleep 1; exit 2")
    for i, secs in enumerate((0.6, 1.2, 1.8, 2.5, 3.2)):  # finished work, for the recap and the stats
        nodus("submit", "-q", "-p", "audio", "-n", f"transcribe-{i}", "--", "python", "-c",
              f"import time; t=time.time()\nwhile time.time()-t<{secs}: pass")
        nodus("submit", "-q", "-p", "audio", "-n", f"denoise-{i}", "--", "sleep", str(secs))
    history = ["@audio/align"] + [f"@audio/{n}-{i}" for n in ("transcribe", "denoise") for i in range(5)]
    subprocess.run(["nodus", "wait", *history], env=env, cwd=proj, stdout=subprocess.DEVNULL,
                   stderr=subprocess.DEVNULL)  # all ended before the panel opens (align fails on purpose)
    nodus("submit", "-n", "prep", "--", "python", "prep.py")
    nodus("submit", "-n", "evaluate-checkpoint-epoch-40-with-test-time-augmentation", "--after", "prep",
          "--", "python", "train.py", "--lr", "0.02", "--epochs", "30")
    nodus("submit", "-n", "baseline", "-s", "ablation", "--", "python", "train.py", "--lr", "0.05", "--epochs", "30")
    nodus("submit", "-n", "nightly", "--when", 'ok(prep) && after("23:30")', "--", "python", "report.py")
    with open(os.path.join(proj, "sweep.toml")) as fh:
        text = fh.read().replace("--epochs 4", "--epochs 40").replace('when = "done(train)"', 'after = ["train"]')
    nodus("submit", "-P", "2", stdin=text)
    nodus("submit", "-n", "export", "--after", "sweep/compare", "--", "python", "report.py")
    nodus("submit", "-n", "publish", "--when", 'delay(ok(export), "10m")', "--", "python", "report.py")
    nodus("submit", "-n", "lint", "--", "sh", "-c", "echo checking; exit 3")
    time.sleep(5)


def cleanup(home: str) -> None:
    sys.path.insert(0, os.path.join(REPO, "src"))
    from nodus import api
    from nodus.store import Store

    h = os.path.join(home, ".local", "state", "nodus")
    if not os.path.exists(os.path.join(h, "store.json")):
        return
    st = Store(h)
    st.refresh_active()
    active = [r["id"] for r in st.db.execute("SELECT id FROM jobs WHERE kind='task' AND state IN "
                                             "('waiting','starting','running','stopping','running_unsupervised')")]
    if active:
        api.cancel(active, st)
    sid = json.load(open(os.path.join(h, "store.json")))["store_id"]
    subprocess.run(["systemctl", "--user", "stop", f"nodus-{sid}-*"], capture_output=True)
    subprocess.run(["systemctl", "--user", "reset-failed", f"nodus-{sid}-*"], capture_output=True)


def main() -> None:
    os.makedirs(OUT, exist_ok=True)
    which = sys.argv[1:] or ["cli", "watch"]
    for name in which:
        home = tempfile.mkdtemp(prefix="nodus-demo-home-")
        proj = os.path.join(home, "vision")
        shutil.copytree(os.path.join(HERE, "project"), proj)
        try:
            if name == "cli":
                r = scene_cli(home, proj)
                r.save_gif(os.path.join(OUT, "demo-cli.gif"), scale=0.8)
                r.close()
            else:
                prepare(environment(home), proj)
                r = scene_watch(home, proj)
                r.save_png(os.path.join(OUT, "watch.png"), index=r.mark - 1)
                r.save_gif(os.path.join(OUT, "demo-watch.gif"), scale=0.7)
                r.key("q", 0.5)
                r.close()
        finally:
            cleanup(home)
        print(f"{name}: {len(r.frames)} frames")


if __name__ == "__main__":
    main()
