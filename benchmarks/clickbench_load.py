#!/usr/bin/env python3
"""Load ClickBench `hits` into FlareDB through the REPL and build the star-tree index (FLA-218).

FlareDB's `.load` and `.index` exist only in the REPL, and the REPL starts only when stdin
is a terminal (otherwise the binary runs as a server with no REPL). This script therefore
runs the binary under a pseudo-terminal, sends one REPL command at a time, waits for the
next `sql> ` prompt, and logs the time and the process RSS after each command.

Usage:
  clickbench_load.py --binary BIN --data-dir DIR --parquet-dir DIR --table-config FILE \
      [--index-file FILE] [--files 100] \
      [-- extra flaredb flags, e.g. --memory-limit 18G ...]

  --table-config a FlareDB table config (schema plus bloom and inverted columns), created with
                 `.table FILE` before the loads, so every segment gets those indexes.
  --index-file   a file holding the star-tree JSON for `.index hits set '<json>'`; it is set
                 after every file is loaded, and the script waits until every segment is indexed.

The script ends with `.quit`, which makes FlareDB flush and exit.
"""
import argparse
import fcntl
import os
import pty
import re
import select
import struct
import subprocess
import sys
import termios
import time

PROMPT = b"sql> "


def rss_mb(pid):
    try:
        out = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
        return int(out) // 1024
    except (ValueError, OSError):
        return -1


class Repl:
    def __init__(self, argv):
        self.pid, self.fd = pty.fork()
        if self.pid == 0:
            os.execv(argv[0], argv)
        # A wide terminal, so the REPL does not wrap the echo of a long command.
        fcntl.ioctl(self.fd, termios.TIOCSWINSZ, struct.pack("HHHH", 50, 2000, 0, 0))
        self.peak_rss = 0

    def read_until_prompt(self, timeout):
        buf = getattr(self, "pending", b"")
        self.pending = b""
        deadline = time.time() + timeout
        while time.time() < deadline:
            # Prompt on the last line (a prompt followed by the echoed Enter has a line break
            # after it, so it is not the last line), then wait for quiet.
            if PROMPT in buf.rsplit(b"\r\n", 1)[-1] and not select.select([self.fd], [], [], 0.5)[0]:
                return buf.decode(errors="replace")
            ready, _, _ = select.select([self.fd], [], [], 5)
            if ready:
                try:
                    chunk = os.read(self.fd, 65536)
                except OSError:
                    break
                if not chunk:
                    break
                buf += chunk
            self.peak_rss = max(self.peak_rss, rss_mb(self.pid))
        raise TimeoutError(f"no prompt within {timeout}s; output tail: {buf[-500:]!r}")

    def run(self, command, timeout=3600):
        start = time.time()
        # Send in small pieces and drain the echo meanwhile: the REPL redraws the whole line
        # on every key, so a long command (the `.create` schema) fills the pty output buffer
        # and deadlocks both sides if the output is not read while writing.
        data = command.encode() + b"\n"
        drained = b""
        for off in range(0, len(data), 128):
            os.write(self.fd, data[off:off + 128])
            while select.select([self.fd], [], [], 0.02)[0]:
                drained += os.read(self.fd, 1 << 20)
        self.pending = drained
        out = self.read_until_prompt(timeout)
        self.peak_rss = max(self.peak_rss, rss_mb(self.pid))
        return out, time.time() - start


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--parquet-dir", required=True)
    ap.add_argument("--table-config", required=True)
    ap.add_argument("--index-file")
    ap.add_argument("--files", type=int, default=100)
    ap.add_argument("--table", default="hits")
    ap.add_argument("--index-timeout", type=int, default=6 * 3600)
    ap.add_argument("extra", nargs="*")
    args = ap.parse_args()

    argv = [args.binary, "--data-dir", args.data_dir] + args.extra
    print(f"start: {' '.join(argv)}", flush=True)
    repl = Repl(argv)
    banner = repl.read_until_prompt(600)
    print(banner.strip().splitlines()[0] if banner.strip() else "(no banner)", flush=True)

    def step(cmd, timeout=3600):
        out, secs = repl.run(cmd, timeout)
        text = re.sub(r"\x1b\[[0-9;?]*[a-zA-Z]", "", out).replace("\r", "").strip()
        lines = [l for l in text.splitlines() if l.strip() and not l.startswith("sql>") and not l.startswith(".")]
        shown = cmd if len(cmd) < 120 else cmd[:117] + "..."
        print(f"[{secs:8.1f}s rss={rss_mb(repl.pid)}MB] {shown} -> {' | '.join(lines[-3:])}", flush=True)
        if any(re.search(r"(?i)\berror\b|failed|not found|unsupported", l) for l in lines):
            raise SystemExit(f"command failed: {cmd}\n{text}")
        return text

    step(f".table {args.table_config}")
    step(f".bloom {args.table}  show")
    step(f".inverted {args.table} show")

    t0 = time.time()
    for i in range(args.files):
        step(f".load {args.parquet_dir}/hits_{i}.parquet {args.table}")
    print(f"load finished in {time.time() - t0:.0f}s, peak RSS {repl.peak_rss} MB", flush=True)
    step(".tables")

    if args.index_file:
        cfg = " ".join(open(args.index_file).read().split())
        t1 = time.time()
        step(f".index {args.table} set '{cfg}'")
        while True:
            status = step(f".index {args.table} status")
            m = re.search(r"Star-tree: (\d+) segments total, (\d+) indexed", status)
            pending = re.search(r"Index builds: (\d+) pending", status)
            if m and pending and m.group(1) == m.group(2) and pending.group(1) == "0":
                break
            if time.time() - t1 > args.index_timeout:
                raise SystemExit("index build did not finish in time")
            time.sleep(60)
        print(f"index finished in {time.time() - t1:.0f}s, peak RSS {repl.peak_rss} MB", flush=True)

    os.write(repl.fd, b".quit\n")
    deadline = time.time() + 600
    while time.time() < deadline:  # drain the output so the exiting process never blocks on it
        if select.select([repl.fd], [], [], 5)[0]:
            try:
                if not os.read(repl.fd, 65536):
                    break
            except OSError:
                break
    try:
        os.waitpid(repl.pid, 0)
    except ChildProcessError:
        pass
    print("flaredb exited", flush=True)


if __name__ == "__main__":
    main()
