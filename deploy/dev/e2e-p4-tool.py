#!/usr/bin/env python3
"""Probes and searches of deploy/dev/e2e-p4-env.sh, on the host and in a sandbox.

Standard library only. Nothing here prints a value it looked for: variables and
files come out as SHA-256, matches as labels and counts, processes by name. What
to look for arrives in a file or on standard input, never as an argument.

  door-tcp   tries a TCP address until an SSH server answers
  door-http  tries a request until it is answered as wanted
  vmwatch    follows the node's record of one VM and of its network (root)
  find       counts the files under some paths that hold each text of a list
  vars       the SHA-256 of variables of this process
  files      the SHA-256, link target and file system of paths
  environ    root's processes that have a variable in their environment (root),
             once or in a loop, and the file helpers it saw
  many       starts many processes with long names and waits
  otlp       a telemetry receiver over TLS: answers 503 to the first requests
             of each path, keeps the bodies (gunzipped) and the SHA-256 of one
             header, never its value
"""

import argparse
import base64
import gzip
import hashlib
import http.client
import http.server
import json
import os
import signal
import socket
import ssl
import stat
import sys
import threading
import time
import urllib.parse

SO_MARK = 36


def now_ms():
    return time.time_ns() // 1_000_000


# --- doors -------------------------------------------------------------------
# A door is tried again and again. Each try is one line "START END RESULT" in
# unix milliseconds; the first RESULT "open" ends the program with status 0.
# Status 3 means the stop file appeared first, 4 that the time was up.


def knock(attempt, args):
    deadline = time.monotonic() + args.max
    with open(args.out, "w", encoding="utf-8") as out:
        while time.monotonic() < deadline:
            if os.path.exists(args.stop):
                return 3
            start = now_ms()
            result = attempt()
            print(start, now_ms(), result, file=out, flush=True)
            if result == "open":
                return 0
            time.sleep(args.interval)
    return 4


def door_tcp(args):
    def attempt():
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            if args.mark:
                s.setsockopt(socket.SOL_SOCKET, SO_MARK, args.mark)
            s.settimeout(args.timeout)
            try:
                s.connect((args.host, args.port))
            except TimeoutError:
                return "connect-timeout"
            except OSError as e:
                return "connect-errno-%d" % (e.errno or 0)
            try:
                data = s.recv(64)
            except TimeoutError:
                return "no-banner"
            except OSError as e:
                return "read-errno-%d" % (e.errno or 0)
            return "open" if data.startswith(b"SSH-") else "not-ssh"

    return knock(attempt, args)


def door_http(args):
    with open(args.request, encoding="utf-8") as f:
        req = json.load(f)
    url = urllib.parse.urlsplit(req["url"])
    target = url.path or "/"
    if url.query:
        target += "?" + url.query
    context = None
    if url.scheme == "https":
        context = ssl.create_default_context(cafile=req["ca"])
    host, port = req["connect"]
    body = req.get("body")
    headers = {"Host": url.netloc, "Connection": "close", **req.get("headers", {})}

    def attempt():
        conn = http.client.HTTPConnection(host, port, timeout=args.timeout)
        try:
            conn.connect()
            if context is not None:
                conn.sock = context.wrap_socket(conn.sock, server_hostname=url.hostname)
            conn.request(req.get("method", "GET"), target, body=body, headers=headers)
            answer = conn.getresponse()
            data = answer.read(1 << 20)
        except TimeoutError:
            return "waiting"
        except (OSError, http.client.HTTPException) as e:
            return "error-" + type(e).__name__
        finally:
            conn.close()
        if answer.status != req["status"]:
            return "http-%d" % answer.status
        return "open" if req["text"].encode() in data else "http-%d-other-text" % answer.status

    return knock(attempt, args)


# --- the node's records ------------------------------------------------------
# One line per change:
#   TIME QEMU_PID READY_SINCE FENCED_AT HELD SSH_PORT GUEST_IP
# with 0 or "-" for what is not there. vm.json can hold variables, so only these
# fields of it are ever read out.


def read_json(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def vm_line(data, sandbox):
    vm = read_json(os.path.join(data, "vms", sandbox, "vm.json")) or {}
    net = read_json(os.path.join(data, "net", sandbox + ".json")) or {}
    qemu = vm.get("qemu") or {}
    return "%d %d %d %s %d %s" % (
        qemu.get("pid", 0),
        vm.get("startedAtUnixMs", 0),
        vm.get("fencedAtUnixMs", 0),
        "held" if net.get("ingressHeld") else "open" if net else "-",
        net.get("sshPort", 0),
        net.get("guestIp", "-"),
    )


def vmwatch(args):
    deadline = time.monotonic() + args.max
    last = None
    with open(args.out, "w", encoding="utf-8") as out:
        while time.monotonic() < deadline and not os.path.exists(args.stop):
            line = vm_line(args.data, args.id)
            if line != last:
                print(now_ms(), line, file=out, flush=True)
                last = line
            time.sleep(0.02)
    return 0


# --- searches ----------------------------------------------------------------


def read_patterns(path, encoded):
    """Lines LABEL<TAB>TEXT. One label may have several texts."""
    with open(path, "rb") as f:
        raw = f.read()
    if encoded:
        raw = base64.b64decode(raw)
    out = []
    for line in raw.splitlines():
        if not line:
            continue
        label, tab, text = line.partition(b"\t")
        if not tab or len(text) < 8:
            raise SystemExit("a pattern has no label or is too short to search for")
        out.append((label.decode(), text))
    if not out:
        raise SystemExit("no patterns: the search would prove nothing")
    return out


def data_extents(fd, size):
    """The parts of a file that are not holes."""
    at = 0
    while at < size:
        try:
            start = os.lseek(fd, at, os.SEEK_DATA)
        except OSError:
            return
        end = os.lseek(fd, start, os.SEEK_HOLE)
        yield start, end
        at = end


def search_file(path, patterns):
    """The set of patterns (by index) in the file, and the bytes read."""
    found, read = set(), 0
    keep = max(len(text) for _, text in patterns) - 1
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        size = os.fstat(fd).st_size
        # A file of /proc or a tmpfs may not know holes; then it is one part.
        for start, end in list(data_extents(fd, size)) or [(0, size)]:
            at, tail = start, b""
            while at < end:
                chunk = os.pread(fd, min(1 << 22, end - at), at)
                if not chunk:
                    break
                at += len(chunk)
                read += len(chunk)
                window = tail + chunk
                for i, (_, text) in enumerate(patterns):
                    if i not in found and text in window:
                        found.add(i)
                tail = window[-keep:] if keep else b""
    finally:
        os.close(fd)
    return found, read


def find(args):
    patterns = read_patterns(args.patterns, args.b64)
    files = {label: [] for label, _ in patterns}
    total = count = unreadable = 0
    skip = os.path.realpath(args.skip) if args.skip else None

    def visit(path):
        nonlocal total, count, unreadable
        try:
            if not stat.S_ISREG(os.lstat(path).st_mode):
                return
            found, read = search_file(path, patterns)
        except OSError:
            unreadable += 1
            return
        total += read
        count += 1
        for label in {patterns[i][0] for i in found}:
            files[label].append(path)

    for root in args.root:
        if not os.path.lexists(root):
            raise SystemExit("nothing at %s: the search would prove nothing" % root)
        if not os.path.isdir(root):
            visit(root)
            continue
        for parent, dirs, names in os.walk(root):
            if skip:
                dirs[:] = [d for d in dirs if os.path.realpath(os.path.join(parent, d)) != skip]
            for name in names:
                visit(os.path.join(parent, name))
    for label, where in files.items():
        print("found", label, len(where), " ".join(where[:3]))
    print("searched", count, "files", total, "bytes", unreadable, "unreadable")
    return 0


def digest(data):
    return hashlib.sha256(data).hexdigest()


def show_vars(args):
    for name in args.name:
        value = os.environb.get(name.encode())
        print(name, "unset" if value is None else digest(value))
    return 0


def filesystem_of(path):
    best, kind = "", "-"
    with open("/proc/self/mountinfo", encoding="utf-8") as f:
        for line in f:
            fields = line.split()
            mount = fields[4].encode().decode("unicode_escape")
            inside = path == mount or path.startswith(mount.rstrip("/") + "/")
            if inside and len(mount) >= len(best):
                best, kind = mount, fields[fields.index("-") + 1]
    return kind


def show_files(args):
    for name in args.path:
        path = os.path.join("/home/user", name)
        target = os.readlink(path) if os.path.islink(path) else "-"
        if not os.path.lexists(path):
            print(name, "missing", target, "-")
            continue
        try:
            with open(path, "rb") as f:
                value = digest(f.read())
        except OSError:
            value = "unreadable"
        print(name, value, target, filesystem_of(os.path.realpath(path)))
    return 0


def environ(args):
    """Standard input: the values to look for, each ended by a NUL byte.

    With --loop it scans /proc again and again for that many seconds, so that
    short-lived processes (the guest agent's file helper, one per file call)
    are seen too; a process counts once by its pid. The file helper is known by
    the NAME of its marker variable, never by a value.
    """
    values = [v for v in sys.stdin.buffer.read().split(b"\0") if len(v) >= 8]
    if len(values) != len(args.name):
        raise SystemExit("got %d values for %d names" % (len(values), len(args.name)))
    names = [n.encode() + b"=" for n in args.name]
    control = args.control.encode() + b"="
    helper = args.helper.encode() + b"="
    roots, others, other_hits, hits, controls = set(), set(), set(), {}, {}
    helpers, helper_hits = set(), set()
    unreadable = passes = 0
    end = time.monotonic() + args.loop
    while True:
        passes += 1
        for pid in filter(str.isdigit, os.listdir("/proc")):
            if int(pid) == os.getpid():
                continue
            try:
                with open("/proc/%s/status" % pid, encoding="utf-8") as f:
                    fields = dict(line.rstrip("\n").split(":\t", 1) for line in f if ":\t" in line)
                with open("/proc/%s/environ" % pid, "rb") as f:
                    env = f.read()
            except PermissionError:
                unreadable += 1
                continue
            except (OSError, ValueError, UnicodeDecodeError):
                continue  # it ended
            comm = fields.get("Name", "?").replace(" ", "_")
            entries = env.split(b"\0")
            match = any(v in env for v in values) or any(e.startswith(n) for e in entries for n in names)
            if any(e.startswith(helper) for e in entries):
                helpers.add(pid)
                if match:
                    helper_hits.add(pid)
            if str(args.uid) not in fields.get("Uid", "").split():
                others.add(pid)
                if match:
                    other_hits.add(pid)
                continue
            roots.add(pid)
            if match:
                hits[pid] = comm
            if any(e.startswith(control) for e in entries):
                controls[pid] = comm
        if time.monotonic() >= end:
            break
        time.sleep(args.period)
    print("root-processes", len(roots))
    print("root-matches", len(hits), " ".join(sorted(hits.values())))
    print("control-matches", len(controls), " ".join(sorted(controls.values())))
    print("unreadable", unreadable)
    print("user-processes", len(others), "user-matches", len(other_hits))
    print("helper-seen", len(helpers), "helper-matches", len(helper_hits))
    print("passes", passes)
    return 0


def many(args):
    name = "e2e-long-name-" + "x" * max(0, args.length - 14)
    for _ in range(args.count):
        os.posix_spawn("/usr/bin/sleep", [name, str(args.seconds)], {})
    with open(args.ready, "w", encoding="utf-8") as f:
        print(args.count, file=f)
    signal.alarm(args.seconds + 60)
    while True:
        try:
            os.wait()
        except ChildProcessError:
            return 0


def otlp(args):
    """Serves until the stop file exists or --max seconds passed. Each request is
    one line of index.tsv: number, path, status answered, body bytes, gzip or
    plain, the SHA-256 of the --header value or "-", and the header names; its
    body is <number>.body. The first --fail requests of each path get 503."""
    os.makedirs(args.dir, exist_ok=True)
    lock = threading.Lock()
    seen = {}
    state = {"n": 0}
    header = args.header.lower()

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self):
            size = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(size)
            encoding = (self.headers.get("Content-Encoding") or "").lower()
            if encoding == "gzip":
                try:
                    body = gzip.decompress(body)
                except (OSError, EOFError):
                    encoding = "bad-gzip"
            value = self.headers.get(header)
            names = ",".join(sorted({k.lower() for k in self.headers.keys()}))
            with lock:
                state["n"] += 1
                n = state["n"]
                seen[self.path] = seen.get(self.path, 0) + 1
                status = 503 if seen[self.path] <= args.fail else 200
                with open(os.path.join(args.dir, "%d.body" % n), "wb") as f:
                    f.write(body)
                with open(os.path.join(args.dir, "index.tsv"), "a", encoding="utf-8") as f:
                    print(n, self.path, status, len(body), encoding or "plain",
                          digest(value.encode()) if value is not None else "-", names, sep="\t", file=f)
            reply = b"{}" if status == 200 else b"busy"
            self.send_response(status)
            self.send_header("Content-Type", "application/json" if status == 200 else "text/plain")
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

        def log_message(self, *_):
            pass

    server = http.server.ThreadingHTTPServer((args.host, 0), Handler)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(args.cert, args.key)
    server.socket = ctx.wrap_socket(server.socket, server_side=True)
    with open(args.addr_file + ".tmp", "w", encoding="utf-8") as f:
        print("%s:%d" % (args.host, server.server_address[1]), file=f)
    os.rename(args.addr_file + ".tmp", args.addr_file)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    deadline = time.monotonic() + args.max
    while time.monotonic() < deadline and not os.path.exists(args.stop):
        time.sleep(0.2)
    server.shutdown()
    return 0


def main():
    parser = argparse.ArgumentParser(description="helper of deploy/dev/e2e-p4-env.sh")
    sub = parser.add_subparsers(dest="cmd", required=True)

    def add(name, run):
        p = sub.add_parser(name)
        p.set_defaults(run=run)
        return p

    doors = [add("door-tcp", door_tcp), add("door-http", door_http)]
    watch = add("vmwatch", vmwatch)
    for p in (*doors, watch):
        p.add_argument("--out", required=True)
        p.add_argument("--stop", required=True, help="end when this file exists")
        p.add_argument("--max", type=float, required=True, help="seconds")
    for p in doors:
        p.add_argument("--timeout", type=float, default=0.3)
        p.add_argument("--interval", type=float, default=0.05)
    doors[0].add_argument("--mark", type=lambda v: int(v, 0), default=0)
    doors[0].add_argument("host")
    doors[0].add_argument("port", type=int)
    doors[1].add_argument("request", help="JSON file")
    watch.add_argument("--data", required=True)
    watch.add_argument("--id", required=True)

    p = add("find", find)
    p.add_argument("--patterns", required=True)
    p.add_argument("--b64", action="store_true")
    p.add_argument("--skip")
    p.add_argument("root", nargs="+")
    add("vars", show_vars).add_argument("name", nargs="+")
    add("files", show_files).add_argument("path", nargs="+")
    p = add("environ", environ)
    p.add_argument("--control", required=True)
    p.add_argument("--uid", type=int, default=0, help="the user taken for root (the selftest's own)")
    p.add_argument("--loop", type=float, default=0, help="seconds to scan again and again")
    p.add_argument("--period", type=float, default=0.02, help="seconds between two scans")
    p.add_argument("--helper", default="BBRAFT_GUEST_FILE_HELPER", help="the file helper's marker variable")
    p.add_argument("name", nargs="+")
    p = add("many", many)
    p.add_argument("--ready", required=True)
    p.add_argument("count", type=int)
    p.add_argument("length", type=int)
    p.add_argument("seconds", type=int)

    p = add("otlp", otlp)
    p.add_argument("--dir", required=True)
    p.add_argument("--addr-file", required=True)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--cert", required=True)
    p.add_argument("--key", required=True)
    p.add_argument("--header", required=True, help="the name of the header whose value is kept as SHA-256")
    p.add_argument("--fail", type=int, default=2, help="requests of each path answered 503")
    p.add_argument("--stop", required=True, help="end when this file exists")
    p.add_argument("--max", type=float, required=True, help="seconds")

    args = parser.parse_args()
    return args.run(args)


if __name__ == "__main__":
    sys.exit(main())
