#!/usr/bin/env python3
"""The sandbox's end of edgeprobe, for deploy/dev/e2e-p3.sh.

serve.py PORT LOOPBACK_PORT UDP_PORT serves the same HTTP on 0.0.0.0:PORT and
on 127.0.0.1:LOOPBACK_PORT, and sends UDP datagrams back behind "echo:".

GET /ping                          pong
GET /big?id=X&bytes=N              N random bytes, made while they are sent
GET /sha?id=X                      SHA-256 of what /big sent for X
GET /wait?group=G&size=N&limit=S&i=I
    answers "i=I peers=P" once N requests of group G are here at the same
    time, P being the number of client connections they came over; after S
    seconds without that, 503
"""

import hashlib
import http.server
import os
import socketserver
import sys
import threading
import urllib.parse

CHUNK = 1 << 20


class Group:
    """The requests of one /wait group."""

    def __init__(self, size):
        self.lock = threading.Lock()
        self.connections = set()
        self.peers = 0
        self.barrier = threading.Barrier(size, action=self.count)

    def count(self):
        # Runs once, while every request of the group is held.
        self.peers = len(self.connections)

    def meet(self, connection, limit):
        with self.lock:
            self.connections.add(connection)
        self.barrier.wait(limit)
        return self.peers


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    lock = threading.Lock()
    sums = {}
    groups = {}

    def log_message(self, *args):
        pass

    def answer(self, status, text):
        body = text.encode()
        self.send_response(status)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urllib.parse.urlsplit(self.path)
        query = dict(urllib.parse.parse_qsl(url.query))
        try:
            if url.path == "/ping":
                self.answer(200, "pong\n")
            elif url.path == "/big":
                self.big(query["id"], int(query["bytes"]))
            elif url.path == "/sha":
                with self.lock:
                    found = self.sums.get(query["id"])
                self.answer(200 if found else 404, (found or "none") + "\n")
            elif url.path == "/wait":
                self.wait(query)
            else:
                self.answer(404, "not found\n")
        except (KeyError, ValueError):
            self.answer(400, "bad query\n")

    def big(self, name, size):
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(size))
        self.end_headers()
        digest = hashlib.sha256()
        while size > 0:
            chunk = os.urandom(min(size, CHUNK))
            digest.update(chunk)
            if size <= CHUNK:
                # Before the last bytes leave, so /sha never lags the client.
                with self.lock:
                    self.sums[name] = digest.hexdigest()
            self.wfile.write(chunk)
            size -= len(chunk)

    def wait(self, query):
        size, limit = int(query["size"]), float(query["limit"])
        with self.lock:
            group = self.groups.setdefault(query["group"], Group(size))
        try:
            peers = group.meet(self.client_address, limit)
        except threading.BrokenBarrierError:
            self.answer(503, "the group is not complete\n")
            return
        self.answer(200, f"i={query['i']} peers={peers}\n")


class Server(http.server.ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 1024


class Echo(socketserver.BaseRequestHandler):
    def handle(self):
        data, sock = self.request
        sock.sendto(b"echo:" + data, self.client_address)


def main():
    port, loopback_port, udp_port = map(int, sys.argv[1:])
    servers = [
        Server(("0.0.0.0", port), Handler),
        Server(("127.0.0.1", loopback_port), Handler),
        socketserver.UDPServer(("0.0.0.0", udp_port), Echo),
    ]
    for server in servers[1:]:
        threading.Thread(target=server.serve_forever, daemon=True).start()
    servers[0].serve_forever()


if __name__ == "__main__":
    main()
