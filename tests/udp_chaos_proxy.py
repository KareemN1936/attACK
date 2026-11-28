"""
tests/udp_chaos_proxy.py - A UDP relay that loses, duplicates and reorders datagrams.

It sits between the clients and the server's UDP port and damages traffic on
purpose, so the UDP rules of report Section 2.9.2 can be observed on a LAN
that never loses anything:

    client --HEARTBEAT--> proxy :6001 --> server :5001
    client <--TIMER_TICK-- proxy <------- server

Each client gets its own upstream socket on the proxy, so the server still
sees one UDP address per client. All clients must run on the proxy's machine
(the server checks that heartbeats come from the client's TCP IP address).

Usage:
    python server.py --time-limit 5
    python tests/udp_chaos_proxy.py --listen 6001 --server 127.0.0.1:5001 --loss 0.3 --dup 0.2 --reorder 0.2
    python tests/simulate.py --udp-port 6001          (or: python client.py --udp-port 6001 --debug)
"""

import argparse
import random
import socket
import threading
import time


class ChaosProxy:
    def __init__(self, listen_port, server, loss, dup, reorder, delay):
        self.server = server
        self.loss, self.dup, self.reorder, self.delay = loss, dup, reorder, delay
        self.front = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.front.bind(("0.0.0.0", listen_port))
        self.upstreams = {}
        self.lock = threading.Lock()
        self.stats = {"forwarded": 0, "lost": 0, "duplicated": 0, "reordered": 0}

    def _deliver(self, sock, data, addr):
        """Apply loss / duplication / reordering to one datagram."""
        with self.lock:
            if random.random() < self.loss:
                self.stats["lost"] += 1
                return
            copies = 2 if random.random() < self.dup else 1
            if copies == 2:
                self.stats["duplicated"] += 1
            late = random.random() < self.reorder
            if late:
                self.stats["reordered"] += 1
            self.stats["forwarded"] += 1
        for _ in range(copies):
            if late:      # hold it back so the next datagram overtakes it
                threading.Timer(self.delay, sock.sendto, (data, addr)).start()
            else:
                sock.sendto(data, addr)

    def _upstream_loop(self, up, client):
        while True:
            data, _ = up.recvfrom(4096)
            self._deliver(self.front, data, client)

    def run(self):
        threading.Thread(target=self._report, daemon=True).start()
        while True:
            data, client = self.front.recvfrom(4096)
            with self.lock:
                up = self.upstreams.get(client)
                if up is None:
                    up = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                    up.bind(("0.0.0.0", 0))
                    self.upstreams[client] = up
                    threading.Thread(target=self._upstream_loop, args=(up, client), daemon=True).start()
            self._deliver(up, data, self.server)

    def _report(self):
        while True:
            time.sleep(5)
            with self.lock:
                print("proxy: %s" % self.stats, flush=True)


def main():
    ap = argparse.ArgumentParser(description="Lossy UDP relay for testing")
    ap.add_argument("--listen", type=int, default=6001)
    ap.add_argument("--server", default="127.0.0.1:5001")
    ap.add_argument("--loss", type=float, default=0.3)
    ap.add_argument("--dup", type=float, default=0.2)
    ap.add_argument("--reorder", type=float, default=0.2)
    ap.add_argument("--delay", type=float, default=1.5, help="delay of a reordered datagram (s)")
    args = ap.parse_args()
    host, port = args.server.rsplit(":", 1)
    print("UDP chaos proxy :%d -> %s  loss=%.0f%% dup=%.0f%% reorder=%.0f%%"
          % (args.listen, args.server, args.loss * 100, args.dup * 100, args.reorder * 100), flush=True)
    try:
        ChaosProxy(args.listen, (host, int(port)), args.loss, args.dup, args.reorder, args.delay).run()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
