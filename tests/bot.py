"""
tests/bot.py - A scripted attACK participant used by the test scripts.

A Bot speaks the real protocol over real TCP and UDP sockets, exactly like
client.py, but without a keyboard: test code tells it what to send and waits
for the messages it expects. It
  * frames and parses TCP messages with protocol.FrameReader,
  * sends a HEARTBEAT every 2 s once it has a token (can be switched off),
  * filters TIMER_TICKs with protocol.TickFilter and records every accepted
    remaining value, so tests can check that a countdown never goes backwards.

Every received TCP message is appended to self.history and to self.inbox
(a queue), so a test can both wait for a message and inspect the past.
"""

import os
import queue
import socket
import struct
import sys
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from protocol import (  # noqa: E402
    FrameReader, TickFilter, decode_datagram, encode_datagram, encode_frame,
)


class Bot:
    def __init__(self, server="127.0.0.1", tcp_port=5000, udp_port=5001, name="bot",
                 heartbeat=True, udp_bind="0.0.0.0"):
        self.server, self.tcp_port, self.udp_port, self.name = server, tcp_port, udp_port, name
        self.heartbeat_enabled = heartbeat
        self.inbox = queue.Queue()
        self.history = []
        self.lock = threading.Lock()
        self.send_lock = threading.Lock()
        self.token = self.pin = None
        self.role = None
        self.hb_seq = 0
        self.ticks = TickFilter()
        self.tick_log = []
        self.raw_ticks = 0
        self.closed = threading.Event()
        self.eof = threading.Event()
        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp.bind((udp_bind, 0))
        self.udp.settimeout(0.5)
        self.sock = None
        self.connect()
        threading.Thread(target=self._udp_loop, daemon=True).start()
        threading.Thread(target=self._hb_loop, daemon=True).start()

    def connect(self):
        """(Re)open the TCP connection and start its receiver thread."""
        self.sock = socket.create_connection((self.server, self.tcp_port), timeout=5)
        self.sock.settimeout(None)
        self.eof.clear()
        threading.Thread(target=self._tcp_loop, args=(self.sock,), daemon=True).start()

    def _tcp_loop(self, sock):
        reader = FrameReader()
        while True:
            try:
                data = sock.recv(65536)
            except OSError:
                data = b""
            if not data:
                if sock is self.sock:
                    self.eof.set()
                return
            for ev in reader.feed(data):
                if ev.kind == "message":
                    self._on_message(ev.msg)

    def _on_message(self, m):
        t = m["type"]
        with self.lock:
            if t in ("ROOM_CREATED", "JOIN_OK"):
                self.token, self.pin = m["token"], m["pin"]
                self.role = "host" if t == "ROOM_CREATED" else "player"
                self.ticks.enter_room(self.pin)
            elif t == "STATE_SYNC":
                self.ticks.resume_room(self.pin)
                if m["phase"] == "OPEN":
                    self.ticks.open_question = m["question"]["question_no"]
            elif t == "QUESTION":
                self.ticks.open_question = m["question_no"]
            elif t == "QUESTION_RESULT" or (t == "LEADERBOARD" and self.role == "host"):
                self.ticks.open_question = None
            elif t in ("QUIZ_END", "ROOM_CLOSED"):
                self.ticks.leave_room()
                self.token = None
            self.history.append(m)
        self.inbox.put(m)

    def _udp_loop(self):
        while not self.closed.is_set():
            try:
                data, _ = self.udp.recvfrom(4096)
            except (socket.timeout, OSError):
                continue
            m = decode_datagram(data)
            if not m or m.get("type") != "TIMER_TICK":
                continue
            with self.lock:
                self.raw_ticks += 1
                ok, _ = self.ticks.check(m)
                if ok:
                    self.tick_log.append((m["question_no"], m["remaining"]))

    def _hb_loop(self):
        while not self.closed.is_set():
            self.heartbeat()
            self.closed.wait(2.0)

    def heartbeat(self):
        with self.lock:
            if not (self.heartbeat_enabled and self.token):
                return
            self.hb_seq += 1
            msg = {"type": "HEARTBEAT", "seq": self.hb_seq, "token": self.token}
        try:
            self.udp.sendto(encode_datagram(msg), (self.server, self.udp_port))
        except OSError:
            pass

    def send(self, msg):
        self.send_raw(encode_frame(msg))

    def send_raw(self, data):
        with self.send_lock:
            self.sock.sendall(data)

    def send_body(self, body):
        """Send arbitrary bytes as one correctly framed body."""
        self.send_raw(struct.pack("!I", len(body)) + body)

    def wait_for(self, *types, timeout=10.0):
        """Return the next message whose type is in types; other messages are
        skipped (they stay in history). Raises TimeoutError."""
        end = time.monotonic() + timeout
        while True:
            left = end - time.monotonic()
            if left <= 0:
                raise TimeoutError("%s: no %s within %.1f s" % (self.name, "/".join(types), timeout))
            try:
                m = self.inbox.get(timeout=left)
            except queue.Empty:
                continue
            if m["type"] in types:
                return m

    def drain(self):
        out = []
        while True:
            try:
                out.append(self.inbox.get_nowait())
            except queue.Empty:
                return out

    def create_room(self):
        self.send({"type": "CREATE_ROOM"})
        m = self.wait_for("ROOM_CREATED")
        self.heartbeat()
        return m["pin"]

    def join(self, pin, username):
        self.send({"type": "JOIN_ROOM", "pin": pin, "username": username})
        m = self.wait_for("JOIN_OK", "JOIN_REJECT", "ERROR")
        if m["type"] == "JOIN_OK":
            self.heartbeat()
        return m

    def countdown_ok(self):
        """True if, within each question, the accepted remaining values only go down."""
        with self.lock:
            log = list(self.tick_log)
        for (q1, r1), (q2, r2) in zip(log, log[1:]):
            if q1 == q2 and r2 >= r1:
                return False
        return True

    def drop_tcp(self):
        """Simulate a network failure: close the TCP socket without LEAVE."""
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.sock.close()

    def close(self):
        self.closed.set()
        for s in (self.sock, self.udp):
            try:
                s.close()
            except OSError:
                pass
