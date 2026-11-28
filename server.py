"""
server.py - attACK quiz server: sockets, threads and request dispatch.

Run:   python server.py [--quiz questions.json] [--host 0.0.0.0]
                        [--tcp-port 5000] [--udp-port 5001] [--time-limit N] [-v]

The server keeps running until it is stopped with Ctrl+C. It then sends
ROOM_CLOSED(SERVER_SHUTDOWN) to every room before exiting.

Threads (report Section 3.2):
  main thread          accepts TCP connections on port 5000
  reader thread x N    one per TCP connection: recv(), framing, request handling
  writer thread x N    one per TCP connection: the only thread that writes to it
  udp thread           receives HEARTBEAT datagrams on port 5001
  monitor thread       heartbeat time-outs (15 s) and the host-return limit (30 s)
  room thread x R      one per started quiz: questions, ticks, closing, results

Shared state and its locks:
  Registry.lock  -> the rooms-by-PIN table and the token table (PIN allocation)
  Room.lock      -> everything inside one room (see room.py)
  Connection.out -> a thread-safe queue.Queue of ready frames
Lock order is Room.lock before Registry.lock, never the reverse.
"""

import argparse
import itertools
import logging
import queue
import secrets
import signal
import socket
import sys
import threading
import time

from protocol import (
    CLIENT_TCP_TYPES, CLIENT_UDP_TYPES, MAX_DATAGRAM, SERVER_TCP_TYPES,
    SERVER_UDP_TYPES, TCP_PORT, UDP_PORT, FrameReader, ProtocolError,
    decode_datagram, encode_datagram, encode_frame, error_msg, get_str, is_int,
    valid_pin,
)
from room import Room, load_quiz

log = logging.getLogger("attack.server")

MAX_QUEUED_FRAMES = 1000

class Registry:
    """Thread-safe table of rooms by PIN and of session tokens.

    Every method takes self.lock for a short time and never calls into a Room,
    so it can safely be called while a room lock is held (lock order
    room -> registry).
    """

    def __init__(self):
        self.lock = threading.Lock()
        self.rooms = {}
        self.tokens = {}

    # Pick and save together so two rooms can't get the same PIN.
    def add_room(self, room):
        """Pick a random 6-digit PIN that no existing room uses and register the
        room under it, in one atomic step (Table 2.10e: unique PINs)."""
        with self.lock:
            while True:
                pin = "%06d" % secrets.randbelow(1000000)
                if pin not in self.rooms:
                    break
            room.pin = pin
            self.rooms[pin] = room

    def new_token(self, room):
        """Create a 128-bit random token (32 hex chars) bound to room."""
        with self.lock:
            while True:
                token = secrets.token_hex(16)
                if token not in self.tokens:
                    self.tokens[token] = room
                    return token

    def drop_token(self, token):
        with self.lock:
            self.tokens.pop(token, None)

    def get_room(self, pin):
        with self.lock:
            return self.rooms.get(pin)

    def room_for_token(self, token):
        with self.lock:
            return self.tokens.get(token)

    def remove_room(self, room):
        """Free the room's PIN and every token that points to it."""
        with self.lock:
            if self.rooms.get(room.pin) is room:
                del self.rooms[room.pin]
            for t in [t for t, r in self.tokens.items() if r is room]:
                del self.tokens[t]

    def all_rooms(self):
        with self.lock:
            return list(self.rooms.values())


class Connection:
    """One accepted TCP connection.

    Sending: send() may be called by any thread (its reader, a room thread, the
    monitor). It encodes the whole frame and puts it on self.out; the writer
    thread is the only one that calls sendall() on the socket, so two frames can
    never be interleaved on the wire, and a slow client never blocks a room lock.

    room/participant: which room this connection is attached to. They are
    changed only by attach()/detach(), which are always called while the room's
    lock is held.
    """

    _ids = itertools.count(1)

    def __init__(self, server, sock, addr):
        self.server = server
        self.sock = sock
        self.ip, self.port = addr[0], addr[1]
        self.cid = next(self._ids)
        self.name = "conn#%d(%s:%d)" % (self.cid, self.ip, self.port)
        self.out = queue.Queue()
        self.room = None
        self.participant = None
        self.closed = threading.Event()

    def start(self):
        threading.Thread(target=self._reader, name="rd-%d" % self.cid, daemon=True).start()
        threading.Thread(target=self._writer, name="wr-%d" % self.cid, daemon=True).start()

    # -- state, called with the room lock held --
    def attach(self, room, participant):
        self.room, self.participant = room, participant

    def detach(self):
        self.room, self.participant = None, None

    # Never blocks, so no thread waits on the network while holding a lock.
    def send(self, msg):
        """Queue one message. Never blocks and never raises on a closed socket."""
        if self.closed.is_set():
            return
        if self.out.qsize() > MAX_QUEUED_FRAMES:
            log.warning("%s is not reading its messages, closing it", self.name)
            self.abort()
            return
        log.debug("-> %s %s", self.name, msg)
        self.out.put(encode_frame(msg))

    def close_after_flush(self):
        """Close the connection once every queued frame has been written."""
        self.out.put(None)

    def abort(self):
        """Close at once (old connection replaced by RESUME, heartbeat time-out).
        shutdown() also wakes the reader thread blocked in recv()."""
        if not self.closed.is_set():
            self.closed.set()
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            self.out.put(None)

    # One writer per socket so frames never get mixed.
    def _writer(self):
        try:
            while True:
                frame = self.out.get()
                if frame is None:
                    break
                self.sock.sendall(frame)
        except OSError as e:
            log.debug("%s send failed: %s", self.name, e)
        finally:
            self.closed.set()
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            self.sock.close()

    # One reader per client keeps its messages in order.
    def _reader(self):
        """recv() loop with the framing algorithm of Section 2.2.3."""
        reader = FrameReader()
        log.info("%s connected", self.name)
        try:
            while not self.closed.is_set():
                data = self.sock.recv(4096)
                if not data:
                    if reader.pending():
                        log.info("%s: incomplete frame, %d bytes discarded",
                                 self.name, reader.pending())
                    break
                for ev in reader.feed(data):
                    if ev.kind == "message":
                        self.server.dispatch(self, ev.msg)
                    elif ev.kind == "bad":
                        log.info("%s: BAD_FORMAT (%s)", self.name, ev.error.message)
                        self.send(error_msg(ev.error.code, ev.error.message, None))
                    else:  # too_large: boundaries are lost, close after the ERROR
                        log.info("%s: frame of %d bytes announced, closing", self.name, ev.length)
                        self.send(error_msg("FRAME_TOO_LARGE",
                                            "Frames are limited to 65536 bytes", None))
                        self.close_after_flush()
                        return self._lost()
        except OSError as e:
            log.info("%s: socket error: %s", self.name, e)
        self.abort()
        self._lost()

    def _lost(self):
        """Disconnection handling for whatever room the connection was in."""
        room = self.room
        if room is not None:
            room.connection_lost(self)
        log.info("%s closed", self.name)


class Server:
    # Binds to 0.0.0.0 by default so other devices can connect.
    def __init__(self, quiz, host="0.0.0.0", tcp_port=TCP_PORT, udp_port=UDP_PORT):
        self.quiz = quiz
        self.registry = Registry()
        self.connections = set()
        self.conn_lock = threading.Lock()
        self.stopping = threading.Event()

        self.tcp = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.tcp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.tcp.bind((host, tcp_port))
        self.tcp.listen(64)
        self.tcp.settimeout(1.0)

        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp.bind((host, udp_port))
        self.udp.settimeout(1.0)


    # One bad client can't crash the server.
    def dispatch(self, conn, msg):
        """Handle one decoded TCP message from conn (runs in conn's reader thread).

        Order of checks: message type (UNKNOWN_TYPE) -> connection state
        (INVALID_STATE) -> fields (INVALID_FIELD) -> the operation's own rules
        (JOIN_REJECT / ANSWER_REJECT / ERROR codes). A ProtocolError becomes an
        ERROR reply; any other exception is logged and only this client is cut
        off, so one bad request can never stop the server.
        """
        mtype = msg["type"]
        log.debug("<- %s %s", conn.name, msg)
        try:
            if mtype not in CLIENT_TCP_TYPES:
                if mtype in CLIENT_UDP_TYPES:
                    raise ProtocolError("UNKNOWN_TYPE", "%s must be sent over UDP" % mtype)
                if mtype in SERVER_TCP_TYPES or mtype in SERVER_UDP_TYPES:
                    raise ProtocolError("UNKNOWN_TYPE", "%s is sent by the server only" % mtype)
                raise ProtocolError("UNKNOWN_TYPE", "Unknown message type %s" % mtype[:40])

            room = conn.room
            if mtype in ("CREATE_ROOM", "JOIN_ROOM", "RESUME"):
                if room is not None:
                    raise ProtocolError("INVALID_STATE", "You are already in a room")
                getattr(self, "_h_" + mtype.lower())(conn, msg)
                return
            if room is None:
                raise ProtocolError("INVALID_STATE", "You are not in a room")
            if mtype == "LEAVE":
                room.leave(conn)
            elif mtype == "START_QUIZ":
                room.start(conn)
            elif mtype == "SUBMIT_ANSWER":
                room.submit(conn, msg)
        except ProtocolError as e:
            log.info("%s: %s %s (%s)", conn.name, mtype, e.code, e.message)
            conn.send(error_msg(e.code, e.message, mtype))
        except Exception:
            log.exception("%s: unexpected error while handling %s", conn.name, mtype)
            conn.abort()

    def _h_create_room(self, conn, msg):
        Room.create(self, conn)

    def _h_join_room(self, conn, msg):
        pin = get_str(msg, "pin")
        username = get_str(msg, "username")
        room = self.registry.get_room(pin) if valid_pin(pin) else None
        if room is None:
            conn.send({"type": "JOIN_REJECT", "code": "INVALID_PIN",
                       "message": "No room has the PIN %s" % pin[:12]})
            log.info("%s: join refused: INVALID_PIN", conn.name)
            return
        room.join(conn, username)

    def _h_resume(self, conn, msg):
        pin = get_str(msg, "pin")
        token = get_str(msg, "token")
        room = self.registry.get_room(pin) if valid_pin(pin) else None
        if room is None:
            raise ProtocolError("SESSION_INVALID", "This room no longer exists")
        room.resume(conn, token)


    def send_udp(self, addr, msg):
        """Send one datagram (TIMER_TICK). sendto() of one datagram is atomic, so
        several room threads may share the UDP socket without a lock."""
        try:
            self.udp.sendto(encode_datagram(msg), addr)
        except OSError as e:
            log.debug("UDP send to %s failed: %s", addr, e)

    # No replies to UDP packets we can't verify.
    def _udp_loop(self):
        """Receive HEARTBEATs. Invalid datagrams are dropped and logged; the
        server never replies to a source it cannot verify (Table 2.9b)."""
        while not self.stopping.is_set():
            try:
                data, addr = self.udp.recvfrom(4096)
            except socket.timeout:
                continue
            except OSError as e:
                if self.stopping.is_set():
                    break

                log.debug("UDP receive error: %s", e)
                continue
            msg = decode_datagram(data) if len(data) <= MAX_DATAGRAM else None
            if (msg is None or msg.get("type") != "HEARTBEAT" or not is_int(msg.get("seq"))
                    or not isinstance(msg.get("token"), str)):
                log.info("UDP: invalid datagram from %s:%d dropped (%d bytes)", addr[0], addr[1], len(data))
                continue
            room = self.registry.room_for_token(msg["token"])
            if room is None:
                log.info("UDP: heartbeat with unknown token from %s:%d dropped", *addr)
                continue
            result = room.heartbeat(msg["token"], addr, msg["seq"])
            if not result.startswith("ok"):
                log.info("UDP: heartbeat from %s:%d dropped: %s", addr[0], addr[1], result)
            else:
                log.debug("UDP <- %s:%d HEARTBEAT seq=%d %s", addr[0], addr[1], msg["seq"], result)

    def _monitor_loop(self):
        while not self.stopping.wait(0.5):
            now = time.monotonic()
            for room in self.registry.all_rooms():
                try:
                    room.check_timeouts(now)
                except Exception:
                    log.exception("monitor: room %s", room.pin)


    # 1 s accept timeout so Ctrl+C works on Windows.
    def serve_forever(self):
        threading.Thread(target=self._udp_loop, name="udp", daemon=True).start()
        threading.Thread(target=self._monitor_loop, name="monitor", daemon=True).start()
        while not self.stopping.is_set():
            try:
                sock, addr = self.tcp.accept()
            except socket.timeout:
                continue
            except OSError as e:
                if self.stopping.is_set():
                    break
                log.warning("accept failed: %s", e)
                continue
            sock.settimeout(None)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            conn = Connection(self, sock, addr)
            with self.conn_lock:
                self.connections = {c for c in self.connections if not c.closed.is_set()}
                self.connections.add(conn)
            conn.start()

    def shutdown(self):
        """Ctrl+C: ROOM_CLOSED(SERVER_SHUTDOWN) to every room, flush, close."""
        log.info("shutting down: closing %d room(s)", len(self.registry.all_rooms()))
        self.stopping.set()
        for room in self.registry.all_rooms():
            room.shutdown()
        with self.conn_lock:
            conns = list(self.connections)
        for c in conns:
            c.close_after_flush()
        time.sleep(0.5)
        self.tcp.close()
        self.udp.close()


def local_addresses():
    """Best-effort list of this machine's IPv4 addresses, printed at start-up so
    the user knows which address to give the clients (report Section 4.2)."""
    addrs = set()
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("10.255.255.255", 1))   # no packet is sent: only selects a route
        addrs.add(s.getsockname()[0])
        s.close()
    except OSError:
        pass
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            addrs.add(info[4][0])
    except OSError:
        pass
    return sorted(a for a in addrs if not a.startswith("127.")) or ["127.0.0.1"]


def main(argv=None):
    ap = argparse.ArgumentParser(description="attACK Live Quiz Arena server")
    ap.add_argument("--quiz", default="questions.json", help="quiz file (JSON)")
    ap.add_argument("--host", default="0.0.0.0", help="address to bind (default: all interfaces)")
    ap.add_argument("--tcp-port", type=int, default=TCP_PORT)
    ap.add_argument("--udp-port", type=int, default=UDP_PORT)
    ap.add_argument("--time-limit", type=int, default=None,
                    help="override every question's time limit (seconds), e.g. for quick tests")
    ap.add_argument("-v", "--verbose", action="store_true", help="log every message sent and received")
    args = ap.parse_args(argv)

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s.%(msecs)03d [%(threadName)s] %(message)s",
                        datefmt="%H:%M:%S")
    try:
        title, quiz = load_quiz(args.quiz, args.time_limit)
    except (OSError, ValueError) as e:
        print("Cannot load quiz file %s: %s" % (args.quiz, e))
        return 1
    try:
        server = Server(quiz, args.host, args.tcp_port, args.udp_port)
    except OSError as e:
        print("Cannot open the server sockets: %s" % e)
        return 1

    print("=" * 62)
    print(" attACK server - Live Quiz Arena")
    print(" Quiz: %s (%d questions)" % (title, len(quiz)))
    print(" TCP port %d, UDP port %d" % (args.tcp_port, args.udp_port))
    print(" Clients on other devices connect to: %s" % ", ".join(local_addresses()))
    print(" Press Ctrl+C to stop.")
    print("=" * 62)

    def on_sigterm(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGINT, signal.default_int_handler)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, on_sigterm)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    server.shutdown()
    print("Server stopped.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
