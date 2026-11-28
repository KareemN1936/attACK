"""
protocol.py - The attACK application-layer protocol, shared by server, client and tests.

This module holds everything both ends must agree on (report Section 2):

* the protocol constants of Table 2a (ports, limits, timers);
* the list of the 21 message types and which side may send them;
* TCP framing: a 4-byte big-endian length prefix followed by a UTF-8 JSON body
  (Section 2.2), with a FrameReader that copes with partial reads and with
  several frames arriving in one recv() call;
* UDP datagram encoding (one JSON object per datagram, at most 1024 bytes);
* field-format checks (PIN, username, token) and typed field access that raises
  ProtocolError(INVALID_FIELD) for a missing or wrongly typed field;
* TickFilter, the client-side rule that drops duplicate, stale and reordered
  TIMER_TICK datagrams (Section 2.9.2).

Only the Python standard library is used (json, struct, re).
"""

import json
import re
import struct

TCP_PORT = 5000
UDP_PORT = 5001
MAX_BODY = 65536
MAX_DATAGRAM = 1024             # largest UDP datagram; below the 1500-byte MTU
HEADER_SIZE = 4
MAX_PLAYERS = 20
DEFAULT_TIME_LIMIT = 20
GRACE = 0.5
REVIEW_TIME = 5
HEARTBEAT_INTERVAL = 2
HEARTBEAT_TIMEOUT = 15
HOST_RETURN_TIMEOUT = 30
RESUME_ATTEMPTS = 3
RESUME_INTERVAL = 2

LOBBY, OPEN, REVIEW, ENDED = "LOBBY", "OPEN", "REVIEW", "ENDED"

CONNECTED, DISCONNECTED, LEFT = "connected", "disconnected", "left"

CLIENT_TCP_TYPES = {
    "CREATE_ROOM", "JOIN_ROOM", "LEAVE", "START_QUIZ", "SUBMIT_ANSWER", "RESUME",
}
SERVER_TCP_TYPES = {
    "ROOM_CREATED", "JOIN_OK", "JOIN_REJECT", "PLAYER_LIST", "QUESTION",
    "ANSWER_ACK", "ANSWER_REJECT", "QUESTION_RESULT", "LEADERBOARD", "QUIZ_END",
    "ERROR", "ROOM_CLOSED", "STATE_SYNC",
}
CLIENT_UDP_TYPES = {"HEARTBEAT"}
SERVER_UDP_TYPES = {"TIMER_TICK"}
ALL_TYPES = CLIENT_TCP_TYPES | SERVER_TCP_TYPES | CLIENT_UDP_TYPES | SERVER_UDP_TYPES
assert len(ALL_TYPES) == 21

PIN_RE = re.compile(r"^[0-9]{6}$")
USERNAME_RE = re.compile(r"^[A-Za-z0-9_]{1,16}$")
TOKEN_RE = re.compile(r"^[0-9a-f]{32}$")


class ProtocolError(Exception):
    """A request that must be answered with ERROR(code).

    code    -- one of the ERROR codes of Table 2.5b (e.g. "INVALID_FIELD")
    message -- short human-readable explanation shown by the client
    """

    def __init__(self, code, message):
        super().__init__(message)
        self.code = code
        self.message = message


def encode_body(msg):
    """Serialise one message (a dict) to compact UTF-8 JSON bytes.

    Compact separators (no spaces) are used so the byte counts of Section 2.2.4
    hold; ensure_ascii=False keeps non-ASCII text as real UTF-8 (so 'é' is
    two bytes, as the report explains).
    """
    return json.dumps(msg, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


# Length prefix so the receiver knows how many bytes to wait for.
def encode_frame(msg):
    """Build one complete TCP frame: 4-byte big-endian length + JSON body.

    The caller writes the returned bytes with a single sendall(), so a frame is
    never split between two writers (Section 2.2.1).
    Raises ValueError if the body is larger than MAX_BODY.
    """
    body = encode_body(msg)
    if len(body) > MAX_BODY:
        raise ValueError("message body of %d bytes exceeds %d" % (len(body), MAX_BODY))
    return struct.pack("!I", len(body)) + body


# Only decoded once the full body is in, since recv can cut a character in half.
def decode_body(body):
    """Decode a complete frame body (bytes) into a message dict.

    Raises ProtocolError("BAD_FORMAT") if the body is not UTF-8, not JSON, not a
    JSON object, or has no string 'type' field (Table 2.10a).
    """
    try:
        obj = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise ProtocolError("BAD_FORMAT", "The message is not valid UTF-8 JSON")
    if not isinstance(obj, dict):
        raise ProtocolError("BAD_FORMAT", "The message is not a JSON object")
    if not isinstance(obj.get("type"), str):
        raise ProtocolError("BAD_FORMAT", "The message has no type")
    return obj


def encode_datagram(msg):
    """Serialise a UDP message; raises ValueError above MAX_DATAGRAM bytes."""
    data = encode_body(msg)
    if len(data) > MAX_DATAGRAM:
        raise ValueError("datagram of %d bytes exceeds %d" % (len(data), MAX_DATAGRAM))
    return data


# Bad datagrams are dropped, we never reply to them.
def decode_datagram(data):
    """Decode one UDP datagram. Returns the message dict, or None if the datagram
    is too large or malformed (invalid datagrams are dropped, Table 2.9b)."""
    if len(data) > MAX_DATAGRAM:
        return None
    try:
        return decode_body(data)
    except ProtocolError:
        return None


class FrameEvent:
    """One result of FrameReader.feed().

    kind is one of:
      "message"   -- msg holds a decoded message dict
      "bad"       -- a correctly delimited frame whose body is invalid
                     (error holds the ProtocolError; the stream is still in step)
      "too_large" -- the length prefix is above MAX_BODY; the stream can no
                     longer be followed and the connection must be closed
    """

    __slots__ = ("kind", "msg", "error", "length")

    def __init__(self, kind, msg=None, error=None, length=0):
        self.kind, self.msg, self.error, self.length = kind, msg, error, length

    def __repr__(self):
        return "FrameEvent(%s, %r)" % (self.kind, self.msg or self.error or self.length)


class FrameReader:
    """Per-connection receive buffer that turns a TCP byte stream into messages.

    Usage: after every recv(), call feed(data) and handle the returned events in
    order. A single recv() may hold part of a frame (nothing is returned yet),
    exactly one frame, or several frames back to back; all cases go through the
    same loop. The body is decoded only once it is complete, because a recv()
    may end in the middle of a multi-byte UTF-8 character.
    """

    def __init__(self, max_body=MAX_BODY):
        self.buffer = bytearray()
        self.max_body = max_body
        self.broken = False

    # Handles half messages and multiple messages in one recv.
    def feed(self, data):
        """Append data and return a list of FrameEvent for every complete frame."""
        events = []
        if self.broken:
            return events
        self.buffer.extend(data)
        while True:
            if len(self.buffer) < HEADER_SIZE:
                break
            (length,) = struct.unpack("!I", self.buffer[:HEADER_SIZE])
            if length > self.max_body:
                self.broken = True
                events.append(FrameEvent("too_large", length=length))
                break
            if length == 0:
                del self.buffer[:HEADER_SIZE]
                events.append(FrameEvent(
                    "bad", error=ProtocolError("BAD_FORMAT", "The frame is empty")))
                continue
            if len(self.buffer) < HEADER_SIZE + length:
                break
            body = bytes(self.buffer[HEADER_SIZE:HEADER_SIZE + length])
            del self.buffer[:HEADER_SIZE + length]
            try:
                events.append(FrameEvent("message", msg=decode_body(body)))
            except ProtocolError as err:
                events.append(FrameEvent("bad", error=err))
        return events

    def pending(self):
        """Number of buffered bytes that do not yet form a complete frame."""
        return len(self.buffer)


def recv_frames(sock, reader, bufsize=4096):
    """Blocking helper: recv() once and return (events, eof).

    eof is True when the peer closed the connection (recv returned b"").
    Socket errors propagate to the caller (OSError).
    """
    data = sock.recv(bufsize)
    if not data:
        return [], True
    return reader.feed(data), False


def is_int(value):
    """True for a JSON integer. bool is excluded: in Python True is an int."""
    return isinstance(value, int) and not isinstance(value, bool)


def get_str(msg, field):
    """Return msg[field] if it is a string, else raise ProtocolError(INVALID_FIELD)."""
    value = msg.get(field)
    if not isinstance(value, str):
        raise ProtocolError("INVALID_FIELD",
                            "Field '%s' is missing or is not a string" % field)
    return value


def get_int(msg, field):
    """Return msg[field] if it is an integer, else raise ProtocolError(INVALID_FIELD)."""
    value = msg.get(field)
    if not is_int(value):
        raise ProtocolError("INVALID_FIELD",
                            "Field '%s' is missing or is not an integer" % field)
    return value


def valid_pin(pin):
    return isinstance(pin, str) and PIN_RE.match(pin) is not None


def valid_username(name):
    return isinstance(name, str) and USERNAME_RE.match(name) is not None


def valid_token(token):
    return isinstance(token, str) and TOKEN_RE.match(token) is not None


def error_msg(code, message, ref_type=None):
    """Build an ERROR message (Section 2.5.1)."""
    return {"type": "ERROR", "code": code, "message": message, "ref_type": ref_type}


class TickFilter:
    """Decides whether a received TIMER_TICK may update the client's countdown.

    A tick is applied only if
      * its pin is the client's current room,
      * its question_no is the question currently open on the client, and
      * its seq is higher than every tick accepted before.
    Everything else (duplicates, reordered, stale, early, other-room ticks) is
    dropped. Counters are kept for the test reports.
    """

    def __init__(self):
        self.pin = None
        self.open_question = None
        self.max_seq = -1
        self.stats = {"accepted": 0, "duplicate_or_old": 0, "wrong_question": 0,
                      "wrong_room": 0, "malformed": 0}

    def enter_room(self, pin):
        """Called on ROOM_CREATED / JOIN_OK: a new room starts a new seq space."""
        self.pin = pin
        self.open_question = None
        self.max_seq = -1

    def resume_room(self, pin):
        """Called on STATE_SYNC: same room, so the seq high-water mark is kept."""
        self.pin = pin

    def leave_room(self):
        self.pin = None
        self.open_question = None

    # Stops duplicate or late UDP ticks from messing up the countdown.
    def check(self, tick):
        """Return (accepted: bool, reason: str) and update the counters."""
        seq, qno = tick.get("seq"), tick.get("question_no")
        if not (is_int(seq) and is_int(qno) and is_int(tick.get("remaining"))):
            reason = "malformed"
        elif tick.get("pin") != self.pin or self.pin is None:
            reason = "wrong_room"
        elif qno != self.open_question:
            reason = "wrong_question"
        elif seq <= self.max_seq:
            reason = "duplicate_or_old"
        else:
            self.max_seq = seq
            self.stats["accepted"] += 1
            return True, "accepted"
        self.stats[reason] += 1
        return False, reason
