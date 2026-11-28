"""
room.py - Quiz rooms: the authoritative state of one quiz and its rules.

A Room holds its host, its players (in join order), its questions, its phase
(LOBBY, OPEN(k), REVIEW(k), ENDED; report Table 2b), its countdown and its
scores. Rooms never share state, so a problem in one room cannot affect another.

Concurrency (report Section 3):
* Every Room has one lock (room.lock). Every request handler, every timer step
  of the room thread, the heartbeat handler and the liveness monitor run their
  whole check-and-act sequence while holding it. A request is therefore always
  handled entirely before or entirely after a phase change, never in between.
* Messages are not written to sockets while the lock is held: Connection.send()
  only appends a ready-made frame to that connection's outgoing queue, and the
  connection's writer thread does the sendall(). Because the frames are queued
  inside the locked section, every client receives the room's messages in the
  order the room produced them.
* Lock order: a thread may take the registry lock while holding a room lock,
  never the other way round. This fixed order rules out deadlock between the
  two kinds of lock.

Each started quiz runs one room thread (Room._run), which opens questions, sends
the 1 s TIMER_TICKs over UDP, closes questions at deadline + 0.5 s, publishes
results and ends the room.
"""

import json
import logging
import secrets
import threading
import time

from protocol import (
    CONNECTED, DEFAULT_TIME_LIMIT, DISCONNECTED, ENDED, GRACE, HEARTBEAT_TIMEOUT,
    HOST_RETURN_TIMEOUT, LEFT, LOBBY, MAX_BODY, MAX_PLAYERS, OPEN, REVIEW,
    REVIEW_TIME, ProtocolError, encode_body, get_int, valid_pin, valid_username,
)

log = logging.getLogger("attack.room")


class Question:
    """One multiple-choice question. answer is the 0-based index of the correct
    choice and is never sent to clients inside QUESTION."""

    __slots__ = ("text", "choices", "answer", "time_limit")

    def __init__(self, text, choices, answer, time_limit):
        self.text, self.choices, self.answer, self.time_limit = text, choices, answer, time_limit


# Checked at startup so a broken quiz fails right away.
def load_quiz(path, time_limit_override=None):
    """Load and validate a quiz file.

    Input : path of a JSON file {"title": ..., "questions": [{"text", "choices",
            "answer", optional "time_limit"}, ...]}; optional override of every
            question's time limit (used for short test runs).
    Output: (title, list of Question).
    Raises ValueError with a readable message if the file is not valid, so the
    server refuses to start with a broken quiz instead of failing mid-game.
    """
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, dict) or not isinstance(data.get("questions"), list):
        raise ValueError("the file must be an object with a 'questions' list")
    questions = []
    for i, q in enumerate(data["questions"], 1):
        where = "question %d" % i
        if not isinstance(q, dict):
            raise ValueError(where + " is not an object")
        text, choices, answer = q.get("text"), q.get("choices"), q.get("answer")
        limit = q.get("time_limit", DEFAULT_TIME_LIMIT)
        if not isinstance(text, str) or not text.strip():
            raise ValueError(where + ": 'text' must be a non-empty string")
        if (not isinstance(choices, list) or len(choices) < 2
                or not all(isinstance(c, str) and c for c in choices)):
            raise ValueError(where + ": 'choices' must list at least 2 strings")
        if not isinstance(answer, int) or isinstance(answer, bool) \
                or not 0 <= answer < len(choices):
            raise ValueError(where + ": 'answer' must be the index of one choice")
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise ValueError(where + ": 'time_limit' must be a positive integer")
        if time_limit_override:
            limit = time_limit_override
        questions.append(Question(text, list(choices), answer, limit))
        # A QUESTION must fit in one frame (Section 2.2.1).
        probe = {"type": "QUESTION", "question_no": i, "total": 999, "text": text,
                 "choices": choices, "time_limit": limit}
        if len(encode_body(probe)) > MAX_BODY:
            raise ValueError(where + " is too long for one frame")
    if not questions:
        raise ValueError("the quiz has no questions")
    return data.get("title", "Quiz"), questions


BASE_POINTS = 1000
SPEED_BONUS = 500


# Time comes from the server clock so clients can't fake it.
def compute_points(correct, elapsed, time_limit):
    """Points for one answer.

    Input : correct (bool); elapsed = server arrival time - question open time,
            in seconds; time_limit = T of the question.
    Output: 0 for a wrong or missing answer; otherwise
            1000 + round(500 * (1 - min(elapsed, T) / T)),
            i.e. 1500 for an instant answer, 1000 at the deadline or in the grace.
    """
    if not correct:
        return 0
    elapsed = min(max(elapsed, 0.0), float(time_limit))
    return BASE_POINTS + int(SPEED_BONUS * (1 - elapsed / time_limit) + 0.5)


class Participant:
    """The host or a player of one room. The record outlives its TCP connection:
    a disconnection only sets status to 'disconnected' (Section 2.9.4)."""

    def __init__(self, token, username, is_host, conn):
        self.token = token
        self.username = username
        self.is_host = is_host
        self.conn = conn
        self.ip = conn.ip                 # IP that joined; RESUME/HEARTBEAT must match
        self.status = CONNECTED
        self.udp_addr = None
        self.hb_max_seq = -1
        self.last_heartbeat = time.monotonic()
        self.disconnected_at = None
        self.score = 0
        self.answers = {}                 # question_no -> (choice, arrival monotonic time)
        self.last_result = None

    @property
    def label(self):
        return "host" if self.is_host else self.username


class Room:
    """One quiz room. Every public method takes self.lock for its whole body."""

    def __init__(self, server, quiz):
        self.server = server
        self.registry = server.registry
        self.quiz = quiz
        self.pin = None
        self.lock = threading.RLock()     # re-entrant: helpers may be nested
        self.phase = LOBBY
        self.k = 0
        self.t0 = None
        self.deadline = None
        self.tick_seq = 0
        self.host = None
        self.players = []
        self.by_token = {}
        self.destroyed = False
        self.stop_event = threading.Event()
        self.thread = None

    # Lock stops a player joining before the host gets the PIN.
    @classmethod
    def create(cls, server, conn):
        """CREATE_ROOM: build a room with conn as host and reply ROOM_CREATED.

        PIN allocation and registration happen in one registry-locked step
        (Registry.add_room), so two simultaneous CREATE_ROOMs never get the same
        PIN. The new room's lock is held first, so no other request can reach
        the room before ROOM_CREATED is queued for the host.
        """
        room = cls(server, server.quiz)
        with room.lock:
            room.registry.add_room(room)
            token = room.registry.new_token(room)
            room.host = Participant(token, None, True, conn)
            room.by_token[token] = room.host
            conn.attach(room, room.host)
            conn.send({"type": "ROOM_CREATED", "pin": room.pin, "token": token,
                       "question_count": len(room.quiz)})
            log.info("room %s created by %s (%d questions)", room.pin, conn.name, len(room.quiz))
        return room

    # Lock stops two players taking the same name at once.
    def join(self, conn, username):
        """JOIN_ROOM checks of Table 2.10c, in order, then JOIN_OK + PLAYER_LIST."""
        with self.lock:
            if self.destroyed:
                return self._join_reject(conn, "INVALID_PIN", "No room has this PIN")
            if self.phase != LOBBY:
                return self._join_reject(conn, "QUIZ_STARTED", "The quiz has already started")
            if len(self.players) >= MAX_PLAYERS:
                return self._join_reject(conn, "ROOM_FULL",
                                         "The room is full (%d players)" % MAX_PLAYERS)
            if not valid_username(username):
                return self._join_reject(conn, "INVALID_USERNAME",
                                         "Use 1 to 16 letters, digits or _")
            if any(p.username.lower() == username.lower() for p in self.players):
                return self._join_reject(conn, "NAME_TAKEN",
                                         "The username %s is already used in this room" % username)
            token = self.registry.new_token(self)
            p = Participant(token, username, False, conn)
            self.players.append(p)
            self.by_token[token] = p
            conn.attach(self, p)
            conn.send({"type": "JOIN_OK", "pin": self.pin, "token": token,
                       "username": username, "question_count": len(self.quiz)})
            log.info("room %s: %s joined from %s (players: %d)",
                     self.pin, username, conn.name, len(self.players))
            self._send_player_list()

    def _join_reject(self, conn, code, message):
        conn.send({"type": "JOIN_REJECT", "code": code, "message": message})
        log.info("room %s: join refused for %s: %s", self.pin, conn.name, code)

    def leave(self, conn):
        """LEAVE (Table 2.3d). No reply; the connection returns to not-joined."""
        with self.lock:
            p = self._member(conn)
            conn.detach()
            p.conn = None
            if p.is_host:
                if self.phase == LOBBY:
                    log.info("room %s: host left the lobby, closing", self.pin)
                    self._close("HOST_LEFT")
                else:
                    p.status = LEFT
                    log.info("room %s: host left, quiz continues", self.pin)
                return
            if self.phase == LOBBY:
                self.players.remove(p)
                del self.by_token[p.token]
                self.registry.drop_token(p.token)
            else:
                p.status = LEFT
            log.info("room %s: %s left", self.pin, p.username)
            self._send_player_list()

    # IP check makes it harder for someone else to use a stolen token.
    def resume(self, conn, token):
        """RESUME: attach a new connection to an existing participant (Table 2.9d)
        and reply STATE_SYNC in the same atomic step."""
        with self.lock:
            p = self.by_token.get(token)
            if self.destroyed or p is None or p.status == LEFT:
                raise ProtocolError("SESSION_INVALID", "This session can no longer be resumed")
            if conn.ip != p.ip:
                raise ProtocolError("SESSION_INVALID", "RESUME must come from the same IP address")
            old = p.conn
            if old is not None:
                old.detach()
                old.abort()
                log.info("room %s: %s replaced connection %s", self.pin, p.label, old.name)
            conn.attach(self, p)
            p.conn = conn
            p.status = CONNECTED
            p.disconnected_at = None
            p.last_heartbeat = time.monotonic()
            conn.send(self._state_sync(p))
            log.info("room %s: %s resumed on %s (phase %s)", self.pin, p.label, conn.name, self.phase)
            if not p.is_host:
                self._send_player_list()

    # Player is kept so they can resume with their score.
    def connection_lost(self, conn):
        """Called by the connection's reader thread when its TCP connection ends.
        Marks the participant disconnected; never deletes it (Table 2.9c)."""
        with self.lock:
            p = conn.participant
            if conn.room is not self or p is None or p.conn is not conn:
                return                               # replaced by RESUME: clean-up ignored
            conn.detach()
            p.conn = None
            if self.destroyed or p.status == LEFT:
                return
            p.status = DISCONNECTED
            p.disconnected_at = time.monotonic()
            log.info("room %s: %s disconnected (phase %s)", self.pin, p.label, self.phase)
            if not p.is_host:
                self._send_player_list()

    def start(self, conn):
        """START_QUIZ (Table 2.10b): host only, from LOBBY, with a connected player.
        Opens question 1 at once, inside the lock, then starts the room thread."""
        with self.lock:
            p = self._member(conn)
            if not p.is_host:
                raise ProtocolError("NOT_HOST", "Only the host can start the quiz")
            if self.phase != LOBBY:
                raise ProtocolError("INVALID_STATE", "The quiz has already started")
            if not any(pl.status == CONNECTED for pl in self.players):
                raise ProtocolError("NOT_ENOUGH_PLAYERS", "No player is connected")
            log.info("room %s: quiz started (players: %d)", self.pin, len(self.players))
            self._open_question(1)
            self.thread = threading.Thread(target=self._run, name="room-" + self.pin, daemon=True)
            self.thread.start()

    # Lock makes sure each answer is either counted or rejected.
    def submit(self, conn, msg):
        """SUBMIT_ANSWER checks of Table 2.10d, in order; records the first
        accepted answer with its server arrival time."""
        with self.lock:
            p = self._member(conn)
            if p.is_host:
                raise ProtocolError("INVALID_STATE", "The host does not answer questions")
            if self.phase == LOBBY:
                raise ProtocolError("INVALID_STATE", "The quiz has not started yet")
            qno = get_int(msg, "question_no")
            choice = get_int(msg, "choice")
            now = time.monotonic()
            closed = self.phase != OPEN or now > self.deadline + GRACE
            if qno < self.k or (qno == self.k and closed):
                return self._answer_reject(conn, "LATE", qno, "Question %d is closed" % qno)
            if qno > self.k:
                return self._answer_reject(conn, "WRONG_QUESTION", qno,
                                           "Question %d is not open" % qno)
            if self.k in p.answers:
                return self._answer_reject(conn, "DUPLICATE", qno,
                                           "You have already answered this question",
                                           choice=p.answers[self.k][0])
            if not 0 <= choice < len(self.quiz[self.k - 1].choices):
                return self._answer_reject(conn, "INVALID_CHOICE", qno,
                                           "Choice %d does not exist" % choice)
            p.answers[self.k] = (choice, now)
            conn.send({"type": "ANSWER_ACK", "question_no": qno, "choice": choice})
            log.info("room %s: Q%d %s answered %d after %.2f s",
                     self.pin, qno, p.username, choice, now - self.t0)

    def _answer_reject(self, conn, code, qno, message, choice=None):
        m = {"type": "ANSWER_REJECT", "code": code, "question_no": qno, "message": message}
        if choice is not None:
            m["choice"] = choice
        conn.send(m)
        log.info("room %s: answer refused for %s: %s", self.pin, conn.name, code)

    def _open_question(self, k):
        """Enter OPEN(k) and send QUESTION k (no correct answer) to everyone."""
        q = self.quiz[k - 1]
        self.phase, self.k = OPEN, k
        self.t0 = time.monotonic()
        self.deadline = self.t0 + q.time_limit
        self._broadcast({"type": "QUESTION", "question_no": k, "total": len(self.quiz),
                         "text": q.text, "choices": q.choices, "time_limit": q.time_limit})
        log.info("room %s: question %d/%d open (%d s)", self.pin, k, len(self.quiz), q.time_limit)

    def _send_tick(self, remaining):
        """One TIMER_TICK datagram to the host and every connected player whose
        UDP address is registered. Lost ticks are never retransmitted."""
        self.tick_seq += 1
        active = [p for p in self.players if p.status != LEFT]
        msg = {"type": "TIMER_TICK", "seq": self.tick_seq, "pin": self.pin,
               "question_no": self.k, "remaining": remaining,
               "answered": sum(1 for p in active if self.k in p.answers),
               "total_players": len(active)}
        for p in self._members():
            if p.status == CONNECTED and p.udp_addr is not None:
                self.server.send_udp(p.udp_addr, msg)

    # Runs under the lock so no answer gets in after scoring.
    def _close_question(self):
        """At deadline + 0.5 s: stop accepting answers, score question k, send
        QUESTION_RESULT to each connected player, then LEADERBOARD (or QUIZ_END
        after the last question). One atomic step under the room lock."""
        q = self.quiz[self.k - 1]
        last = self.k == len(self.quiz)
        self.phase = REVIEW
        for p in self.players:
            ans = p.answers.get(self.k)
            choice = ans[0] if ans else None
            points = compute_points(ans is not None and choice == q.answer,
                                    ans[1] - self.t0 if ans else 0, q.time_limit)
            p.score += points
            p.last_result = {"question_no": self.k, "correct": q.answer,
                             "your_choice": choice, "points": points, "score": p.score}
            if p.conn is not None:
                p.conn.send(dict({"type": "QUESTION_RESULT"}, **p.last_result))
        log.info("room %s: question %d closed, %d/%d answered", self.pin, self.k,
                 sum(1 for p in self.players if self.k in p.answers), len(self.players))
        if last:
            self._broadcast({"type": "QUIZ_END", "rankings": self.rankings()})
            log.info("room %s: quiz over: %s", self.pin,
                     ", ".join("%s=%d" % (r["username"], r["score"]) for r in self.rankings()))
            self._destroy()
        else:
            self._broadcast({"type": "LEADERBOARD", "question_no": self.k,
                             "rankings": self.rankings()})

    # Ticks are timed from the question start so delays don't add up.
    def _run(self):
        """Room thread: drives the timing of the whole quiz (Section 2.4.5).

        Waits are done on stop_event so that a server shutdown or room closure
        wakes the thread at once. Times are measured on the monotonic clock
        relative to t0, so the ticks do not drift even if one step is slow.
        """
        try:
            for k in range(1, len(self.quiz) + 1):
                with self.lock:
                    if self.destroyed:
                        return
                    if k > 1:
                        self._open_question(k)
                    t0, limit = self.t0, self.quiz[k - 1].time_limit
                for i in range(1, limit + 1):
                    if self.stop_event.wait(max(0.0, t0 + i - time.monotonic())):
                        return
                    with self.lock:
                        if self.destroyed:
                            return
                        self._send_tick(limit - i)
                if self.stop_event.wait(max(0.0, t0 + limit + GRACE - time.monotonic())):
                    return
                with self.lock:
                    if self.destroyed:
                        return
                    self._close_question()
                if k < len(self.quiz) and self.stop_event.wait(REVIEW_TIME):
                    return
        except Exception:
            log.exception("room %s: timer failed", self.pin)
            with self.lock:
                if not self.destroyed:
                    self._close("SERVER_ERROR")

    # Old heartbeats can't change the address back.
    def heartbeat(self, token, addr, seq):
        """HEARTBEAT (Section 2.5.2). Returns a short string for the log.
        The UDP address is updated only from a higher seq, so a delayed old
        datagram cannot redirect ticks to an outdated address."""
        with self.lock:
            p = self.by_token.get(token)
            if self.destroyed or p is None:
                return "unknown token"
            if p.status == LEFT:
                return "ignored (left)"
            if addr[0] != p.ip:
                return "wrong source IP"
            p.last_heartbeat = time.monotonic()
            if seq > p.hb_max_seq:
                p.hb_max_seq = seq
                if p.udp_addr != addr:
                    log.info("room %s: %s UDP address %s:%d", self.pin, p.label, *addr)
                p.udp_addr = addr
                return "ok"
            return "ok (old seq, address kept)"

    # TCP can take long to notice a dead client, so we use heartbeats.
    def check_timeouts(self, now):
        """Called about every 0.5 s by the monitor thread.
        * A connected participant silent on UDP for 15 s is cut off: its TCP
          socket is closed, and the reader thread runs connection_lost().
        * A host lost in LOBBY for 30 s closes the room (HOST_LEFT)."""
        with self.lock:
            if self.destroyed:
                return
            for p in self._members():
                if p.conn is not None and now - p.last_heartbeat > HEARTBEAT_TIMEOUT:
                    log.info("room %s: no heartbeat from %s for %d s, closing its connection",
                             self.pin, p.label, HEARTBEAT_TIMEOUT)
                    p.conn.abort()
            h = self.host
            if (self.phase == LOBBY and h.status == DISCONNECTED
                    and now - h.disconnected_at > HOST_RETURN_TIMEOUT):
                log.info("room %s: host did not return within %d s", self.pin, HOST_RETURN_TIMEOUT)
                self._close("HOST_LEFT")

    def shutdown(self):
        """Server is stopping: ROOM_CLOSED(SERVER_SHUTDOWN) to every member."""
        with self.lock:
            if not self.destroyed:
                self._close("SERVER_SHUTDOWN")

    # ---------------- helpers (lock held by caller) ----------------
    def _member(self, conn):
        """Return the participant bound to conn, or raise INVALID_STATE if the
        connection was detached meanwhile (e.g. the room just ended)."""
        p = conn.participant
        if self.destroyed or conn.room is not self or p is None:
            raise ProtocolError("INVALID_STATE", "You are not in a room")
        return p

    def _members(self):
        """Host and players that have not left."""
        out = [self.host] if self.host and self.host.status != LEFT else []
        return out + [p for p in self.players if p.status != LEFT]

    def _broadcast(self, msg):
        """Queue msg for the host and every connected player ("all" in Table 2.4a)."""
        for p in self._members():
            if p.conn is not None:
                p.conn.send(msg)

    def _send_player_list(self):
        self._broadcast({"type": "PLAYER_LIST", "pin": self.pin, "players": self._player_list()})

    def _player_list(self):
        return [{"username": p.username, "status": p.status} for p in self.players]

    def rankings(self):
        """Ranking entries for LEADERBOARD / QUIZ_END (Section 3.5): higher score
        first; equal scores share a rank (1, 1, 3) and are listed by username."""
        ordered = sorted(self.players, key=lambda p: (-p.score, p.username.lower()))
        out, rank, prev = [], 0, None
        for i, p in enumerate(ordered, 1):
            if p.score != prev:
                rank, prev = i, p.score
            out.append({"rank": rank, "username": p.username, "score": p.score,
                        "status": p.status})
        return out

    def _state_sync(self, p):
        """STATE_SYNC contents per phase (Table 2.5c); host omits player fields."""
        m = {"type": "STATE_SYNC", "phase": self.phase}
        if not p.is_host:
            m["score"] = p.score
        if self.phase == LOBBY:
            m["players"] = self._player_list()
        elif self.phase == OPEN:
            q = self.quiz[self.k - 1]
            m["question"] = {"question_no": self.k, "total": len(self.quiz),
                             "text": q.text, "choices": q.choices}
            m["remaining"] = int(max(0.0, self.deadline - time.monotonic()))
            if not p.is_host:
                ans = p.answers.get(self.k)
                m["your_answer"] = ans[0] if ans else None
        elif self.phase == REVIEW:
            if not p.is_host:
                m["last_result"] = p.last_result
            m["rankings"] = self.rankings()
        return m

    def _close(self, reason):
        """ROOM_CLOSED(reason) to every member, then destroy the room."""
        self._broadcast({"type": "ROOM_CLOSED", "pin": self.pin, "reason": reason})
        log.info("room %s closed: %s", self.pin, reason)
        self._destroy()

    # Clients go back to the menu without restarting.
    def _destroy(self):
        """Enter ENDED: free the PIN and tokens and return every member's
        connection to the not-joined state (the connections stay open)."""
        self.phase = ENDED
        self.destroyed = True
        self.stop_event.set()
        for p in [self.host] + self.players:
            if p is not None and p.conn is not None:
                p.conn.detach()
                p.conn = None
        self.registry.remove_room(self)              # room lock -> registry lock
