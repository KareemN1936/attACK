"""
tests/test_server.py - Integration tests against a real running server.

Each test drives Bots (tests/bot.py) over real TCP/UDP sockets against a
server process started by this file with the short quiz tests/test_quiz.json
(3 questions, 3 s each). The tests follow the error tables of the report:
Table 2.10a (malformed input), 2.10b (wrong state), 2.10c (join checks),
2.10d (answer checks), 2.10e (simultaneous events), 2.9b (UDP) and 2.9d
(RESUME), plus heartbeat time-out, host-return time-out and shutdown.

Run (from the project folder):
    python -m unittest tests/test_server.py -v
    QUICK=1 python -m unittest tests/test_server.py -v     # skip the 15 s / 30 s time-out tests
The server log is written to tests/server_test.log.
"""

import os
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, "..")
sys.path.insert(0, ROOT)
sys.path.insert(0, HERE)

from bot import Bot  # noqa: E402

QUIZ = os.path.join(HERE, "test_quiz.json")


def free_ports():
    """Two free ports, one for TCP and one for UDP."""
    ports = []
    for kind in (socket.SOCK_STREAM, socket.SOCK_DGRAM):
        s = socket.socket(socket.AF_INET, kind)
        s.bind(("127.0.0.1", 0))
        ports.append(s.getsockname()[1])
        s.close()
    return ports


class ServerProcess:
    """Starts server.py in a subprocess and waits until it accepts connections."""

    def __init__(self, logname="server_test.log"):
        self.tcp, self.udp = free_ports()
        self.log = open(os.path.join(HERE, logname), "w")
        self.proc = subprocess.Popen(
            [sys.executable, os.path.join(ROOT, "server.py"), "--quiz", QUIZ,
             "--tcp-port", str(self.tcp), "--udp-port", str(self.udp), "-v"],
            stdout=self.log, stderr=subprocess.STDOUT, cwd=ROOT)
        for _ in range(50):
            try:
                socket.create_connection(("127.0.0.1", self.tcp), timeout=0.2).close()
                return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError("server did not start")

    def bot(self, name="bot", **kw):
        return Bot("127.0.0.1", self.tcp, self.udp, name=name, **kw)

    def stop(self):
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGINT)
            try:
                self.proc.wait(5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self.log.close()


SERVER = None


def setUpModule():
    global SERVER
    SERVER = ServerProcess()


def tearDownModule():
    SERVER.stop()


class Base(unittest.TestCase):
    def setUp(self):
        self.bots = []

    def tearDown(self):
        for b in self.bots:
            b.close()

    def bot(self, name="bot", **kw):
        b = SERVER.bot(name, **kw)
        self.bots.append(b)
        return b

    def room(self, *names):
        """A host plus players already joined. Returns (host, pin, players)."""
        h = self.bot("host")
        pin = h.create_room()
        players = []
        for n in names:
            p = self.bot(n)
            self.assertEqual(p.join(pin, n)["type"], "JOIN_OK")
            players.append(p)
        time.sleep(0.2)
        h.drain()
        for p in players:
            p.drain()
        return h, pin, players

    def assertError(self, bot, code, ref_type="__any__"):
        m = bot.wait_for("ERROR")
        self.assertEqual(m["code"], code, m)
        if ref_type != "__any__":
            self.assertEqual(m["ref_type"], ref_type)
        return m


class LobbyTests(Base):
    def test_create_join_and_player_list(self):
        h = self.bot("host")
        h.send({"type": "CREATE_ROOM"})
        rc = h.wait_for("ROOM_CREATED")
        self.assertRegex(rc["pin"], r"^\d{6}$")
        self.assertRegex(rc["token"], r"^[0-9a-f]{32}$")
        self.assertEqual(rc["question_count"], 3)
        a = self.bot("ana")
        ok = a.join(rc["pin"], "ana")
        self.assertEqual((ok["type"], ok["username"], ok["pin"]), ("JOIN_OK", "ana", rc["pin"]))
        pl = h.wait_for("PLAYER_LIST")
        self.assertEqual(pl["players"], [{"username": "ana", "status": "connected"}])
        self.assertEqual(a.wait_for("PLAYER_LIST"), pl)

    def test_join_checks_in_order(self):
        h, pin, (ana,) = self.room("ana")
        b = self.bot("b")
        self.assertEqual(b.join("12345", "x")["code"], "INVALID_PIN")
        self.assertEqual(b.join("abcdef", "x")["code"], "INVALID_PIN")
        other = "%06d" % ((int(pin) + 1) % 1000000)
        self.assertEqual(b.join(other, "x")["code"], "INVALID_PIN")
        self.assertEqual(b.join(pin, "bad name!")["code"], "INVALID_USERNAME")
        self.assertEqual(b.join(pin, "a" * 17)["code"], "INVALID_USERNAME")
        self.assertEqual(b.join(pin, "")["code"], "INVALID_USERNAME")
        self.assertEqual(b.join(pin, "ANA")["code"], "NAME_TAKEN")
        self.assertEqual(b.join(pin, "ana_2")["type"], "JOIN_OK")

    def test_join_field_types(self):
        b = self.bot()
        b.send({"type": "JOIN_ROOM", "pin": 123456, "username": "x"})
        self.assertError(b, "INVALID_FIELD", "JOIN_ROOM")
        b.send({"type": "JOIN_ROOM", "pin": "123456"})
        self.assertError(b, "INVALID_FIELD", "JOIN_ROOM")

    def test_room_full(self):
        h, pin, _ = self.room()
        for i in range(20):
            self.assertEqual(self.bot().join(pin, "p%d" % i)["type"], "JOIN_OK")
        self.assertEqual(self.bot().join(pin, "p20")["code"], "ROOM_FULL")
        # ROOM_FULL is checked before the username rules (Table 2.10c)
        self.assertEqual(self.bot().join(pin, "bad name")["code"], "ROOM_FULL")

    def test_join_after_start(self):
        h, pin, _ = self.room("ana")
        h.send({"type": "START_QUIZ"})
        h.wait_for("QUESTION")
        self.assertEqual(self.bot().join(pin, "late")["code"], "QUIZ_STARTED")

    def test_start_rules(self):
        h, pin, (ana,) = self.room("ana")
        ana.send({"type": "START_QUIZ"})
        self.assertError(ana, "NOT_HOST", "START_QUIZ")
        h2 = self.bot("h2")
        h2.create_room()
        h2.send({"type": "START_QUIZ"})
        self.assertError(h2, "NOT_ENOUGH_PLAYERS")
        h.send({"type": "START_QUIZ"})
        h.wait_for("QUESTION")
        h.send({"type": "START_QUIZ"})
        self.assertError(h, "INVALID_STATE", "START_QUIZ")

    def test_player_leave_in_lobby_frees_name(self):
        h, pin, (ana, ben) = self.room("ana", "ben")
        ana.send({"type": "LEAVE"})
        pl = h.wait_for("PLAYER_LIST")
        self.assertEqual([p["username"] for p in pl["players"]], ["ben"])
        self.assertEqual(self.bot().join(pin, "Ana")["type"], "JOIN_OK")
        ana.send({"type": "START_QUIZ"})
        self.assertError(ana, "INVALID_STATE")
        ana.send({"type": "CREATE_ROOM"})
        ana.wait_for("ROOM_CREATED")

    def test_host_leave_in_lobby_closes_room(self):
        h, pin, (ana, ben) = self.room("ana", "ben")
        h.send({"type": "LEAVE"})
        for p in (ana, ben):
            m = p.wait_for("ROOM_CLOSED")
            self.assertEqual((m["pin"], m["reason"]), (pin, "HOST_LEFT"))
        self.assertEqual(self.bot().join(pin, "x")["code"], "INVALID_PIN")
        ana.send({"type": "JOIN_ROOM", "pin": "000000", "username": "ana"})
        self.assertEqual(ana.wait_for("JOIN_REJECT")["code"], "INVALID_PIN")


class MalformedTests(Base):
    def test_malformed_bodies_keep_connection(self):
        b = self.bot()
        cases = [b"not json", b"[1,2,3]", b'{"pin":"1"}', b'{"type":7}', b"\xff\xfe\xfd"]
        for body in cases:
            b.send_body(body)
            m = self.assertError(b, "BAD_FORMAT")
            self.assertIsNone(m["ref_type"])
        b.send_raw(struct.pack("!I", 0))
        self.assertError(b, "BAD_FORMAT")
        b.send({"type": "HELLO"})
        self.assertError(b, "UNKNOWN_TYPE", "HELLO")
        b.send({"type": "QUESTION"})
        self.assertError(b, "UNKNOWN_TYPE", "QUESTION")
        b.send({"type": "HEARTBEAT", "seq": 1, "token": "x"})
        self.assertError(b, "UNKNOWN_TYPE", "HEARTBEAT")
        b.send({"type": "CREATE_ROOM", "extra": [1, 2, {"x": 1}]})
        b.wait_for("ROOM_CREATED")

    def test_room_messages_when_not_joined(self):
        b = self.bot()
        for t in ("LEAVE", "START_QUIZ", "SUBMIT_ANSWER"):
            b.send({"type": t, "question_no": 1, "choice": 0})
            self.assertError(b, "INVALID_STATE", t)

    def test_already_in_room(self):
        h, pin, (ana,) = self.room("ana")
        for t in ("CREATE_ROOM", "JOIN_ROOM", "RESUME"):
            ana.send({"type": t, "pin": pin, "username": "z", "token": "0" * 32})
            self.assertError(ana, "INVALID_STATE", t)

    def test_frame_too_large_closes_connection(self):
        b = self.bot()
        b.send_raw(struct.pack("!I", 65537) + b"{")
        m = self.assertError(b, "FRAME_TOO_LARGE")
        self.assertIsNone(m["ref_type"])
        self.assertTrue(b.eof.wait(3), "server should close the connection")
        c = self.bot()
        c.create_room()

    def test_partial_and_coalesced_frames(self):
        h, pin, _ = self.room()
        b = self.bot()
        from protocol import encode_frame
        frame = encode_frame({"type": "JOIN_ROOM", "pin": pin, "username": "slow"})
        for i in range(len(frame)):
            b.send_raw(frame[i:i + 1])
            time.sleep(0.005)
        self.assertEqual(b.wait_for("JOIN_OK", "JOIN_REJECT")["type"], "JOIN_OK")
        c = self.bot()
        two = encode_frame({"type": "JOIN_ROOM", "pin": pin, "username": "slow"}) + \
            encode_frame({"type": "JOIN_ROOM", "pin": pin, "username": "fast"})
        c.send_raw(two)
        self.assertEqual(c.wait_for("JOIN_REJECT")["code"], "NAME_TAKEN")
        self.assertEqual(c.wait_for("JOIN_OK")["username"], "fast")

    def test_partial_frame_then_eof(self):
        h, pin, _ = self.room()
        b = self.bot()
        from protocol import encode_frame
        b.send_raw(encode_frame({"type": "JOIN_ROOM", "pin": pin, "username": "ghost"})[:20])
        time.sleep(0.2)
        b.drop_tcp()
        time.sleep(0.3)
        self.assertEqual(self.bot().join(pin, "ghost")["type"], "JOIN_OK")


class QuizTests(Base):
    def test_answer_checks_in_order(self):
        h, pin, (ana, ben) = self.room("ana", "ben")
        ana.send({"type": "SUBMIT_ANSWER", "question_no": 1, "choice": 1})
        self.assertError(ana, "INVALID_STATE", "SUBMIT_ANSWER")
        h.send({"type": "START_QUIZ"})
        q = ana.wait_for("QUESTION")
        self.assertNotIn("answer", q)
        self.assertNotIn("correct", q)
        h.send({"type": "SUBMIT_ANSWER", "question_no": 1, "choice": 1})
        self.assertError(h, "INVALID_STATE")
        ana.send({"type": "SUBMIT_ANSWER", "question_no": 1, "choice": "1"})
        self.assertError(ana, "INVALID_FIELD")
        ana.send({"type": "SUBMIT_ANSWER", "question_no": 1})
        self.assertError(ana, "INVALID_FIELD")
        ana.send({"type": "SUBMIT_ANSWER", "question_no": 2, "choice": 1})
        self.assertEqual(ana.wait_for("ANSWER_REJECT")["code"], "WRONG_QUESTION")
        ana.send({"type": "SUBMIT_ANSWER", "question_no": 1, "choice": 9})
        self.assertEqual(ana.wait_for("ANSWER_REJECT")["code"], "INVALID_CHOICE")
        ana.send({"type": "SUBMIT_ANSWER", "question_no": 1, "choice": 1})
        self.assertEqual(ana.wait_for("ANSWER_ACK"), {"type": "ANSWER_ACK", "question_no": 1, "choice": 1})
        ana.send({"type": "SUBMIT_ANSWER", "question_no": 1, "choice": 0})
        dup = ana.wait_for("ANSWER_REJECT")
        self.assertEqual((dup["code"], dup["choice"]), ("DUPLICATE", 1))
        ana.send({"type": "SUBMIT_ANSWER", "question_no": 1, "choice": 9})   # DUPLICATE before INVALID_CHOICE
        self.assertEqual(ana.wait_for("ANSWER_REJECT")["code"], "DUPLICATE")
        r = ana.wait_for("QUESTION_RESULT")
        self.assertEqual((r["correct"], r["your_choice"]), (1, 1))
        self.assertGreaterEqual(r["points"], 1400)
        ben_r = ben.wait_for("QUESTION_RESULT")
        self.assertEqual((ben_r["your_choice"], ben_r["points"]), (None, 0))
        ben.send({"type": "SUBMIT_ANSWER", "question_no": 1, "choice": 1})
        self.assertEqual(ben.wait_for("ANSWER_REJECT")["code"], "LATE")
        ben.send({"type": "SUBMIT_ANSWER", "question_no": 2, "choice": 1})
        self.assertEqual(ben.wait_for("ANSWER_REJECT")["code"], "WRONG_QUESTION")
        ben.wait_for("QUESTION")
        ben.send({"type": "SUBMIT_ANSWER", "question_no": 1, "choice": 1})
        self.assertEqual(ben.wait_for("ANSWER_REJECT")["code"], "LATE")

    def test_full_quiz(self):
        """Message order of Section 2.7, ticks, scores, results and the end."""
        h, pin, (ana, ben, cy) = self.room("ana", "ben", "cy")
        h.send({"type": "START_QUIZ"})
        answers = {1: (1, 1, None), 2: (1, 0, 1), 3: (0, 1, 1)}
        for k in (1, 2, 3):
            for b in (h, ana, ben, cy):
                q = b.wait_for("QUESTION")
                self.assertEqual((q["question_no"], q["total"], q["time_limit"]), (k, 3, 3))
            for bot, choice in zip((ana, ben, cy), answers[k]):
                if choice is not None:
                    bot.send({"type": "SUBMIT_ANSWER", "question_no": k, "choice": choice})
                    bot.wait_for("ANSWER_ACK")
            for bot in (ana, ben, cy):
                self.assertEqual(bot.wait_for("QUESTION_RESULT", timeout=6)["question_no"], k)
            if k < 3:
                lb = h.wait_for("LEADERBOARD")
                self.assertEqual(lb["question_no"], k)
                self.assertEqual(ana.wait_for("LEADERBOARD"), lb)
        end = h.wait_for("QUIZ_END")
        for b in (ana, ben, cy):
            self.assertEqual(b.wait_for("QUIZ_END"), end)
        self.assertFalse(any(m["type"] == "QUESTION_RESULT" for m in h.history))
        self.assertEqual(sum(m["type"] == "LEADERBOARD" for m in ana.history), 2)
        for b, name in ((ana, "ana"), (ben, "ben"), (cy, "cy")):
            results = [m for m in b.history if m["type"] == "QUESTION_RESULT"]
            total = sum(r["points"] for r in results)
            self.assertEqual(results[-1]["score"], total)
            self.assertEqual(next(r["score"] for r in end["rankings"] if r["username"] == name), total)
        scores = [r["score"] for r in end["rankings"]]
        self.assertEqual(scores, sorted(scores, reverse=True))
        for b in (h, ana, ben, cy):
            self.assertTrue(b.countdown_ok())
            self.assertEqual([r for _, r in b.tick_log], [2, 1, 0] * 3, b.name)
        self.assertEqual(self.bot().join(pin, "x")["code"], "INVALID_PIN")
        ana.send({"type": "CREATE_ROOM"})
        self.assertNotEqual(ana.wait_for("ROOM_CREATED")["pin"], None)

    def test_tick_counts(self):
        h, pin, (ana, ben) = self.room("ana", "ben")
        h.send({"type": "START_QUIZ"})
        ana.wait_for("QUESTION")
        ana.send({"type": "SUBMIT_ANSWER", "question_no": 1, "choice": 1})
        ana.wait_for("ANSWER_ACK")
        ana.wait_for("QUESTION_RESULT", timeout=6)
        self.assertTrue(ana.raw_ticks >= 2)

    def test_leave_during_quiz(self):
        h, pin, (ana, ben) = self.room("ana", "ben")
        h.send({"type": "START_QUIZ"})
        ana.wait_for("QUESTION")
        ana.send({"type": "SUBMIT_ANSWER", "question_no": 1, "choice": 1})
        ana.wait_for("ANSWER_ACK")
        ana.send({"type": "LEAVE"})
        pl = ben.wait_for("PLAYER_LIST")
        self.assertIn({"username": "ana", "status": "left"}, pl["players"])
        h.send({"type": "LEAVE"})
        end = ben.wait_for("QUIZ_END", timeout=30)
        row = next(r for r in end["rankings"] if r["username"] == "ana")
        self.assertEqual(row["status"], "left")
        self.assertGreater(row["score"], 0)


class ResumeTests(Base):
    def test_resume_during_open_question(self):
        h, pin, (ana, ben) = self.room("ana", "ben")
        h.send({"type": "START_QUIZ"})
        ana.wait_for("QUESTION")
        ana.send({"type": "SUBMIT_ANSWER", "question_no": 1, "choice": 1})
        ana.wait_for("ANSWER_ACK")
        token = ana.token
        ana.drop_tcp()
        pl = ben.wait_for("PLAYER_LIST")
        self.assertIn({"username": "ana", "status": "disconnected"}, pl["players"])
        ana.connect()
        ana.send({"type": "RESUME", "pin": pin, "token": token})
        s = ana.wait_for("STATE_SYNC", "ERROR")
        self.assertEqual(s["type"], "STATE_SYNC", s)
        self.assertEqual(s["phase"], "OPEN")
        self.assertEqual(s["your_answer"], 1)
        self.assertEqual(s["question"]["question_no"], 1)
        self.assertLessEqual(s["remaining"], 3)
        pl = ben.wait_for("PLAYER_LIST")
        self.assertIn({"username": "ana", "status": "connected"}, pl["players"])
        r = ana.wait_for("QUESTION_RESULT", timeout=6)
        self.assertEqual(r["your_choice"], 1)

    def test_resume_in_review_and_host_resume(self):
        h, pin, (ana,) = self.room("ana")
        h.send({"type": "START_QUIZ"})
        ana.wait_for("QUESTION_RESULT", timeout=6)
        htok, atok = h.token, ana.token
        h.drop_tcp()
        ana.drop_tcp()
        time.sleep(0.3)
        ana.connect()
        ana.send({"type": "RESUME", "pin": pin, "token": atok})
        s = ana.wait_for("STATE_SYNC")
        self.assertEqual(s["phase"], "REVIEW")
        self.assertEqual(s["last_result"]["question_no"], 1)
        self.assertEqual(len(s["rankings"]), 1)
        h.connect()
        h.send({"type": "RESUME", "pin": pin, "token": htok})
        hs = h.wait_for("STATE_SYNC")
        self.assertNotIn("score", hs)
        self.assertNotIn("last_result", hs)

    def test_resume_new_connection_wins(self):
        h, pin, (ana,) = self.room("ana")
        old_sock = ana.sock
        token = ana.token
        ana.connect()
        ana.send({"type": "RESUME", "pin": pin, "token": token})
        self.assertEqual(ana.wait_for("STATE_SYNC")["phase"], "LOBBY")
        old_sock.settimeout(3)
        try:
            self.assertEqual(old_sock.recv(10), b"")
        except ConnectionResetError:
            pass
        old_sock.close()
        h.send({"type": "START_QUIZ"})
        self.assertEqual(ana.wait_for("QUESTION")["question_no"], 1)

    def test_resume_refused(self):
        h, pin, (ana, ben) = self.room("ana", "ben")
        b = self.bot()
        b.send({"type": "RESUME", "pin": pin, "token": "0" * 32})
        self.assertError(b, "SESSION_INVALID", "RESUME")
        b.send({"type": "RESUME", "pin": "999999" if pin != "999999" else "999998", "token": ana.token})
        self.assertError(b, "SESSION_INVALID")
        b.send({"type": "RESUME", "pin": pin})
        self.assertError(b, "INVALID_FIELD")
        h.send({"type": "START_QUIZ"})
        ben.wait_for("QUESTION")
        tok = ben.token
        ben.send({"type": "LEAVE"})
        time.sleep(0.2)
        b.send({"type": "RESUME", "pin": pin, "token": tok})
        self.assertError(b, "SESSION_INVALID")


class ConcurrencyTests(Base):
    def test_simultaneous_same_username(self):
        h, pin, _ = self.room()
        bots = [self.bot("r%d" % i) for i in range(12)]
        barrier = threading.Barrier(len(bots))
        results = [None] * len(bots)

        def go(i):
            barrier.wait()
            results[i] = bots[i].join(pin, "Same")

        ts = [threading.Thread(target=go, args=(i,)) for i in range(len(bots))]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        types = sorted(r["type"] if r["type"] == "JOIN_OK" else r["code"] for r in results)
        self.assertEqual(types, ["JOIN_OK"] + ["NAME_TAKEN"] * 11)

    def test_simultaneous_creates_get_unique_pins(self):
        bots = [self.bot() for _ in range(25)]
        barrier = threading.Barrier(len(bots))
        pins = []
        lock = threading.Lock()

        def go(b):
            barrier.wait()
            p = b.create_room()
            with lock:
                pins.append(p)

        ts = [threading.Thread(target=go, args=(b,)) for b in bots]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        self.assertEqual(len(set(pins)), 25)

    def test_simultaneous_answers_counted_once(self):
        h, pin, players = self.room(*["p%d" % i for i in range(8)])
        h.send({"type": "START_QUIZ"})
        for p in players:
            p.wait_for("QUESTION")
        barrier = threading.Barrier(len(players))

        def spam(p):
            barrier.wait()
            for c in (1, 0, 2, 1):
                p.send({"type": "SUBMIT_ANSWER", "question_no": 1, "choice": c})

        ts = [threading.Thread(target=spam, args=(p,)) for p in players]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        for p in players:
            ack = p.wait_for("ANSWER_ACK")
            self.assertEqual(ack["choice"], 1)
            r = p.wait_for("QUESTION_RESULT", timeout=6)
            self.assertEqual(r["your_choice"], 1)
            dups = [m for m in p.history if m["type"] == "ANSWER_REJECT"]
            self.assertEqual([d["code"] for d in dups], ["DUPLICATE"] * 3)

    def test_start_races_join(self):
        """Table 2.10e: every racing join is either in the quiz or refused."""
        h, pin, _ = self.room("first")
        bots = [self.bot() for _ in range(10)]
        results = []
        lock = threading.Lock()

        def join(i):
            r = bots[i].join(pin, "j%d" % i)
            with lock:
                results.append((i, r))

        ts = [threading.Thread(target=join, args=(i,)) for i in range(10)]
        for t in ts:
            t.start()
        h.send({"type": "START_QUIZ"})
        for t in ts:
            t.join()
        for i, r in results:
            if r["type"] == "JOIN_OK":
                bots[i].wait_for("QUESTION")
            else:
                self.assertEqual(r["code"], "QUIZ_STARTED")


class UdpTests(Base):
    def test_invalid_datagrams_ignored(self):
        h, pin, (ana,) = self.room("ana")
        u = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        for d in (b"garbage", b"{}", b'{"type":"HEARTBEAT","seq":"1","token":"x"}',
                  b'{"type":"HEARTBEAT","seq":1,"token":"' + b"0" * 32 + b'"}', b"x" * 2000):
            u.sendto(d, ("127.0.0.1", SERVER.udp))
        u.settimeout(1)
        with self.assertRaises(socket.timeout):
            u.recvfrom(100)
        u.close()
        h.send({"type": "START_QUIZ"})
        ana.wait_for("QUESTION_RESULT", timeout=6)
        self.assertGreaterEqual(len(ana.tick_log), 2)

    def test_heartbeat_from_wrong_ip_ignored(self):
        if not sys.platform.startswith("linux"):
            self.skipTest("needs 127.0.0.2 on the loopback interface")
        h, pin, (ana,) = self.room("ana")
        spoof = self.bot("spoof", udp_bind="127.0.0.2")
        self.assertEqual(spoof.join(pin, "spoof")["type"], "JOIN_OK")
        time.sleep(0.5)
        h.send({"type": "START_QUIZ"})
        spoof.wait_for("QUESTION_RESULT", timeout=6)
        self.assertEqual(spoof.raw_ticks, 0)
        self.assertGreaterEqual(ana.raw_ticks, 2)


@unittest.skipIf(os.environ.get("QUICK"), "slow time-out tests skipped (QUICK=1)")
class TimeoutTests(Base):
    def test_heartbeat_timeout(self):
        h, pin, (ana,) = self.room("ana")
        silent = self.bot("silent", heartbeat=False)
        self.assertEqual(silent.join(pin, "silent")["type"], "JOIN_OK")
        t0 = time.monotonic()
        self.assertTrue(silent.eof.wait(20), "server should close a silent client")
        waited = time.monotonic() - t0
        self.assertGreater(waited, 14)
        pl = h.wait_for("PLAYER_LIST")
        while {"username": "silent", "status": "disconnected"} not in pl["players"]:
            pl = h.wait_for("PLAYER_LIST")
        self.assertIn({"username": "ana", "status": "connected"}, pl["players"])

    def test_host_return_limit(self):
        h, pin, (ana,) = self.room("ana")
        h.drop_tcp()
        time.sleep(1)
        self.assertEqual(self.bot().join(pin, "during")["type"], "JOIN_OK")
        m = ana.wait_for("ROOM_CLOSED", timeout=35)
        self.assertEqual(m["reason"], "HOST_LEFT")


class ShutdownTest(unittest.TestCase):
    def test_ctrl_c_closes_rooms(self):
        srv = ServerProcess("server_shutdown_test.log")
        try:
            h = srv.bot("h")
            pin = h.create_room()
            a = srv.bot("a")
            a.join(pin, "a")
            h2 = srv.bot("h2")
            h2.create_room()
            srv.proc.send_signal(signal.SIGINT)
            for b in (h, a, h2):
                self.assertEqual(b.wait_for("ROOM_CLOSED")["reason"], "SERVER_SHUTDOWN")
            self.assertEqual(srv.proc.wait(5), 0)
            for b in (h, a, h2):
                b.close()
        finally:
            srv.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
