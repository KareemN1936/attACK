"""
tests/test_protocol.py - Unit tests that need no network.

Covers the TCP framing (report Section 2.2, including the exact worked example
of Table 2.2b), the TIMER_TICK filter (Table 2.9b), the scoring formula and
ranking rules (Section 3.5) and quiz-file validation.

Run:  python -m unittest tests/test_protocol.py -v      (from the project folder)
"""

import json
import os
import struct
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from protocol import (  # noqa: E402
    MAX_BODY, FrameReader, ProtocolError, TickFilter, decode_datagram,
    encode_datagram, encode_frame, get_int,
)
from room import compute_points, load_quiz  # noqa: E402


class FramingTests(unittest.TestCase):
    def test_worked_example_of_table_2_2b(self):
        """Frames of 57 and 20 bytes received as 3 + 30 + 44 bytes."""
        f1 = encode_frame({"type": "JOIN_ROOM", "pin": "482913", "username": "maya"})
        f2 = encode_frame({"type": "LEAVE"})
        self.assertEqual(f1[:4], b"\x00\x00\x00\x35")
        self.assertEqual(len(f1), 57)
        self.assertEqual(f2[:4], b"\x00\x00\x00\x10")
        self.assertEqual(len(f2), 20)
        stream = f1 + f2
        r = FrameReader()
        self.assertEqual(r.feed(stream[:3]), [])
        self.assertEqual(r.feed(stream[3:33]), [])
        evs = r.feed(stream[33:])
        self.assertEqual([e.msg["type"] for e in evs], ["JOIN_ROOM", "LEAVE"])
        self.assertEqual(r.pending(), 0)

    def test_byte_by_byte(self):
        stream = b"".join(encode_frame({"type": "SUBMIT_ANSWER", "question_no": i, "choice": 1})
                          for i in range(1, 6))
        r = FrameReader()
        msgs = []
        for i in range(len(stream)):
            msgs += [e.msg for e in r.feed(stream[i:i + 1])]
        self.assertEqual([m["question_no"] for m in msgs], [1, 2, 3, 4, 5])

    def test_split_inside_multibyte_character(self):
        frame = encode_frame({"type": "JOIN_ROOM", "pin": "000001", "username": "élève"})
        cut = frame.index("é".encode("utf-8")) + 1
        r = FrameReader()
        self.assertEqual(r.feed(frame[:cut]), [])
        (ev,) = r.feed(frame[cut:])
        self.assertEqual(ev.msg["username"], "élève")

    def test_length_counts_bytes_not_characters(self):
        frame = encode_frame({"type": "X", "t": "é"})
        (length,) = struct.unpack("!I", frame[:4])
        self.assertEqual(length, len(frame) - 4)
        self.assertEqual(length, len('{"type":"X","t":"é"}'.encode("utf-8")))

    def test_bad_bodies_keep_stream_in_step(self):
        bad = [b"", b"not json", b"[1,2]", b'{"no":"type"}', b'{"type":5}', b"\xff\xfe"]
        stream = b"".join(struct.pack("!I", len(b)) + b for b in bad)
        stream += encode_frame({"type": "LEAVE"})
        evs = FrameReader().feed(stream)
        self.assertEqual([e.kind for e in evs], ["bad"] * 6 + ["message"])
        self.assertTrue(all(e.error.code == "BAD_FORMAT" for e in evs[:6]))
        self.assertEqual(evs[-1].msg, {"type": "LEAVE"})

    def test_too_large_stops_the_reader(self):
        r = FrameReader()
        evs = r.feed(struct.pack("!I", MAX_BODY + 1) + b"x" * 10)
        self.assertEqual([e.kind for e in evs], ["too_large"])
        self.assertEqual(r.feed(encode_frame({"type": "LEAVE"})), [])

    def test_max_size_body_is_accepted(self):
        filler = "a" * (MAX_BODY - len('{"type":"X","f":""}'))
        frame = encode_frame({"type": "X", "f": filler})
        self.assertEqual(len(frame) - 4, MAX_BODY)
        (ev,) = FrameReader().feed(frame)
        self.assertEqual(ev.kind, "message")
        with self.assertRaises(ValueError):
            encode_frame({"type": "X", "f": filler + "a"})

    def test_datagrams(self):
        d = encode_datagram({"type": "HEARTBEAT", "seq": 1, "token": "a" * 32})
        self.assertEqual(decode_datagram(d)["seq"], 1)
        self.assertIsNone(decode_datagram(b"garbage"))
        self.assertIsNone(decode_datagram(b"{" + b" " * 1100 + b"}"))
        with self.assertRaises(ValueError):
            encode_datagram({"type": "X", "pad": "p" * 1100})

    def test_integer_fields_reject_bool_and_strings(self):
        self.assertEqual(get_int({"choice": 2}, "choice"), 2)
        for bad in ({"choice": True}, {"choice": "2"}, {"choice": 2.0}, {}):
            with self.assertRaises(ProtocolError) as cm:
                get_int(bad, "choice")
            self.assertEqual(cm.exception.code, "INVALID_FIELD")


def tick(seq, q=1, pin="111111", remaining=10):
    return {"type": "TIMER_TICK", "seq": seq, "pin": pin, "question_no": q,
            "remaining": remaining, "answered": 0, "total_players": 1}


class TickFilterTests(unittest.TestCase):
    """The rows of report Table 2.9b."""

    def setUp(self):
        self.f = TickFilter()
        self.f.enter_room("111111")
        self.f.open_question = 1

    def test_lost_tick_next_one_applies(self):
        self.assertTrue(self.f.check(tick(1))[0])
        self.assertTrue(self.f.check(tick(3))[0])

    def test_duplicate_dropped(self):
        self.assertTrue(self.f.check(tick(3))[0])
        self.assertEqual(self.f.check(tick(3)), (False, "duplicate_or_old"))

    def test_reordered_dropped(self):
        self.assertTrue(self.f.check(tick(6))[0])
        self.assertEqual(self.f.check(tick(5)), (False, "duplicate_or_old"))

    def test_after_close_and_before_open_dropped(self):
        self.f.open_question = None
        self.assertEqual(self.f.check(tick(19, q=1)), (False, "wrong_question"))
        self.f.open_question = 1
        self.assertEqual(self.f.check(tick(20, q=2)), (False, "wrong_question"))
        self.f.open_question = 2
        self.assertTrue(self.f.check(tick(21, q=2))[0])

    def test_other_room_dropped_even_with_reset_seq(self):
        self.assertTrue(self.f.check(tick(50))[0])
        self.f.enter_room("222222")
        self.f.open_question = 1
        self.assertEqual(self.f.check(tick(51, pin="111111")), (False, "wrong_room"))
        self.assertTrue(self.f.check(tick(1, pin="222222"))[0])

    def test_resume_keeps_seq(self):
        self.assertTrue(self.f.check(tick(10))[0])
        self.f.resume_room("111111")
        self.assertEqual(self.f.check(tick(9)), (False, "duplicate_or_old"))

    def test_malformed(self):
        self.assertEqual(self.f.check({"type": "TIMER_TICK", "seq": "x"}), (False, "malformed"))


class ScoringTests(unittest.TestCase):
    def test_formula(self):
        self.assertEqual(compute_points(False, 1.0, 20), 0)
        self.assertEqual(compute_points(True, 0.0, 20), 1500)
        self.assertEqual(compute_points(True, 2.0, 20), 1450)
        self.assertEqual(compute_points(True, 10.0, 20), 1250)
        self.assertEqual(compute_points(True, 20.0, 20), 1000)
        self.assertEqual(compute_points(True, 20.4, 20), 1000)

    def test_monotonic(self):
        pts = [compute_points(True, t / 10, 20) for t in range(0, 206)]
        self.assertEqual(pts, sorted(pts, reverse=True))


class RankingTests(unittest.TestCase):
    def test_ties_share_rank(self):
        from room import Room

        class P:
            def __init__(self, n, s):
                self.username, self.score, self.status = n, s, "connected"

        class FakeServer:
            registry = None
        r = Room(FakeServer(), [])
        r.players = [P("zed", 900), P("Amy", 1200), P("bob", 900), P("cy", 0)]
        out = r.rankings()
        self.assertEqual([(x["rank"], x["username"]) for x in out],
                         [(1, "Amy"), (2, "bob"), (2, "zed"), (4, "cy")])


class QuizFileTests(unittest.TestCase):
    def write(self, data):
        fd, path = tempfile.mkstemp(suffix=".json")
        with os.fdopen(fd, "w") as f:
            json.dump(data, f)
        self.addCleanup(os.remove, path)
        return path

    def test_real_quiz_files_load(self):
        here = os.path.dirname(os.path.abspath(__file__))
        title, qs = load_quiz(os.path.join(here, "..", "questions.json"))
        self.assertEqual(len(qs), 10)
        self.assertTrue(all(q.time_limit == 20 for q in qs))
        _, qs = load_quiz(os.path.join(here, "test_quiz.json"), time_limit_override=7)
        self.assertTrue(all(q.time_limit == 7 for q in qs))

    def test_invalid_files_rejected(self):
        bad = [
            {"questions": []},
            {"questions": [{"text": "q", "choices": ["only one"], "answer": 0}]},
            {"questions": [{"text": "q", "choices": ["a", "b"], "answer": 2}]},
            {"questions": [{"text": "q", "choices": ["a", "b"], "answer": True}]},
            {"questions": [{"text": "", "choices": ["a", "b"], "answer": 0}]},
            {"questions": [{"text": "q", "choices": ["a", "b"], "answer": 0, "time_limit": 0}]},
            [1, 2, 3],
        ]
        for data in bad:
            with self.assertRaises(ValueError, msg=str(data)):
                load_quiz(self.write(data))


if __name__ == "__main__":
    unittest.main(verbosity=2)
