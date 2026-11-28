"""
tests/simulate.py - Load / concurrency demo: several rooms with several players each.

Starts R hosts and R x P player bots (default 3 rooms x 5 players, the minimum
of functional requirement 7) against a running server, possibly on another
machine. All rooms run at the same time. Each bot answers every question with
a random choice after a random delay (some bots skip questions). At the end the
script prints every room's final ranking and checks that:

  * every room reached QUIZ_END with all of its players listed,
  * every player received one QUESTION_RESULT per question,
  * each final score equals the sum of the points of its QUESTION_RESULTs,
  * rankings are sorted by score,
  * rooms did not leak into each other (all PINs distinct, no foreign names),
  * no client's countdown ever went backwards (TickFilter at work).

Usage (server already running, e.g. "python server.py --time-limit 5"):
    python tests/simulate.py                      # 3 rooms x 5 players on 127.0.0.1
    python tests/simulate.py --server 192.168.1.10 --rooms 4 --players 6
    python tests/simulate.py --resume-test        # one player per room drops its
                                                  # TCP connection and RESUMEs
    python tests/simulate.py --udp-port 6001      # send UDP through udp_chaos_proxy.py
"""

import argparse
import os
import random
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from bot import Bot  # noqa: E402

NAMES = ["maya", "omar", "lea", "karim", "nour", "ziad", "rita", "hadi", "sara", "fadi",
         "yara", "joe", "tala", "rami", "dana", "elie", "mira", "sami", "jad", "lina"]


def run_player(bot, stop, skip_rate, resume_at, log):
    """Answer every QUESTION until QUIZ_END. Runs in its own thread."""
    while not stop.is_set():
        try:
            m = bot.wait_for("QUESTION", "QUIZ_END", "ROOM_CLOSED", "STATE_SYNC", timeout=1)
        except TimeoutError:
            if bot.eof.is_set() and bot.token:
                pin, token = bot.pin, bot.token
                bot.connect()
                bot.send({"type": "RESUME", "pin": pin, "token": token})
            continue
        if m["type"] in ("QUIZ_END", "ROOM_CLOSED"):
            return
        if m["type"] == "STATE_SYNC":
            log("%s resumed in phase %s" % (bot.name, m["phase"]))
            if m["phase"] != "OPEN" or m.get("your_answer") is not None:
                continue
            q = dict(m["question"], time_limit=max(1, m["remaining"]))
        else:
            q = m
        if resume_at == q["question_no"] and m["type"] == "QUESTION":
            time.sleep(random.uniform(0.3, 1.0))
            log("%s drops its TCP connection during question %d" % (bot.name, q["question_no"]))
            bot.drop_tcp()
            resume_at = None
            continue
        if random.random() < skip_rate:
            continue
        time.sleep(random.uniform(0.2, max(0.3, q["time_limit"] - 0.8)))
        bot.send({"type": "SUBMIT_ANSWER", "question_no": q["question_no"],
                  "choice": random.randrange(len(q["choices"]))})


def main():
    ap = argparse.ArgumentParser(description="Simulate concurrent attACK rooms")
    ap.add_argument("--server", default="127.0.0.1")
    ap.add_argument("--tcp-port", type=int, default=5000)
    ap.add_argument("--udp-port", type=int, default=5001)
    ap.add_argument("--rooms", type=int, default=3)
    ap.add_argument("--players", type=int, default=5)
    ap.add_argument("--skip-rate", type=float, default=0.1, help="chance a player skips a question")
    ap.add_argument("--resume-test", action="store_true",
                    help="in every room, one player drops its connection in question 2 and resumes")
    ap.add_argument("--seed", type=int, default=None)
    args = ap.parse_args()
    random.seed(args.seed)
    t_start = time.monotonic()
    print_lock = threading.Lock()

    def log(text):
        with print_lock:
            print("[%6.2f s] %s" % (time.monotonic() - t_start, text), flush=True)

    rooms = []
    for r in range(args.rooms):
        host = Bot(args.server, args.tcp_port, args.udp_port, name="host%d" % (r + 1))
        pin = host.create_room()
        log("room %d created by %s: PIN %s" % (r + 1, host.name, pin))
        players = []
        for i in range(args.players):
            name = NAMES[i % len(NAMES)] + ("" if i < len(NAMES) else str(i))
            b = Bot(args.server, args.tcp_port, args.udp_port, name="%s@room%d" % (name, r + 1))
            reply = b.join(pin, name)
            if reply["type"] != "JOIN_OK":
                log("join failed: %s" % reply)
                return 1
            players.append(b)
        log("room %d: %d players joined (%s)" % (r + 1, len(players),
                                                 ", ".join(p.name.split("@")[0] for p in players)))
        rooms.append((pin, host, players))

    time.sleep(0.5)
    stop = threading.Event()
    threads = []
    for pin, host, players in rooms:
        for i, p in enumerate(players):
            t = threading.Thread(target=run_player, daemon=True,
                                 args=(p, stop, args.skip_rate, 2 if (args.resume_test and i == 1) else None, log))
            t.start()
            threads.append(t)
    for n, (pin, host, players) in enumerate(rooms, 1):
        host.send({"type": "START_QUIZ"})
        q = host.wait_for("QUESTION")
        log("room %d (PIN %s): quiz started, %d questions" % (n, pin, q["total"]))

    finals = {}
    pending = {pin: host for pin, host, _ in rooms}
    while pending:
        for pin, host in list(pending.items()):
            try:
                m = host.wait_for("LEADERBOARD", "QUIZ_END", "ROOM_CLOSED", timeout=0.2)
            except TimeoutError:
                continue
            if m["type"] == "LEADERBOARD":
                top = m["rankings"][0]
                log("room %s: after Q%d leader is %s with %d"
                    % (pin, m["question_no"], top["username"], top["score"]))
            else:
                finals[pin] = m
                del pending[pin]
                log("room %s: %s" % (pin, m["type"]))
    for t in threads:
        t.join(10)
    stop.set()

    ok = True
    total_q = None
    print()
    for n, (pin, host, players) in enumerate(rooms, 1):
        end = finals[pin]
        print("Room %d  PIN %s  final ranking" % (n, pin))
        if end["type"] != "QUIZ_END":
            print("  room closed early: %s" % end)
            ok = False
            continue
        for row in end["rankings"]:
            print("   %2d. %-8s %6d  %s" % (row["rank"], row["username"], row["score"], row["status"]))
        names = {p.name.split("@")[0] for p in players}
        if {r["username"] for r in end["rankings"]} != names:
            print("  FAIL: ranking names differ from the room's players")
            ok = False
        scores = [r["score"] for r in end["rankings"]]
        if scores != sorted(scores, reverse=True):
            print("  FAIL: ranking not sorted")
            ok = False
        qs = [m for m in host.history if m["type"] == "QUESTION"]
        total_q = qs[0]["total"] if qs else 0
        for p in players:
            res = {m["question_no"]: m for m in p.history if m["type"] == "QUESTION_RESULT"}
            name = p.name.split("@")[0]
            final = next(r["score"] for r in end["rankings"] if r["username"] == name)
            if sorted(res) != list(range(1, total_q + 1)):
                print("  FAIL: %s got results for %s" % (name, sorted(res)))
                ok = False
            elif sum(r["points"] for r in res.values()) != final:
                print("  FAIL: %s score does not add up" % name)
                ok = False
            if not p.countdown_ok():
                print("  FAIL: %s countdown went backwards" % name)
                ok = False
        print()
    if len({pin for pin, _, _ in rooms}) != len(rooms):
        print("FAIL: duplicate PINs")
        ok = False
    stats = {}
    for _, host, players in rooms:
        for b in [host] + players:
            for k, v in b.ticks.stats.items():
                stats[k] = stats.get(k, 0) + v
    print("TIMER_TICK datagrams at the clients: %s" % stats)
    print("%d rooms x %d players, %d questions each, finished in %.1f s"
          % (args.rooms, args.players, total_q or 0, time.monotonic() - t_start))
    print("ALL CHECKS PASSED" if ok else "SOME CHECKS FAILED")
    for _, host, players in rooms:
        for b in [host] + players:
            b.close()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
