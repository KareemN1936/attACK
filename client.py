"""
client.py - attACK terminal client (host or player).

Run:   python client.py --server <server IP> [--tcp-port 5000] [--udp-port 5001] [--debug]

One client program can host or play any number of quizzes in a row without
restarting: after QUIZ_END, ROOM_CLOSED or LEAVE it returns to the start menu.

Threads (report Section 3.2):
  main thread       reads the keyboard (input()) and sends requests over TCP
  tcp thread        receives TCP frames, updates the local view, and runs the
                    automatic RESUME when the connection is lost
  udp thread        receives TIMER_TICK datagrams and filters them (TickFilter)
  heartbeat thread  sends a HEARTBEAT datagram every 2 s while in a room
  countdown thread  local countdown between ticks, so a lost tick is invisible

The local view (self.* fields) is shared by these threads and protected by
self.lock. Writes to the TCP socket are serialised by self.send_lock, so the
main thread and the RESUME code can never interleave two frames.

Hidden commands for demonstrations and testing (type them at any prompt):
  /raw <text>   send <text> as one TCP frame body, unchanged (e.g. bad JSON)
  /drop         cut the TCP connection to test the automatic RESUME
  /debug        toggle printing of every message and of dropped ticks
  /help         show the commands
"""

import argparse
import math
import os
import queue
import socket
import struct
import sys
import textwrap
import threading
import time

from protocol import (
    HEARTBEAT_INTERVAL, RESUME_ATTEMPTS, RESUME_INTERVAL, TCP_PORT, UDP_PORT,
    FrameReader, TickFilter, decode_datagram, encode_datagram, encode_frame,
)

COUNTDOWN_MARKS = (15, 10, 5, 3, 2, 1)
LINE = "-" * 60


class QuizClient:
    def __init__(self, server_ip, tcp_port=TCP_PORT, udp_port=UDP_PORT, debug=False):
        self.server_ip, self.tcp_port, self.udp_port = server_ip, tcp_port, udp_port
        self.debug = debug
        self.lock = threading.RLock()
        self.send_lock = threading.Lock()
        self.print_lock = threading.Lock()
        self.sock = None
        self.reader = None
        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp.bind(("", 0))
        self.udp.settimeout(1.0)
        self.hb_seq = 0                        # never reset (Section 2.5.2)
        self.hb_now = threading.Event()
        self.replies = queue.Queue()
        self.waiting = False
        self.running = True
        self.ticks = TickFilter()
        self._reset_room()

    def _reset_room(self):
        """Return the local view to 'not in a room' (start menu)."""
        self.in_room = False
        self.role = self.pin = self.token = self.username = None
        self.question = None
        self.question_open = False
        self.my_answer = None
        self.score = 0
        self.question_count = 0
        self.players = []
        self.count_base = None                 # (remaining seconds, monotonic time)
        self.answered = self.total_players = None
        self.marks_done = set()
        self.ticks.leave_room()

    def say(self, *lines, prompt=True):
        """Print lines from any thread without mixing them, then a prompt."""
        with self.print_lock:
            sys.stdout.write("\r")
            for line in lines:
                sys.stdout.write(line + "\n")
            if prompt:
                sys.stdout.write("> ")
            sys.stdout.flush()

    def dbg(self, text):
        if self.debug:
            self.say("  [debug] " + text, prompt=False)

    def menu_text(self):
        return [LINE, "START MENU", "  1  Create a room (host)", "  2  Join a room (player)",
                "  q  Quit", LINE]

    def connect(self):
        """Open the TCP connection. Output: a connected socket (or OSError)."""
        s = socket.create_connection((self.server_ip, self.tcp_port), timeout=5)
        s.settimeout(None)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return s

    def send(self, msg):
        """Send one message as one frame with one sendall() call."""
        self.dbg("-> %s" % msg)
        self.send_raw(encode_frame(msg))

    # Lock because the main thread and resume can both send.
    def send_raw(self, frame):
        with self.send_lock:
            try:
                self.sock.sendall(frame)
            except OSError as e:
                self.say("Could not send (%s); the connection is being restored..." % e)

    def send_heartbeat(self):
        with self.lock:
            if not (self.in_room and self.token):
                return
            self.hb_seq += 1
            msg = {"type": "HEARTBEAT", "seq": self.hb_seq, "token": self.token}
        try:
            self.udp.sendto(encode_datagram(msg), (self.server_ip, self.udp_port))
        except OSError:
            pass

    def heartbeat_loop(self):
        while self.running:
            self.send_heartbeat()
            self.hb_now.wait(HEARTBEAT_INTERVAL)
            self.hb_now.clear()

    # 1 s timeout so the loop can stop when the client quits.
    def udp_loop(self):
        while self.running:
            try:
                data, addr = self.udp.recvfrom(4096)
            except socket.timeout:
                continue
            except OSError:                    # e.g. Windows ICMP reset; keep going
                if not self.running:
                    return
                time.sleep(0.1)
                continue
            msg = decode_datagram(data)
            if msg is None or msg.get("type") != "TIMER_TICK":
                self.dbg("invalid datagram dropped")
                continue
            with self.lock:
                ok, reason = self.ticks.check(msg)
                if ok:
                    self.count_base = (msg["remaining"], time.monotonic())
                    self.answered, self.total_players = msg.get("answered"), msg.get("total_players")
            self.dbg("tick seq=%s q=%s remaining=%s -> %s" % (
                msg.get("seq"), msg.get("question_no"), msg.get("remaining"), reason))

    def countdown_loop(self):
        """Prints the remaining time at 15, 10, 5, 3, 2, 1 s and 'time is up'.
        The value is the last accepted tick minus the local time elapsed since,
        so lost ticks are covered and the next tick corrects any drift."""
        while self.running:
            time.sleep(0.2)
            with self.lock:
                if not (self.question_open and self.count_base):
                    continue
                rem, at = self.count_base
                shown = max(0, math.ceil(rem - (time.monotonic() - at) - 1e-6))
                due = [m for m in COUNTDOWN_MARKS + (0,) if m not in self.marks_done and shown <= m]
                if not due:
                    continue
                self.marks_done.update(due)
                status = ""
                if self.answered is not None:
                    status = "   (%s/%s answered)" % (self.answered, self.total_players)
                if shown == 0:
                    text = "  Time is up!" + status
                else:
                    text = "  %2d s left%s" % (shown, status)
            self.say(text)

    # Empty recv means the connection closed.
    def tcp_loop(self):
        """Receive frames; on connection loss try RESUME, else exit."""
        while self.running:
            try:
                data = self.sock.recv(4096)
            except OSError:
                data = b""
            if not data:
                if not self.running:
                    return
                if self.reader.pending():
                    self.dbg("incomplete frame, %d bytes discarded" % self.reader.pending())
                if self.in_room and self.token and self.try_resume():
                    continue
                if self.running:
                    self.say("The connection to the server was lost. Goodbye.", prompt=False)
                    self.quit(1)
                return
            for ev in self.reader.feed(data):
                if ev.kind == "message":
                    self.handle(ev.msg)
                elif ev.kind == "bad":
                    self.dbg("malformed frame from server ignored")
                else:
                    self.dbg("oversized frame from server, reconnecting")
                    self.sock.close()
                    break

    # If the room is gone, goes back to the menu instead of quitting.
    def try_resume(self):
        """Section 2.9.4: up to 3 RESUME attempts, 2 s apart, on new connections.
        Returns True when the session continues (or the user is back at the
        menu on a working connection), False when the server is unreachable."""
        pin, token = self.pin, self.token
        for attempt in range(1, RESUME_ATTEMPTS + 1):
            if attempt > 1:
                time.sleep(RESUME_INTERVAL)
            self.say("Connection lost - reconnecting (attempt %d/%d)..." % (attempt, RESUME_ATTEMPTS),
                     prompt=False)
            try:
                s = self.connect()
                reader = FrameReader()
                with self.send_lock:
                    s.sendall(encode_frame({"type": "RESUME", "pin": pin, "token": token}))
                s.settimeout(5)
                reply, rest = None, []
                while reply is None:
                    data = s.recv(4096)
                    if not data:
                        raise OSError("closed during RESUME")
                    for ev in reader.feed(data):
                        if ev.kind != "message":
                            continue
                        if reply is None and ev.msg["type"] in ("STATE_SYNC", "ERROR"):
                            reply = ev.msg
                        elif reply is not None:
                            rest.append(ev.msg)
                s.settimeout(None)
            except OSError as e:
                self.dbg("resume attempt failed: %s" % e)
                continue
            old = self.sock
            self.sock, self.reader = s, reader
            try:
                old.close()
            except OSError:
                pass
            if reply["type"] == "ERROR":
                with self.lock:
                    self._reset_room()
                self.say("Reconnected, but the room no longer exists (%s)." % reply["message"],
                         *self.menu_text())
                return True
            self.handle(reply)
            for m in rest:
                self.handle(m)
            return True
        return False

    def handle(self, msg):
        t = msg.get("type")
        if t != "PLAYER_LIST" or self.debug:
            self.dbg("<- %s" % msg)
        fn = getattr(self, "on_" + str(t).lower(), None)
        try:
            if fn is None:
                self.dbg("unknown message %s ignored" % t)
            else:
                fn(msg)
        except (KeyError, TypeError, ValueError, IndexError) as e:
            self.dbg("malformed %s ignored (%s)" % (t, e))
        if self.waiting and t in ("ROOM_CREATED", "JOIN_OK", "JOIN_REJECT", "ERROR"):
            self.replies.put(msg)

    def on_room_created(self, m):
        with self.lock:
            self._reset_room()
            self.in_room, self.role = True, "host"
            self.pin, self.token, self.question_count = m["pin"], m["token"], m["question_count"]
            self.ticks.enter_room(self.pin)
        self.hb_now.set()
        self.say(LINE, "ROOM CREATED   PIN: %s   (%d questions)" % (self.pin, self.question_count),
                 "Share the PIN with the players. Waiting for players to join...",
                 "Commands:  s = start the quiz   p = show players   l = leave", LINE)

    def on_join_ok(self, m):
        with self.lock:
            self._reset_room()
            self.in_room, self.role = True, "player"
            self.pin, self.token, self.username = m["pin"], m["token"], m["username"]
            self.question_count = m["question_count"]
            self.ticks.enter_room(self.pin)
        self.hb_now.set()
        self.say(LINE, "JOINED room %s as %s (%d questions)" % (self.pin, self.username, self.question_count),
                 "Waiting for the host to start the quiz...   (l = leave)", LINE)

    def on_join_reject(self, m):
        self.say("Join refused [%s]: %s" % (m["code"], m["message"]), prompt=False)

    def on_player_list(self, m):
        with self.lock:
            if m["pin"] != self.pin:
                return
            self.players = m["players"]
        self.say("Players (%d): %s" % (len(m["players"]), self.players_text()))

    def players_text(self):
        if not self.players:
            return "(none yet)"
        return ", ".join(p["username"] + ("" if p["status"] == "connected" else " [%s]" % p["status"])
                         for p in self.players)

    def show_question(self, q, remaining):
        lines = [LINE, "QUESTION %d/%d   (%d s)" % (q["question_no"], q["total"], remaining)]
        lines += textwrap.wrap(q["text"], 72, initial_indent="  ", subsequent_indent="  ")
        for i, c in enumerate(q["choices"]):
            lines.append("    [%d] %s" % (i, c))
        if self.role == "player":
            if self.my_answer is None:
                lines.append("Type the number of your answer and press Enter.")
            else:
                lines.append("Your answer: [%d] (waiting for the result)" % self.my_answer)
        else:
            lines.append("Players are answering...")
        self.say(*lines)

    def _open(self, q, remaining):
        """Make question q the open one, with `remaining` seconds left."""
        self.question = q
        self.question_open = True
        self.ticks.open_question = q["question_no"]
        self.count_base = (remaining, time.monotonic())
        self.answered = None
        self.marks_done = {mk for mk in COUNTDOWN_MARKS if mk >= remaining}

    def on_question(self, m):
        with self.lock:
            self.my_answer = None
            self._open(m, m["time_limit"])
        self.show_question(m, m["time_limit"])

    def on_answer_ack(self, m):
        with self.lock:
            self.my_answer = m["choice"]
            text = self.question["choices"][m["choice"]] if self.question else ""
        self.say("Answer [%d] %s recorded by the server. Wait for the result..." % (m["choice"], text))

    def on_answer_reject(self, m):
        extra = ""
        if m["code"] == "DUPLICATE":
            extra = " Your accepted answer stays [%d]." % m["choice"]
        self.say("Answer refused [%s]: %s.%s" % (m["code"], m["message"], extra))

    def _close_question(self):
        self.question_open = False
        self.ticks.open_question = None

    def on_question_result(self, m):
        with self.lock:
            self._close_question()
            self.score = m["score"]
            choices = self.question["choices"] if self.question else []
        right = "[%d] %s" % (m["correct"], choices[m["correct"]] if m["correct"] < len(choices) else "")
        if m["your_choice"] is None:
            head = "No answer. The correct answer was %s." % right
        elif m["your_choice"] == m["correct"]:
            head = "CORRECT!  +%d points" % m["points"]
        else:
            head = "Wrong. The correct answer was %s." % right
        self.say(LINE, "RESULT question %d: %s" % (m["question_no"], head),
                 "Your score: %d" % m["score"], prompt=False)

    def rankings_lines(self, rankings):
        lines = []
        for r in rankings:
            me = "  <- you" if r["username"] == self.username else ""
            st = "" if r["status"] == "connected" else "  [%s]" % r["status"]
            lines.append("  %2d. %-16s %6d%s%s" % (r["rank"], r["username"], r["score"], st, me))
        return lines or ["  (no players)"]

    def on_leaderboard(self, m):
        with self.lock:
            self._close_question()
            last = m["question_no"] >= self.question_count
        self.say(LINE, "LEADERBOARD after question %d" % m["question_no"],
                 *self.rankings_lines(m["rankings"]),
                 "" if last else "Next question in 5 seconds...")

    def on_quiz_end(self, m):
        lines = [LINE, "QUIZ OVER - FINAL RANKING"] + self.rankings_lines(m["rankings"])
        if m["rankings"]:
            lines.append("Winner: %s with %d points!" % (m["rankings"][0]["username"], m["rankings"][0]["score"]))
        with self.lock:
            self._reset_room()
        self.say(*(lines + self.menu_text()))

    def on_room_closed(self, m):
        reasons = {"HOST_LEFT": "the host left", "SERVER_SHUTDOWN": "the server is shutting down",
                   "SERVER_ERROR": "a server error occurred"}
        with self.lock:
            if m["pin"] != self.pin:
                return
            self._reset_room()
        self.say(LINE, "ROOM CLOSED: %s." % reasons.get(m["reason"], m["reason"]), *self.menu_text())

    def on_error(self, m):
        self.say("Server error [%s]: %s" % (m["code"], m["message"]),
                 prompt=m.get("ref_type") not in ("CREATE_ROOM", "JOIN_ROOM"))

    # Server has the real state, so we redraw from it.
    def on_state_sync(self, m):
        """Discard the local view of the room and redraw it from STATE_SYNC."""
        with self.lock:
            self.ticks.resume_room(self.pin)   # same room: keep the seq high-water mark
            self.hb_now.set()
            if "score" in m:
                self.score = m["score"]
            phase = m["phase"]
            if phase == "LOBBY":
                self._close_question()
                self.players = m["players"]
            elif phase == "OPEN":
                q = dict(m["question"])
                self.my_answer = m.get("your_answer")
                self._open(q, m["remaining"])
            else:
                self._close_question()
        self.say("Reconnected: session restored (phase %s)." % phase, prompt=False)
        if phase == "LOBBY":
            self.say("Players (%d): %s" % (len(self.players), self.players_text()))
        elif phase == "OPEN":
            self.show_question(q, m["remaining"])
        else:
            lines = []
            lr = m.get("last_result")
            if lr:
                lines.append("Last question %d: +%d points, score %d" % (lr["question_no"], lr["points"], lr["score"]))
            self.say(*(lines + ["LEADERBOARD"] + self.rankings_lines(m["rankings"])))

    def request(self, msg, timeout=5.0):
        """Send a request and wait for its reply (ROOM_CREATED, JOIN_OK,
        JOIN_REJECT or ERROR). Output: the reply message, or None on time-out."""
        while not self.replies.empty():
            self.replies.get_nowait()
        self.waiting = True
        self.send(msg)
        try:
            return self.replies.get(timeout=timeout)
        except queue.Empty:
            self.say("No reply from the server.", prompt=False)
            return None
        finally:
            self.waiting = False

    def handle_line(self, line):
        if line.startswith("/"):
            return self.command(line)
        with self.lock:
            in_room, role, q_open = self.in_room, self.role, self.question_open
            started = self.question is not None
        if not in_room:
            if line == "1":
                self.request({"type": "CREATE_ROOM"})
            elif line == "2":
                self.join_dialog()
            elif line.lower() in ("q", "quit"):
                self.quit(0)
            elif line:
                self.say("Choose 1, 2 or q.")
            else:
                self.say()
            return
        if line.lower() in ("l", "leave"):
            if started and input("Leave the running quiz? You cannot come back. (y/n) ").strip().lower() != "y":
                return self.say()
            self.send({"type": "LEAVE"})
            with self.lock:
                self._reset_room()
            self.say("You left the room.", *self.menu_text())
        elif role == "host" and line.lower() in ("s", "start"):
            self.send({"type": "START_QUIZ"})
            self.say("Starting the quiz...", prompt=False)
        elif line.lower() in ("p", "players"):
            self.say("Players (%d): %s" % (len(self.players), self.players_text()))
        elif role == "player" and line.isdigit():
            if not q_open:
                self.say("No question is open right now.")
            else:
                self.send({"type": "SUBMIT_ANSWER", "question_no": self.question["question_no"],
                           "choice": int(line)})
        elif line:
            self.say("Unknown command. Type /help for help.")
        else:
            self.say()

    def join_dialog(self):
        """Ask for PIN and username until the join succeeds or the user cancels."""
        while True:
            pin = input("Room PIN (empty to cancel): ").strip()
            if not pin:
                return self.say(*self.menu_text())
            name = input("Username: ").strip()
            reply = self.request({"type": "JOIN_ROOM", "pin": pin, "username": name})
            if reply is None or reply["type"] == "JOIN_OK":
                return

    def command(self, line):
        cmd, _, arg = line.partition(" ")
        if cmd == "/raw":
            body = arg.encode("utf-8")
            self.dbg("-> raw frame of %d bytes" % len(body))
            self.send_raw(struct.pack("!I", len(body)) + body)
        elif cmd == "/drop":
            self.say("Dropping the TCP connection on purpose...", prompt=False)
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        elif cmd == "/debug":
            self.debug = not self.debug
            self.say("Debug output %s." % ("on" if self.debug else "off"))
        elif cmd == "/stats":
            self.say("Ticks: %s   heartbeats sent: %d" % (self.ticks.stats, self.hb_seq))
        else:
            self.say("Commands: /raw <json>  /drop  /debug  /stats  /help")

    def quit(self, code):
        self.running = False
        for s in (self.sock, self.udp):
            try:
                s.close()
            except (OSError, AttributeError):
                pass
        sys.stdout.flush()
        os._exit(code)

    def run(self):
        try:
            self.sock = self.connect()
        except OSError as e:
            print("Cannot connect to %s:%d: %s" % (self.server_ip, self.tcp_port, e))
            return 1
        self.reader = FrameReader()
        print("Connected to the attACK server at %s (TCP %d, UDP %d)."
              % (self.server_ip, self.tcp_port, self.udp_port))
        for target, name in ((self.tcp_loop, "tcp"), (self.udp_loop, "udp"),
                             (self.heartbeat_loop, "heartbeat"), (self.countdown_loop, "countdown")):
            threading.Thread(target=target, name=name, daemon=True).start()
        self.say(*self.menu_text())
        try:
            while self.running:
                self.handle_line(input().strip())
        except (EOFError, KeyboardInterrupt):
            pass
        self.quit(0)


def main():
    ap = argparse.ArgumentParser(description="attACK Live Quiz Arena client")
    ap.add_argument("--server", help="server IP address (asked if omitted)")
    ap.add_argument("--tcp-port", type=int, default=TCP_PORT)
    ap.add_argument("--udp-port", type=int, default=UDP_PORT)
    ap.add_argument("--debug", action="store_true", help="print every message and every dropped tick")
    args = ap.parse_args()
    server = args.server or input("Server IP address [127.0.0.1]: ").strip() or "127.0.0.1"
    return QuizClient(server, args.tcp_port, args.udp_port, args.debug).run()


if __name__ == "__main__":
    sys.exit(main())
