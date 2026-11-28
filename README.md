# attACK – Live Quiz Arena

A multiplayer, real-time quiz game in the style of Kahoot, written in Python with
plain TCP and UDP sockets (CSC430 course project). One server hosts any number of
quiz rooms; hosts and players use a terminal client.

The full design, protocol and test results are in `attACK Technical Report.pdf`.
This file only explains how to run and use the project.

---

## 1. Requirements

* Python 3.8 or newer. Nothing to install: only the standard library is used.
* Windows, macOS or Linux.
* For play across several devices: all devices on the same network (same Wi-Fi/LAN).
* Optional: Wireshark, to inspect the traffic (see section 7).

## 2. Files

```
server.py          the quiz server
client.py          the terminal client (host or player)
protocol.py        shared protocol code (framing, message types, constants)
room.py            quiz rooms: rules, timing, scoring (used by server.py)
questions.json     the default quiz (10 questions, 20 s each)
tests/             automated tests, simulator, lossy UDP proxy, test quizzes
wireshark/attack.lua   Wireshark dissector for the attACK protocol
captures/          packet captures (.pcapng) used in the report
test_results/      output of the latest test runs (arithmetic quiz)
```

Run every command below from the project folder (the folder that contains `server.py`).
On some systems the command is `python3` instead of `python`.

## 3. Quick start on one computer

Open three terminals.

```
Terminal 1:   python server.py
Terminal 2:   python client.py --server 127.0.0.1      (the host)
Terminal 3:   python client.py --server 127.0.0.1      (a player)
```

1. In the host terminal type `1` → a room is created and its 6-digit **PIN** is shown.
2. In the player terminal type `2`, enter the PIN and a username.
3. When everybody has joined, the host types `s` to start the quiz.
4. Players type the number of their answer (`0`, `1`, `2`, …) and press Enter.
5. After the last question the final ranking is shown and both clients return to the
   start menu, ready for another quiz.

Open more player terminals for more players. Stop the server with **Ctrl+C**.

## 4. Playing on several devices

1. On the server computer run `python server.py`. The banner prints the address to use:

   ```
   Clients on other devices connect to: 192.168.1.23
   ```

   You can check it with `ipconfig` (Windows) or `ip addr` / `ifconfig` (Linux, macOS):
   it is the IPv4 address of the Wi-Fi or Ethernet adapter.
2. Allow Python through the server's firewall for **TCP port 5000** and **UDP port 5001**
   (on Windows, click "Allow access" for private networks when asked).
3. On every other device: `python client.py --server 192.168.1.23`

If a client's firewall blocks incoming UDP, that client still works (its countdown runs
locally) but does not show how many players have answered.

## 5. Using the client

Start menu:

| Key | Action |
|-----|--------|
| `1` | create a room and become its host |
| `2` | join a room as a player (asks for the PIN and a username) |
| `q` | quit |

In a room:

| Key | Who | Action |
|-----|-----|--------|
| `s` | host | start the quiz (at least one player must be connected) |
| `0`, `1`, … | player | answer the open question (one answer per question) |
| `p` | both | show the player list |
| `l` | both | leave the room (asks for confirmation during a quiz) |

Rules: usernames have 1–16 letters, digits or `_` and are unique per room
(case-insensitive); a room holds up to 20 players; nobody can join once the quiz has
started. Each question lasts 20 s; a correct answer is worth 1000 points plus a speed
bonus of up to 500 points; there are 5 s between questions.

If the connection to the server is lost during a quiz, the client reconnects by itself
(up to 3 attempts) and continues where it was.

Extra commands for demonstrations and testing (type them at any prompt):

| Command | Effect |
|---------|--------|
| `/raw <text>` | send `<text>` as one message, e.g. `/raw {"type":"START_QUIZ"}` or `/raw hello` (invalid JSON) – shows the server's error replies |
| `/drop` | cut the TCP connection on purpose – shows the automatic reconnection |
| `/debug` | toggle printing of every message received and of every dropped timer tick |
| `/stats` | show how many timer ticks were accepted or dropped |

Client options: `--server IP`, `--tcp-port 5000`, `--udp-port 5001`, `--debug`.

## 6. Server options and quiz files

```
python server.py [--quiz FILE] [--host 0.0.0.0] [--tcp-port 5000] [--udp-port 5001]
                 [--time-limit SECONDS] [-v]
```

* `--quiz FILE` – use another quiz file (default `questions.json`).
* `--time-limit S` – override every question's time limit, e.g. `--time-limit 5` for quick tests.
* `-v` – log every message sent and received.

A quiz file is JSON:

```json
{
  "title": "My quiz",
  "questions": [
    {"text": "7 + 5 = ?",
     "choices": ["10", "12", "13", "14"], "answer": 1, "time_limit": 20}
  ]
}
```

`answer` is the 0-based index of the correct choice; `time_limit` is optional (default 20).
The server checks the file at start-up and refuses to start if it is invalid.
`tests/demo_quiz.json` (3 questions) is handy for a short demonstration.

## 7. Tests and tools

```
python -m unittest tests/test_protocol.py -v        # 21 unit tests, < 1 s
python -m unittest tests/test_server.py -v          # 31 integration tests, about 2 min (Linux/macOS: the Ctrl+C test needs SIGINT)
```

On Linux/macOS, prefix the second command with `QUICK=1` to skip the two slow time-out
tests (on Windows: `set QUICK=1` first). The integration tests start their own server on
free ports, so no server needs to be running.

**Many rooms at once** (server must be running, e.g. `python server.py --time-limit 5`):

```
python tests/simulate.py                                  # 3 rooms x 5 players on this computer
python tests/simulate.py --rooms 4 --players 6 --server 192.168.1.23
python tests/simulate.py --resume-test                    # one player per room drops and reconnects
```

The script prints every room's ranking and `ALL CHECKS PASSED` at the end.

**Lossy network** – a relay that loses, duplicates and reorders UDP datagrams:

```
python server.py --time-limit 5
python tests/udp_chaos_proxy.py --listen 6001 --server 127.0.0.1:5001 --loss 0.3 --dup 0.2 --reorder 0.2
python tests/simulate.py --udp-port 6001            (or: python client.py --server 127.0.0.1 --udp-port 6001 --debug)
```

**Wireshark**: copy `wireshark/attack.lua` into Wireshark's *Personal Lua Plugins* folder
(Help → About Wireshark → Folders), restart Wireshark, and capture with the filter
`tcp port 5000 or udp port 5001`. Each message then appears by name; useful display
filters: `attack`, `attack.type == "SUBMIT_ANSWER"`, `attack_udp.type == "TIMER_TICK"`.
Without the plugin, Wireshark mislabels port-5000 traffic as "RSL"; use
*Decode As → Data* instead. Lua plugins are disabled when Wireshark runs as root/administrator.
The captures in `captures/` open directly in Wireshark.

## 8. Troubleshooting

| Problem | Fix |
|---------|-----|
| `Cannot connect to …` | Server not running, wrong IP, or the server's firewall blocks TCP 5000. |
| `Cannot open the server sockets: Address already in use` | Another server is already running on ports 5000/5001; stop it or use `--tcp-port`/`--udp-port` (clients must use the same ports). |
| No countdown updates on another device, but the quiz works | Incoming UDP is blocked on that device or on the server (UDP 5001). |
| `Join refused [INVALID_PIN]` | Typo in the PIN, or the room has already ended. |
