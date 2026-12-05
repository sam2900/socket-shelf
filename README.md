# Socket Shelf

A small in-memory key–value store you can talk to from your terminal. I built it to explore Java sockets, from handling a command that arrives in pieces to keeping a connection useful when a backend drops out.

## Quick start

From the project directory, compile and start the server with JDK 17 or newer.

```sh
mkdir -p out
javac --release 17 -d out src/*.java
java -cp out KvServer
```

Connect from a second terminal using Netcat (`nc`).

```sh
nc 127.0.0.1 7101
```

```text
PING
PONG
SET notebook coffee ideas
OK
GET notebook
VALUE coffee ideas
DEL notebook
OK
GET notebook
NOT_FOUND
```

## Commands

| Send | Reply |
| --- | --- |
| `SET <key> <value>` | `OK` |
| `GET <key>` | `VALUE <value>` or `NOT_FOUND` |
| `DEL <key>` | `OK` or `NOT_FOUND` |
| `PING` | `PONG` |
| Malformed or unknown command | `ERR bad_command` |

Send one UTF-8 command per line. Both LF and CRLF line endings work. Keys are nonempty and contain no spaces. Values can include spaces. Each client has its own input buffer, so the server can read a command across multiple TCP reads and handle several commands from one read. All clients on the same port share the store.

## Try the TCP proxy

With the store still running on port `7101`, start the proxy in a new terminal.

```sh
java -cp out ProxyServer 7000 7101
```

Connect on port `7000` and send the same commands.

```sh
nc 127.0.0.1 7000
```

The proxy passes bytes in both directions and lets replies drain when the client finishes sending. If the store goes away or stops answering a command, the proxy sends `ERR backend_unavailable` and closes the session. An idle session can stay open while you type.

### Try a backend failure

Stop the earlier server and proxy. Run these four commands in separate terminals.

```sh
java -cp out KvServer 7101
java -cp out KvServer 7102
java -cp out KvServer 7103
java -cp out ProxyServer 7000 7101 7102 7103
```

The proxy checks stores with `PING` on a timer and before each write. With at least two reachable stores, it sends the write to all of them concurrently and waits for every attempt. The write needs at least two confirmations. A store that drops out during a write may already have applied it. Reads rotate across the available stores and work with one reachable store.

All processes listen on `127.0.0.1`. Data lives in memory. With this command, a stopped backend stays out of the proxy's rotation until a new run.

## Test with Telnet

1. Start the server from the quick start. In another terminal, run `telnet 127.0.0.1 7101`. Type `PING` and press Enter. Expect `PONG`. Try `SET notebook coffee ideas` followed by `GET notebook` to see `OK` and `VALUE coffee ideas`. To leave an open session, press Ctrl+] and type `quit` at the `telnet>` prompt.
2. For the single-store proxy, start `java -cp out ProxyServer 7000 7101` and connect with `telnet 127.0.0.1 7000`. Try `PING`, then press Ctrl+C in the **store's** terminal. The Telnet session displays `ERR backend_unavailable` and closes.
3. For the three-store proxy, start the four processes from the backend failure section and connect with `telnet 127.0.0.1 7000`. Leave the proxy and Telnet running as you stop each store in its own terminal.

| Stores left | Action in Telnet | Expected reply |
| --- | --- | --- |
| All three | `SET cart:9 2xbook` | `OK` |
| Stop port 7102 | `SET cart:9 3xbook` | `OK` |
| Also stop port 7103 | `SET cart:9 4xbook` | `ERR write_unavailable` |
| Only port 7101 | `GET cart:9` | `VALUE 3xbook` |
| Stop port 7101 | `GET cart:9` | `ERR read_unavailable` |

## Recover a restarted store

Start the same three stores, then use the recovery mode for the proxy.

```sh
java -cp out ProxyServer --recover 7000 7101 7102 7103
```

1. Open `telnet 127.0.0.1 7000` and send `SET notebook first draft`.
2. Stop the store on `7103`. Send `SET notebook second draft` through the proxy. Expect `OK`.
3. Restart the store with `java -cp out KvServer 7103`. Wait for the proxy to log which store supplied the snapshot and its checksum.
4. Open `telnet 127.0.0.1 7103` and send `GET notebook`. Expect `VALUE second draft`. Run `INFO` on both the recovered store and the donor to compare the last field, the checksum.

The proxy keeps the returning store out of rotation until the copy passes verification. Proxy commands wait during the copy, so writes cannot race with snapshot installation. The recovery mode needs a surviving store that the running proxy already knows about. A full cluster restart clears the data.

Direct store commands include `INFO` (start time in epoch milliseconds, uptime in milliseconds, key count, and checksum), `DUMP` (checksum and a Base64 snapshot), and `SYNC <donor-port>` (used by the proxy). The proxy chooses the earliest start time, breaking ties by port. Age is a simple heuristic for these local demos. Key count might help identify a full store after an incomplete load, though legitimate deletions can make a current store smaller.

## Compare and repair reads

Use `--majority` to enable majority reads and recovery together.

```sh
java -cp out ProxyServer --majority 7000 7101 7102 7103
```

1. Through `telnet 127.0.0.1 7000`, send `SET user:42 alice`.
2. Open `telnet 127.0.0.1 7103` and send `CORRUPT user:42 al?ce`. This deliberate fault affects only the store you connected to.
3. Send `GET user:42` to the proxy. Expect `VALUE alice` and a read-repair message in the proxy terminal.
4. Send `GET user:42` directly to `7103`. Expect `VALUE alice`.

Majority mode requires two matching replies, including two `NOT_FOUND` replies for a missing key. Fewer than two matching replies produce `ERR no_majority`, and zero replies produce `ERR read_unavailable`. A majority read can send three backend requests, plus a repair if a store disagrees. Voting uses the returned values alone, so a newer unconfirmed write can be outvoted.

## Run the chaos demo

On macOS or Linux with Python 3.9+ and JDK 17+, run `python3 scripts/chaos.py` from the project directory. It starts its own cluster on temporary localhost ports and spends about a minute restarting, pausing, and corrupting one store at a time. Each round checks that the expected value survives and that the stores agree afterward. Use `--seconds 5 --seed 42` for a shorter, reproducible run.

Excerpt from a local run.

```text
PASS delay on port 52481
PASS restart on port 52483
PASS corrupt on port 52482
```

## What I’d try next

I’d give each key a version and record which writes reached a majority. That would help a read distinguish an older copy from a newer write that only one store saw. I’d also stream larger snapshots and replay writes queued during the transfer so clients can keep writing while a store catches up.
