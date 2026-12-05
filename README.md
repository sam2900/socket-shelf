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

All processes listen on `127.0.0.1`. Data lives in memory, and a stopped backend stays out of the proxy's rotation for that run. Start all four processes fresh when you want to repeat the demo.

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
