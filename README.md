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

Send one UTF-8 command per line. Keys are nonempty and contain no spaces. Values can include spaces. Each client has its own input buffer, so the server can read a command across multiple TCP reads and handle several commands from one read. All clients on the same port share the store.

## Try the TCP proxy

With the store still running on port `7101`, start the proxy in a new terminal.

```sh
java -cp out ProxyServer 7000 7101
```

Connect on port `7000` and send the same commands.

```sh
nc 127.0.0.1 7000
```

The proxy passes bytes in both directions and lets replies drain when the client finishes sending. Stop the store while Netcat is connected to see the proxy close the client connection.

### Try a backend failure

Stop the earlier server and proxy. Run these four commands in separate terminals.

```sh
java -cp out KvServer 7101
java -cp out KvServer 7102
java -cp out KvServer 7103
java -cp out ProxyServer 7000 7101 7102 7103
```

Connect through port `7000`, save a value, then stop one store. You can still read and update the value. The proxy sends writes to all available stores and rotates reads between them. One backend acknowledgment is enough for a write to succeed. Stop the remaining stores to see `ERR unavailable`.

All processes listen on `127.0.0.1`. Data lives in memory, and a stopped backend stays out of the proxy's rotation for that run. Start all four processes fresh when you want to repeat the demo.
