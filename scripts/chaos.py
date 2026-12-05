"""Exercise a disposable Socket Shelf cluster on loopback."""

import argparse
from contextlib import ExitStack
from pathlib import Path
import random
import signal
import socket
import subprocess
import tempfile
import time


HOST = "127.0.0.1"
KEY = "chaos:checkpoint"


def free_ports(count):
    with ExitStack() as stack:
        listeners = [stack.enter_context(socket.socket()) for _ in range(count)]
        for listener in listeners:
            listener.bind((HOST, 0))
        return [listener.getsockname()[1] for listener in listeners]


def send(port, command):
    with socket.create_connection((HOST, port), timeout=12) as client:
        client.sendall((command + "\n").encode())
        with client.makefile("rb") as replies:
            reply = replies.readline()
    if not reply:
        raise ConnectionError(f"Store on port {port} closed before replying")
    return reply.decode().removesuffix("\n")


def expect(port, command, wanted):
    actual = send(port, command)
    if actual != wanted:
        raise RuntimeError(f"Port {port}, {command!r}: expected {wanted!r}, got {actual!r}")


def wait_for_reply(port, command, wanted):
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        try:
            if send(port, command) == wanted:
                return
        except OSError:
            pass
        time.sleep(0.1)
    raise RuntimeError(f"Port {port} did not return {wanted!r} for {command!r}")


class Cluster:
    def __init__(self, classes):
        self.classes = classes
        self.proxy, *self.stores = free_ports(4)
        self.processes = {}

    def start(self, port, *args):
        self.processes[port] = subprocess.Popen(
            ["java", "-cp", str(self.classes), *args],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.STDOUT,
        )
        wait_for_reply(port, "PING", "PONG")

    def stop(self, port):
        process = self.processes.pop(port)
        if process.poll() is None:
            process.kill()
        process.wait(timeout=5)

    def __enter__(self):
        return self

    def __exit__(self, *_error):
        for port in list(self.processes):
            self.stop(port)

    def run(self, duration, rng):
        for port in self.stores:
            self.start(port, "KvServer", str(port))
        self.start(self.proxy, "ProxyServer", "--majority", str(self.proxy), *map(str, self.stores))

        deadline = time.monotonic() + duration
        round_number = 0
        while round_number == 0 or time.monotonic() < deadline:
            faults = ["restart", "delay", "corrupt"]
            rng.shuffle(faults)
            for fault in faults:
                if round_number and time.monotonic() >= deadline:
                    break
                target = rng.choice(self.stores)
                value = f"value-{round_number}-{fault}"
                expect(self.proxy, f"SET {KEY} {value}", "OK")
                self.apply_fault(fault, target, value)
                for store in self.stores:
                    wait_for_reply(store, f"GET {KEY}", f"VALUE {value}")
                print(f"PASS {fault} on port {target}", flush=True)
            round_number += 1

    def apply_fault(self, fault, target, value):
        if fault == "restart":
            self.stop(target)
            expect(self.proxy, f"SET {KEY} {value} updated", "OK")
            self.start(target, "KvServer", str(target))
            # Recover the write made while the target process was down.
            wait_for_reply(target, f"GET {KEY}", f"VALUE {value} updated")
            # A direct read can see the restored state just before the proxy admits the store.
            wait_for_reply(self.proxy, f"SET {KEY} {value}", "OK")
        elif fault == "delay":
            process = self.processes[target]
            process.send_signal(signal.SIGSTOP)
            try:
                expect(self.proxy, f"GET {KEY}", f"VALUE {value}")
                expect(self.proxy, f"SET {KEY} {value} delayed", "OK")
            finally:
                process.send_signal(signal.SIGCONT)
            wait_for_reply(target, f"GET {KEY}", f"VALUE {value} delayed")
            wait_for_reply(self.proxy, f"SET {KEY} {value}", "OK")
        else:
            expect(target, f"CORRUPT {KEY} wrong-copy", "OK")
            expect(self.proxy, f"GET {KEY}", f"VALUE {value}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=float, default=60, help="fault run duration")
    parser.add_argument("--seed", type=int, default=42, help="random seed")
    options = parser.parse_args()
    if options.seconds <= 0:
        parser.error("--seconds must be positive")

    project = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix="socket-shelf-chaos-") as temporary:
        classes = Path(temporary)
        sources = sorted((project / "src").glob("*.java"))
        subprocess.run(["javac", "--release", "17", "-d", str(classes), *map(str, sources)], check=True)
        with Cluster(classes) as cluster:
            cluster.run(options.seconds, random.Random(options.seed))


if __name__ == "__main__":
    main()
