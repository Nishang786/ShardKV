#!/usr/bin/env python3
"""Real-process crash/partition tests; also the executable portfolio demo."""
import argparse
import concurrent.futures
import json
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request


def http(port, path, body=None, timeout=4):
    payload = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}", data=payload,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error)


def eventually(check, timeout=8):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (OSError, ValueError, AssertionError) as error:
            last_error = error
        time.sleep(0.06)
    raise AssertionError(f"Condition did not become true in {timeout}s: {last_error}")


class Cluster:
    def __init__(self, binary_dir):
        self.binary_dir = Path(binary_dir).resolve()
        self.temp = tempfile.TemporaryDirectory(prefix="shardkv-integration-")
        self.root = Path(self.temp.name)
        reservations = []
        self.ports = []
        for _ in range(3):
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            reservations.append(sock)
            self.ports.append(sock.getsockname()[1])
        for sock in reservations:
            sock.close()
        self.peers = ",".join(f"{i}=127.0.0.1:{port}" for i, port in enumerate(self.ports))
        self.processes = {}
        self.logs = {}

    def start(self, node):
        log = open(self.root / f"node{node}.log", "ab", buffering=0)
        self.logs[node] = log
        self.processes[node] = subprocess.Popen([
            str(self.binary_dir / "shardkv"), "--id", str(node),
            "--listen", f"127.0.0.1:{self.ports[node]}", "--peers", self.peers,
            "--data", str(self.root / f"node{node}"), "--snapshot-threshold", "16",
            "--enable-faults"], stdout=log, stderr=subprocess.STDOUT)
        eventually(lambda: self.status(node))

    def stop(self, node, crash=False):
        process = self.processes.pop(node)
        if process.poll() is None:
            process.send_signal(signal.SIGKILL if crash else signal.SIGTERM)
        exit_code = process.wait(timeout=8)
        self.logs.pop(node).close()
        assert exit_code == (-signal.SIGKILL if crash else 0), (node, exit_code)
        log_text = (self.root / f"node{node}.log").read_text()
        assert not any(marker in log_text for marker in (
            "WARNING: ThreadSanitizer", "ERROR: AddressSanitizer", "runtime error:")), log_text

    def status(self, node):
        code, result = http(self.ports[node], "/status", timeout=0.5)
        assert code == 200, result
        return result

    def leader(self, candidates=None):
        candidates = list(self.processes) if candidates is None else candidates

        def find():
            leaders = [node for node in candidates if self.status(node)["role"] == "leader"]
            return (leaders[0] + 1) if len(leaders) == 1 else False

        return eventually(find) - 1

    def kv(self, op, key="", value=None, node=None, **extra):
        node = self.leader() if node is None else node
        body = {"op": op, "key": key, **extra}
        if value is not None:
            body["value"] = value
        code, result = http(self.ports[node], "/kv", body)
        assert code == 200, (code, result)
        return result

    def cli(self, *args):
        result = subprocess.run([
            str(self.binary_dir / "shardkv-cli"), "--nodes",
            ",".join(f"127.0.0.1:{port}" for port in self.ports), *args],
            capture_output=True, text=True, timeout=10)
        assert result.returncode == 0, (result.stdout, result.stderr)
        return json.loads(result.stdout)

    def close(self):
        for node in list(self.processes):
            self.stop(node)
        self.temp.cleanup()


def run(binary_dir, demo=False):
    cluster = Cluster(binary_dir)

    def report(message):
        print(("DEMO " if demo else "PASS ") + message, flush=True)

    try:
        for node in range(3):
            cluster.start(node)
        leader = cluster.leader()
        report(f"three-node cluster elected node {leader}")
        cluster.kv("put", "hello", "world")
        assert cluster.kv("get", "hello")["value"] == "world"
        cluster.kv("put", "json", 'Unicode: Dublin ☘ / newline\n / quote " / NUL \0')
        assert "☘" in cluster.kv("get", "json")["value"]
        cluster.kv("put", "", "")
        assert cluster.kv("get", "")["value"] == ""
        cluster.kv("delete", "hello")
        assert not cluster.kv("get", "hello")["found"]
        cluster.kv("put", "hello", "world")
        assert cluster.cli("get", "hello")["value"] == "world"
        assert any(row == ["hello", "world"] for row in cluster.kv("scan", "", end="z")["rows"])
        assert cluster.kv("scan", "", end="z", limit=1)["rows"] == [["", ""]]
        code, _ = http(cluster.ports[leader], "/kv", {"op": "put", "key": "bad", "value": "x" * 65537})
        assert code == 400
        code, _ = http(cluster.ports[leader], "/raft", {"type": "append", "term": -1})
        assert code == 400
        report("CRUD, bounded ordered scans, CLI, input validation")

        def write(i):
            return cluster.kv("put", f"concurrent/{i:03}", str(i), node=leader)

        with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
            results = list(pool.map(write, range(36)))
        assert len({result["index"] for result in results}) == 36
        report("36 concurrent writes committed with distinct log indices")

        cluster.stop(leader, crash=True)
        new_leader = cluster.leader()
        assert new_leader != leader
        assert cluster.kv("get", "hello")["value"] == "world"
        cluster.kv("put", "after-crash", "durable")
        # Discovery skips the killed seed before attempting any mutation.
        assert cluster.cli("put", "cli-after-failover", "ok")["ok"]
        cluster.start(leader)
        eventually(lambda: cluster.status(leader)["applied_index"] >= cluster.status(new_leader)["commit_index"])
        report(f"SIGKILL leader {leader}; node {new_leader} elected; acknowledged data recovered")

        isolated = cluster.leader()
        majority = [node for node in range(3) if node != isolated]
        code, _ = http(cluster.ports[isolated], "/admin/partition", {"blocked": majority})
        assert code == 200
        code, result = http(cluster.ports[isolated], "/kv", {"op": "put", "key": "conflict", "value": "minority"})
        assert code == 503 and result["error"] == "quorum_timeout", (code, result)
        code, result = http(cluster.ports[isolated], "/kv", {"op": "get", "key": "hello"})
        assert code == 503 and result["error"] == "quorum_timeout", (code, result)
        majority_leader = cluster.leader(majority)
        cluster.kv("put", "conflict", "majority", node=majority_leader)
        report("isolated leader rejected writes and reads; majority remained available")
        http(cluster.ports[isolated], "/admin/partition", {"blocked": []})
        eventually(lambda: cluster.status(isolated)["role"] == "follower")
        eventually(lambda: cluster.status(isolated)["applied_index"] >= cluster.status(majority_leader)["commit_index"])
        assert cluster.kv("get", "conflict")["value"] == "majority"
        report("healed partition and repaired the uncommitted conflicting suffix")

        current = cluster.leader()
        lagging = next(node for node in range(3) if node != current)
        cluster.stop(lagging, crash=True)
        for i in range(40):
            cluster.kv("put", f"snapshot/{i:03}", str(i), node=current)
        snap_index = cluster.status(current)["snapshot_index"]
        assert snap_index >= 64
        cluster.start(lagging)
        eventually(lambda: cluster.status(lagging)["snapshot_index"] >= snap_index)
        report(f"offline follower caught up via snapshot at index {snap_index}")

        for node in list(cluster.processes):
            cluster.stop(node, crash=True)
        for node in range(3):
            cluster.start(node)
        cluster.leader()
        assert cluster.kv("get", "after-crash")["value"] == "durable"
        assert cluster.kv("get", "conflict")["value"] == "majority"
        assert cluster.kv("get", "snapshot/039")["value"] == "39"
        for i in range(36):
            assert cluster.kv("get", f"concurrent/{i:03}")["value"] == str(i)
        cluster.kv("put", "after-full-restart", "ok")
        report("full-cluster SIGKILL/restart preserved acknowledged writes")
        if demo:
            print(json.dumps([cluster.status(node) for node in range(3)], indent=2))
    except BaseException:
        for node in range(3):
            path = cluster.root / f"node{node}.log"
            if path.exists():
                print(f"--- node {node} log ---\n{path.read_text()[-5000:]}", flush=True)
        raise
    finally:
        cluster.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", default=str(Path(__file__).resolve().parents[1] / "build"))
    parser.add_argument("--demo", action="store_true")
    args = parser.parse_args()
    run(args.bin_dir, args.demo)
