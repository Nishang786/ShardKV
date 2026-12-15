#!/usr/bin/env python3
"""Run three local nodes until Ctrl-C. Reuses data on subsequent launches."""
import argparse
import json
from pathlib import Path
import signal
import subprocess
import time
import urllib.request


def main():
    root = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=root / "build")
    parser.add_argument("--data-dir", type=Path, default=root / ".shardkv")
    parser.add_argument("--base-port", type=int, default=7101)
    parser.add_argument("--enable-faults", action="store_true")
    args = parser.parse_args()
    args.data_dir.mkdir(parents=True, exist_ok=True)
    peers = ",".join(f"{i + 1}=127.0.0.1:{args.base_port + i}" for i in range(3))
    processes = []
    logs = []

    def stop(_signal, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    try:
        for i in range(3):
            log = open(args.data_dir / f"node{i + 1}.log", "ab", buffering=0)
            logs.append(log)
            command = [str(args.bin_dir.resolve() / "shardkv"), "--id", str(i + 1),
                       "--listen", f"127.0.0.1:{args.base_port + i}", "--peers", peers,
                       "--data", str((args.data_dir / f"node{i + 1}").resolve())]
            if args.enable_faults:
                command.append("--enable-faults")
            processes.append(subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT))
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            for i, process in enumerate(processes):
                if process.poll() is not None:
                    raise RuntimeError(f"Node {i + 1} exited; inspect {args.data_dir / f'node{i + 1}.log'}")
                try:
                    with urllib.request.urlopen(f"http://127.0.0.1:{args.base_port + i}/status", timeout=0.3) as response:
                        if json.load(response)["role"] == "leader":
                            print(f"Cluster ready. Leader: node {i + 1}. Data/logs: {args.data_dir}", flush=True)
                            print("Use build/shardkv-cli put hello world. Press Ctrl-C to stop.", flush=True)
                            while all(p.poll() is None for p in processes):
                                time.sleep(0.2)
                            raise RuntimeError("A node exited; inspect its log")
                except OSError:
                    pass
            time.sleep(0.1)
        raise RuntimeError("No leader elected within 8 seconds")
    except KeyboardInterrupt:
        print("\nStopping cluster; data is retained.")
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        for process in processes:
            try:
                process.wait(timeout=6)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        for log in logs:
            log.close()


if __name__ == "__main__":
    main()
