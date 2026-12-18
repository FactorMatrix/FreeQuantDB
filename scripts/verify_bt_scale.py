#!/usr/bin/env python3
"""20,000-package BT scale and 5-node discovery gate (loopback, multi-process, or Linux netns)."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

REPO = Path(__file__).resolve().parent.parent
BACKEND = REPO / "backend"
CP_FILE = BACKEND / "target" / "scale-gate.cp"


def _ensure_build() -> str:
    subprocess.run(
        ["mvn", "-B", "-q", "--no-transfer-progress", "-f", str(BACKEND / "pom.xml"), "test-compile"],
        check=True,
    )
    if not CP_FILE.is_file() or (BACKEND / "pom.xml").stat().st_mtime > CP_FILE.stat().st_mtime:
        subprocess.run(
            [
                "mvn",
                "-B",
                "-q",
                "--no-transfer-progress",
                "-f",
                str(BACKEND / "pom.xml"),
                "dependency:build-classpath",
                f"-Dmdep.outputFile={CP_FILE}",
            ],
            check=True,
        )
    deps = CP_FILE.read_text(encoding="utf-8").strip()
    return f"{BACKEND / 'target' / 'test-classes'}:{BACKEND / 'target' / 'classes'}:{deps}"


def _assert_thresholds(metrics: dict, *, min_queued: int) -> None:
    checks = [
        (metrics["cold_load_sec"] < 60.0, f"cold_load_sec={metrics['cold_load_sec']} >= 60s"),
        (metrics["rss_after_idle_mib"] < 1024.0, f"rss_after_idle_mib={metrics['rss_after_idle_mib']} >= 1024 MiB"),
        (metrics["idle_cpu_pct"] < 5.0, f"idle_cpu_pct={metrics['idle_cpu_pct']} >= 5%"),
        (metrics["idle_dht_out_pkt_s"] < 50.0, f"idle_dht_out_pkt_s={metrics['idle_dht_out_pkt_s']} >= 50 pkt/s"),
        (metrics["dht_dropped"] == 0, f"dht_dropped={metrics['dht_dropped']} != 0"),
        (metrics["hot_torrents"] <= 64, f"hot_torrents={metrics['hot_torrents']} > 64"),
        (metrics["queued_seeding"] >= min_queued, f"queued_seeding={metrics['queued_seeding']} < {min_queued}"),
        (metrics["fd_sockets"] < 100, f"fd_sockets={metrics['fd_sockets']} >= 100"),
        (metrics["tracker_sent_bytes"] == 0, f"tracker_sent_bytes={metrics['tracker_sent_bytes']} != 0"),
        (metrics["supply_oldest_ok"] is True, "oldest silent seed supply download failed"),
        (metrics["nat_demand_wakeup_ok"] is True, "NAT demand wakeup download failed"),
        (metrics["nat_reachability"] == "nat", f"nat_reachability={metrics['nat_reachability']} != nat"),
    ]
    failures = [msg for ok, msg in checks if not ok]
    if failures:
        raise AssertionError("Scale gate threshold failed:\n  - " + "\n  - ".join(failures))


def run_loopback_suite(cp: str, count: int) -> dict:
    proc = subprocess.run(
        ["java", "-cp", cp, "org.freequantdb.infrastructure.torrent.BtScaleGate", "--role", "suite", "--count", str(count)],
        capture_output=True,
        text=True,
        check=True,
    )
    for line in proc.stdout.splitlines():
        if line.startswith("SCALE_GATE_JSON:"):
            data = json.loads(line.split("SCALE_GATE_JSON:", 1)[1])
            _assert_thresholds(data, min_queued=max(0, count - 100))
            return data
    raise RuntimeError(f"Missing SCALE_GATE_JSON output:\n{proc.stdout}\n{proc.stderr}")


class _Worker:
    def __init__(self, name: str, ip: str, cmd: list[str]):
        self.name = name
        self.ip = ip
        self.proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        ready = self._read_event()
        if ready.get("event") != "ready":
            raise RuntimeError(f"Worker {name} failed to start: {ready}")
        self.port = int(ready["port"])

    def _read_event(self) -> dict:
        line = self.proc.stdout.readline()
        if not line:
            err = self.proc.stderr.read()
            raise RuntimeError(f"Worker {self.name} terminated unexpectedly: {err}")
        return json.loads(line)

    def call(self, command: str) -> dict:
        assert self.proc.stdin is not None
        self.proc.stdin.write(command + "\n")
        self.proc.stdin.flush()
        return self._read_event()

    def close(self) -> None:
        if self.proc.poll() is None:
            try:
                assert self.proc.stdin is not None
                self.proc.stdin.write("exit\n")
                self.proc.stdin.flush()
                self.proc.wait(timeout=20)
            except Exception:
                self.proc.kill()
                self.proc.wait(timeout=5)


def _setup_netns(prefix: str, specs: list[tuple[str, str]]) -> None:
    br = f"{prefix}_br0"
    subprocess.run(["sudo", "-n", "ip", "link", "add", br, "type", "bridge"], check=True)
    subprocess.run(["sudo", "-n", "ip", "link", "set", br, "up"], check=True)
    for idx, (ns, ip) in enumerate(specs):
        full_ns = f"{prefix}_{ns}"
        v_host = f"{prefix}vh{idx}"
        v_ns = f"{prefix}vn{idx}"
        subprocess.run(["sudo", "-n", "ip", "netns", "add", full_ns], check=True)
        subprocess.run(["sudo", "-n", "ip", "link", "add", v_host, "type", "veth", "peer", "name", v_ns], check=True)
        subprocess.run(["sudo", "-n", "ip", "link", "set", v_host, "master", br], check=True)
        subprocess.run(["sudo", "-n", "ip", "link", "set", v_host, "up"], check=True)
        subprocess.run(["sudo", "-n", "ip", "link", "set", v_ns, "netns", full_ns], check=True)
        subprocess.run(["sudo", "-n", "ip", "-n", full_ns, "link", "set", "lo", "up"], check=True)
        subprocess.run(["sudo", "-n", "ip", "-n", full_ns, "addr", "add", f"{ip}/24", "dev", v_ns], check=True)
        subprocess.run(["sudo", "-n", "ip", "-n", full_ns, "link", "set", v_ns, "up"], check=True)
        subprocess.run(["sudo", "-n", "tc", "-n", full_ns, "qdisc", "add", "dev", v_ns, "root", "netem", "delay", "10ms"], check=True)
        if ns == "natseed":
            nft_script = (
                "table inet natfw {\n"
                "  chain input {\n"
                "    type filter hook input priority 0; policy accept;\n"
                "    iif lo accept\n"
                "    ct state established,related accept\n"
                "    meta l4proto { tcp, udp } ct state new drop\n"
                "  }\n"
                "}\n"
            )
            subprocess.run(["sudo", "-n", "ip", "netns", "exec", full_ns, "nft", "-f", "-"], input=nft_script, text=True, check=True)


def _teardown_netns(prefix: str, specs: list[tuple[str, str]]) -> None:
    for idx, (ns, _) in enumerate(specs):
        subprocess.run(["sudo", "-n", "ip", "netns", "del", f"{prefix}_{ns}"], check=False, capture_output=True)
        subprocess.run(["sudo", "-n", "ip", "link", "del", f"{prefix}vh{idx}"], check=False, capture_output=True)
    subprocess.run(["sudo", "-n", "ip", "link", "del", f"{prefix}_br0"], check=False, capture_output=True)


def run_distributed(cp: str, count: int, *, use_netns: bool) -> dict:
    prefix = f"fq{os.getpid() % 10000}"
    specs = [
        ("seed20k", "10.200.0.10" if use_netns else "127.0.0.10"),
        ("natseed", "10.200.0.11" if use_netns else "127.0.0.11"),
        ("relay1", "10.200.0.12" if use_netns else "127.0.0.12"),
        ("relay2", "10.200.0.13" if use_netns else "127.0.0.13"),
        ("dl", "10.200.0.14" if use_netns else "127.0.0.14"),
    ]
    tmp = Path(tempfile.mkdtemp(prefix="fqdb_dist_gate_"))
    workers: list[_Worker] = []
    if use_netns:
        _setup_netns(prefix, specs)
    try:
        role_configs = {
            "seed20k": ["--profile", "home", "--hot_set", "64", "--probe_seconds", "45.0"],
            "natseed": [
                "--profile", "home", "--hot_set", "0", "--active_seeds", "1",
                "--probe_seconds", ("2.5" if use_netns else "0.0"),
                *([] if use_netns else ["--incoming", "false"]),
            ],
            "relay1": ["--profile", "server", "--hot_set", "0", "--probe_seconds", "0.0"],
            "relay2": ["--profile", "server", "--hot_set", "0", "--probe_seconds", "0.0"],
            "dl": ["--profile", "server", "--hot_set", "0", "--probe_seconds", "0.0"],
        }
        allow_local = "false" if use_netns else "true"
        for name, ip in specs:
            base_cmd = [
                "java", "-cp", cp, "org.freequantdb.infrastructure.torrent.BtScaleGate",
                "--role", "node", "--root", str(tmp / name), "--listen", f"{ip}:0",
                "--allow_local_dht", allow_local, *role_configs[name],
            ]
            full_cmd = (["sudo", "-n", "ip", "netns", "exec", f"{prefix}_{name}", *base_cmd]
                        if use_netns else base_cmd)
            workers.append(_Worker(name, ip, full_cmd))

        by_name = {w.name: w for w in workers}
        seed20k, natseed, dl = by_name["seed20k"], by_name["natseed"], by_name["dl"]

        for w in workers:
            for other in workers:
                if w is not other:
                    w.call(f"add_dht {other.ip} {other.port}")

        loaded_20k = seed20k.call(f"load_dir {count} 17 cn/stock/s")
        loaded_nat = natseed.call("load_dir 3 1 cn/stock/nat")

        for _ in range(30):
            for w in workers:
                w.call("poll")
            time.sleep(0.1)

        st0 = seed20k.call("stats")
        t0 = time.monotonic()
        for _ in range(5):
            for w in workers:
                w.call("poll")
            time.sleep(1.0)
        elapsed = time.monotonic() - t0
        st1 = seed20k.call("stats")
        idle_cpu_pct = 100.0 * ((st1["cpu_ns"] - st0["cpu_ns"]) / 1e9) / elapsed
        out0 = st0["metrics"].get("dht.dht_messages_out", 0)
        out1 = st1["metrics"].get("dht.dht_messages_out", 0)
        idle_pkt_s = (out1 - out0) / elapsed

        def run_dl(id_: str, name_: str, scope_: str, timeout: float) -> bool:
            dl.call(f"start_dl {id_} {name_} {scope_}")
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                for w in workers:
                    w.call("poll")
                res = dl.call(f"check_dl {id_} {name_} {scope_}")
                if res.get("seeding"):
                    return True
                time.sleep(0.1)
            return False

        supply_ok = run_dl(loaded_20k["first_id"], loaded_20k["first_name"], loaded_20k["first_scope"], 18.0)
        nat_ok = run_dl(loaded_nat["last_id"], loaded_nat["last_name"], loaded_nat["last_scope"], 22.0)
        nat_stats = natseed.call("stats")

        summary = {
            "mode": "netns" if use_netns else "multi-loopback",
            "count": count,
            "cold_load_sec": loaded_20k["load_sec"],
            "rss_after_idle_mib": st1["rss_mib"],
            "idle_cpu_pct": round(idle_cpu_pct, 2),
            "idle_dht_out_pkt_s": round(idle_pkt_s, 2),
            "hot_torrents": st1["hot_torrents"],
            "queued_seeding": st1["metrics"].get("ses.num_queued_seeding_torrents", 0),
            "dht_dropped": st1["metrics"].get("dht.dht_messages_out_dropped", 0),
            "tracker_sent_bytes": st1["metrics"].get("net.sent_tracker_bytes", 0),
            "fd_sockets": st1.get("fd_sockets", -1),
            "nat_reachability": nat_stats.get("reachability"),
            "supply_oldest_ok": supply_ok,
            "nat_demand_wakeup_ok": nat_ok,
        }
        _assert_thresholds(summary, min_queued=max(0, count - 100))
        return summary
    finally:
        for w in workers:
            w.close()
        if use_netns:
            _teardown_netns(prefix, specs)
        shutil.rmtree(tmp, ignore_errors=True)


def _can_use_netns() -> bool:
    if sys.platform != "linux":
        return False
    if not (shutil.which("ip") and shutil.which("nft") and shutil.which("tc")):
        return False
    return subprocess.run(["sudo", "-n", "true"], capture_output=True).returncode == 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["auto", "loopback", "multi-loopback", "netns"], default="auto")
    parser.add_argument("--count", type=int, default=20_000)
    args = parser.parse_args()

    cp = _ensure_build()
    mode = ("netns" if _can_use_netns() else "loopback") if args.mode == "auto" else args.mode
    if mode == "loopback":
        result = run_loopback_suite(cp, args.count) | {"mode": "loopback"}
    elif mode == "multi-loopback":
        result = run_distributed(cp, args.count, use_netns=False)
    else:
        result = run_distributed(cp, args.count, use_netns=True)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
