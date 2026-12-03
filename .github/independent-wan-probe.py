"""Isolated external receiver; output aggregated measurements only."""
from collections import Counter
from hashlib import sha256
import json
import logging
import os
from pathlib import Path
import sys
import time
import traceback
from types import SimpleNamespace

import libtorrent as lt
from fqdb.bt.engine import Engine
from fqdb.bt.torrents import parse_magnet, validate_info
from fqdb.config import Config

EXPECTED_SHA = "233ef6e3f16bd7bd865db467780f452cf78316c4f1f49465b5bc386232a35b5a"
EXPECTED_SIZE = 42673148
EXPECTED_PIECES = 163


def scheme(alert):
    value = getattr(alert, "tracker_url", "")
    try:
        value = value() if callable(value) else value
    except Exception:
        return "unknown"
    value = str(value)
    return value.split(":", 1)[0].lower() if ":" in value else "unknown"


def main():
    logging.disable(logging.CRITICAL)
    manifest = json.loads(Path("catalog/cn/stock/base/1d/2025/2025.parquet.json").read_text())
    params = parse_magnet(manifest["magnet"])
    identity = str(params.info_hashes.v1)
    assert not params.peers and manifest["size_bytes"] == EXPECTED_SIZE
    entry = SimpleNamespace(magnet=manifest["magnet"], info_hash=identity, file="2025.parquet", size=EXPECTED_SIZE)
    root = Path(os.environ["RUNNER_TEMP"]) / "fqdb-independent-wan"
    config = Config(root).ensure()
    engine = Engine(config.root, config.read())
    session = engine.session
    categories = lt.alert.category_t
    session.apply_settings({"alert_mask": session.get_settings()["alert_mask"] | int(
        categories.tracker_notification | categories.peer_notification | categories.connect_notification |
        categories.dht_notification | categories.dht_operation_notification)})
    target = root / "payload"
    target.mkdir()
    handle = engine.add_magnet(identity, entry.magnet, target)
    stats = {"libtorrent": lt.__version__, "rtc_setting_present": engine.has_webtorrent,
             "wss_trackers_configured": sum(t["url"].startswith("wss://") for t in handle.trackers()),
             "dht_candidates": 0, "max_peers": 0, "max_seeders": 0, "metadata_verified": False,
             "piece_count": 0, "payload_bytes": 0, "file_bytes": 0, "sha256_match": False,
             "complete": False, "error": ""}
    dht, handshakes, payload_peers = set(), set(), set()
    replies, errors, socket_events = Counter(), Counter(), Counter()
    started = time.monotonic()
    deadline = started + 450
    overall_deadline = started + 720
    next_dht, next_report = 0, 0
    try:
        while time.monotonic() < min(deadline, overall_deadline):
            now = time.monotonic()
            engine.connect(())
            if now >= next_dht:
                session.dht_get_peers(params.info_hashes.v1)
                next_dht = now + 20
            status = handle.status()
            stats["max_peers"] = max(stats["max_peers"], status.num_peers)
            stats["max_seeders"] = max(stats["max_seeders"], status.num_seeds)
            stats["payload_bytes"] = max(stats["payload_bytes"], status.total_payload_download)
            stats["piece_count"] = max(stats["piece_count"], status.num_pieces)
            for peer in handle.get_peer_info():
                endpoint = tuple(peer.ip)
                if not peer.flags & (lt.peer_info.connecting | lt.peer_info.handshake):
                    handshakes.add(endpoint)
                if peer.total_download > 0:
                    payload_peers.add(endpoint)
            for alert in session.pop_alerts():
                if isinstance(alert, lt.dht_get_peers_reply_alert) and str(alert.info_hash) == identity:
                    dht.update(map(tuple, alert.peers()))
                elif isinstance(alert, lt.tracker_reply_alert):
                    replies[scheme(alert)] += 1
                elif isinstance(alert, lt.tracker_error_alert):
                    errors[scheme(alert)] += 1
                elif isinstance(alert, lt.peer_connect_alert):
                    socket_events[str(getattr(alert, "socket_type", "not_exposed"))] += 1
            if status.has_metadata and not stats["metadata_verified"]:
                validate_info(handle.torrent_file(), entry, config.root)
                assert engine.accept_metadata(identity, entry)
                stats["metadata_verified"] = True
                handle = engine.handles[identity]
                deadline = now + 180
            elif stats["metadata_verified"] and status.is_seeding:
                file = target / entry.file
                stats["file_bytes"] = file.stat().st_size
                digest = sha256()
                with file.open("rb") as source:
                    for block in iter(lambda: source.read(1024 * 1024), b""):
                        digest.update(block)
                stats["sha256_match"] = digest.hexdigest() == EXPECTED_SHA
                stats["complete"] = (stats["sha256_match"] and stats["file_bytes"] == EXPECTED_SIZE
                                     and status.num_pieces == EXPECTED_PIECES)
                break
            engine.poll()
            if now >= next_report:
                print(f"elapsed={int(now - started)}s dht={len(dht)} peers={len(handshakes)} "
                      f"metadata={stats['metadata_verified']} bytes={stats['payload_bytes']}", flush=True)
                next_report = now + 60
            time.sleep(0.5)
    except Exception as exc:
        line = traceback.extract_tb(exc.__traceback__)[-1].lineno
        stats["error"] = f"{type(exc).__name__} at line {line}"
    finally:
        stats.update(elapsed_seconds=round(time.monotonic() - started), dht_candidates=len(dht),
                     observed_handshakes=len(handshakes), payload_peers=len(payload_peers),
                     tracker_replies=dict(replies), tracker_errors=dict(errors),
                     observed_socket_events=dict(socket_events))
        engine.close()
        summary = json.dumps(stats, ensure_ascii=False, sort_keys=True)
        print("RESULT " + summary, flush=True)
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as out:
            out.write("### Independent public download test\n\n```json\n" + summary + "\n```\n")
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as out:
            print("complete=" + str(int(stats["complete"])), file=out)
            print("metadata=" + str(int(stats["metadata_verified"])), file=out)
            print("bytes=" + str(stats["payload_bytes"]), file=out)
            print("pieces=" + str(stats["piece_count"]), file=out)
            print("sha=" + str(int(stats["sha256_match"])), file=out)
    return 0 if stats["complete"] else 1


if __name__ == "__main__":
    sys.exit(main())
