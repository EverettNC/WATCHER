#!/usr/bin/env python3
"""WATCHER — Zero-dependency local drift monitor, time-loss meter bridge & multi-route server."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import socket
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

LOOPBACK_HOST = "127.0.0.1"
METER_PORT = 6116
WATCHER_PORT = 6117
METER_STATE_URL = f"http://{LOOPBACK_HOST}:{METER_PORT}/state"
METER_MARK_URL = f"http://{LOOPBACK_HOST}:{METER_PORT}/mark"
DEFAULT_NOW_PATH = Path("/Volumes/ELEMENTS/EVIDENCE/TIMELOSS/NOW.txt")
ELEMENTS_EVIDENCE_DIR = Path("/Volumes/ELEMENTS/EVIDENCE/WATCHER")
LOCAL_FALLBACK_DIR = Path(".")

PAGE_ROUTES: dict[str, Path] = {
    "/": Path("watcher_ui.html"),
    "/drift": Path("watcher_drift.html"),
    "/anchor": Path("watcher_anchor.html"),
    "/ledger": Path("watcher_ledger.html"),
    "/fleet": Path("watcher_fleet.html"),
}

MEDIA_ROUTES: dict[str, tuple[Path, str]] = {
    "/watcher1.jpg": (Path("watcher1.jpg"), "image/jpeg"),
    "/watcheranni1.mp4": (Path("watcheranni1.mp4"), "video/mp4"),
}

DEFAULT_FLEET: list[dict[str, Any]] = [
    {"name": "time-loss-meter", "port": 6116, "path": "/state"},
    {"name": "injection-atlas", "port": 7463, "path": "/"},
    {"name": "fleet-8765", "port": 8765, "path": "/"},
    {"name": "honesty-8787", "port": 8787, "path": "/api/tabs"},
    {"name": "fleet-8788", "port": 8788, "path": "/"},
    {"name": "algm-9099", "port": 9099, "path": "/"},
]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def evidence_dir() -> Path:
    base = ELEMENTS_EVIDENCE_DIR if Path("/Volumes/ELEMENTS").exists() else LOCAL_FALLBACK_DIR
    base.mkdir(parents=True, exist_ok=True)
    return base


def ledger_path() -> Path:
    return evidence_dir() / "drift_meter_ledger.jsonl"


def anchor_path() -> Path:
    return Path("watcher_context_anchor.json")


def append_ledger(entry: dict[str, Any], target_path: Path | None = None) -> None:
    entry.setdefault("ts", utc_now())
    lp = target_path or ledger_path()
    lp.parent.mkdir(parents=True, exist_ok=True)
    with lp.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, ensure_ascii=False) + "\n")


def read_recent_ledger(limit: int = 80) -> list[dict[str, Any]]:
    lp = ledger_path()
    if not lp.exists():
        return []
    lines = lp.read_text(encoding="utf-8", errors="replace").splitlines()[-limit:]
    out: list[dict[str, Any]] = []
    for line in lines:
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            out.append({"raw": line})
    return out


def probe_service(
    name: str,
    port: int,
    path: str = "/",
    host: str = LOOPBACK_HOST,
    timeout: float = 0.6,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    tcp_open = False
    http_status: int | None = None
    error: str | None = None

    try:
        with socket.create_connection((host, port), timeout=timeout):
            tcp_open = True
    except OSError as exc:
        error = str(exc)

    if tcp_open:
        url = f"http://{host}:{port}{path}"
        try:
            req = urllib.request.Request(url, method="GET")
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                http_status = resp.status
        except urllib.error.HTTPError as exc:
            http_status = exc.code
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            error = str(exc)

    latency_ms = round((time.perf_counter() - t0) * 1000, 1)
    return {
        "name": name,
        "host": host,
        "port": port,
        "tcp_open": tcp_open,
        "http_status": http_status,
        "latency_ms": latency_ms,
        "error": error,
    }


def check_fleet(services: list[dict[str, Any]] = DEFAULT_FLEET, log: bool = False) -> dict[str, Any]:
    results = [
        probe_service(
            name=str(s["name"]),
            port=int(s["port"]),
            path=str(s.get("path", "/")),
        )
        for s in services
    ]
    up_count = sum(1 for r in results if r["tcp_open"])
    summary = {
        "ts": utc_now(),
        "up": up_count,
        "total": len(results),
        "services": results,
    }
    if log:
        append_ledger({"event": "fleet_check", "up": up_count, "total": len(results), "services": results})
    return summary


def inspect_port_snippet(port: int, path: str = "/", timeout: float = 0.8) -> dict[str, Any]:
    url = f"http://{LOOPBACK_HOST}:{port}{path}"
    try:
        req = urllib.request.Request(url, method="GET")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            return {
                "ok": True,
                "url": url,
                "status": resp.status,
                "content_type": resp.headers.get("Content-Type", ""),
                "snippet": body[:1600],
            }
    except urllib.error.HTTPError as exc:
        return {"ok": False, "url": url, "status": exc.code, "error": str(exc)}
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return {"ok": False, "url": url, "status": None, "error": str(exc)}


def read_meter_state(
    now_path: Path = DEFAULT_NOW_PATH,
    state_url: str = METER_STATE_URL,
    timeout: float = 0.75,
) -> dict[str, Any]:
    now_text: str | None = None
    now_error: str | None = None
    try:
        if now_path.exists():
            now_text = now_path.read_text(encoding="utf-8").strip()
    except OSError as exc:
        now_error = str(exc)

    live_state: Any = None
    http_error: str | None = None
    try:
        req = urllib.request.Request(state_url, method="GET")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            live_state = json.loads(raw) if raw.strip() else None
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, OSError) as exc:
        http_error = str(exc)

    meter_up = now_text is not None or live_state is not None
    return {
        "meter_up": meter_up,
        "now_path": str(now_path),
        "now_present": now_text is not None,
        "now_excerpt": (now_text[:1200] if now_text else None),
        "now_error": now_error,
        "state_url": state_url,
        "live_state": live_state,
        "http_error": http_error,
    }


def post_mark(
    kind: str,
    note: str = "",
    mark_url: str = METER_MARK_URL,
    timeout: float = 1.0,
) -> dict[str, Any]:
    normalized = kind.strip().upper()
    if normalized not in {"CORRECT", "RESTATE", "FALSE"}:
        raise ValueError(f"Unsupported mark kind: {kind!r}")

    payload = json.dumps({"kind": normalized, "note": note}).encode("utf-8")
    req = urllib.request.Request(
        mark_url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    delivered = False
    error: str | None = None
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            resp.read()
            delivered = 200 <= resp.status < 300
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        error = str(exc)

    record = {
        "event": "mark",
        "kind": normalized,
        "note": note,
        "delivered_to_meter": delivered,
        "error": error,
    }
    append_ledger(record)
    return record


def log_drift(relied_on: str, actual_location: str, mark_kind: str | None = None) -> dict[str, Any]:
    if not relied_on.strip() or not actual_location.strip():
        raise ValueError("Both relied_on and actual_location are required.")
    one_sentence = (
        f"Drifted by relying on {relied_on.strip().rstrip('.')} "
        f"instead of checking {actual_location.strip().rstrip('.')}."
    )
    mark_result = post_mark(mark_kind, note=one_sentence) if mark_kind else None
    entry = {
        "event": "drift",
        "one_sentence": one_sentence,
        "relied_on": relied_on.strip(),
        "actual_location": actual_location.strip(),
        "mark": mark_result,
    }
    append_ledger(entry)
    return entry


def log_gap(phase: str, seconds: float, activity: str) -> dict[str, Any]:
    if phase not in {"pre-first-move", "mid-answer"}:
        raise ValueError("phase must be 'pre-first-move' or 'mid-answer'")
    one_line = f"[{phase} · {seconds:.1f}s] {activity.strip()}"
    entry = {
        "event": "gap",
        "phase": phase,
        "seconds": seconds,
        "activity": activity.strip(),
        "one_line": one_line,
    }
    append_ledger(entry)
    return entry


def write_anchor(
    verified_paths: list[str],
    protected_residents: list[str],
    exercised: list[str],
    not_exercised: list[str],
    target_anchor: Path | None = None,
) -> dict[str, Any]:
    digests: dict[str, str] = {}
    for p in verified_paths:
        target = Path(p)
        if target.exists() and target.is_file():
            digests[p] = hashlib.sha256(target.read_bytes()).hexdigest()

    anchor = {
        "updated_at": utc_now(),
        "evidence_dir": str(evidence_dir()),
        "verified_file_sha256": digests,
        "protected_residents": protected_residents,
        "exercised": exercised,
        "not_exercised": not_exercised,
    }
    ap = target_anchor or anchor_path()
    ap.write_text(json.dumps(anchor, indent=2) + "\n", encoding="utf-8")
    append_ledger({"event": "anchor", "path": str(ap), "files_tracked": len(digests)})
    return anchor


def run_once(now_path: Path) -> int:
    status = read_meter_state(now_path=now_path)
    append_ledger({"event": "check", "meter_up": status["meter_up"], "now_present": status["now_present"]})
    if not status["meter_up"]:
        print("Time-loss meter is down (NOW.txt and 127.0.0.1:6116/state did not answer); continuing.")
    else:
        print(json.dumps(status, indent=2))
    return 0


def run_watch(now_path: Path, interval: float) -> int:
    while True:
        run_once(now_path=now_path)
        check_fleet(log=True)
        time.sleep(interval)


class WatcherHandler(BaseHTTPRequestHandler):
    now_path: Path = DEFAULT_NOW_PATH

    def _cors(self) -> None:
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")

    def _send_json(self, code: int, body: dict[str, Any]) -> None:
        raw = json.dumps(body, indent=2).encode("utf-8")
        self.send_response(code)
        self._cors()
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _send_html(self, html: str) -> None:
        raw = html.encode("utf-8")
        self.send_response(200)
        self._cors()
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _send_bytes(self, data: bytes, mime: str) -> None:
        self.send_response(200)
        self._cors()
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_OPTIONS(self) -> None:
        self.send_response(204)
        self._cors()
        self.end_headers()

    def do_GET(self) -> None:
        clean_path = self.path.split("?", 1)[0]
        if clean_path in PAGE_ROUTES:
            page_file = PAGE_ROUTES[clean_path]
            if page_file.exists():
                self._send_html(page_file.read_text(encoding="utf-8", errors="replace"))
            else:
                self._send_json(
                    200,
                    {
                        "ok": True,
                        "service": "WATCHER",
                        "page": clean_path,
                        "file": str(page_file),
                        "hint": f"Place {page_file} in WATCHER root",
                    },
                )
            return

        if clean_path in MEDIA_ROUTES:
            media_file, mime = MEDIA_ROUTES[clean_path]
            if media_file.exists() and media_file.is_file():
                self._send_bytes(media_file.read_bytes(), mime)
            else:
                self._send_json(404, {"ok": False, "error": f"{media_file} not found"})
            return

        if clean_path == "/status":
            anc = None
            ap = anchor_path()
            if ap.exists():
                try:
                    anc = json.loads(ap.read_text(encoding="utf-8"))
                except json.JSONDecodeError:
                    anc = None
            self._send_json(
                200,
                {
                    "ok": True,
                    "service": "WATCHER",
                    "host": LOOPBACK_HOST,
                    "evidence_dir": str(evidence_dir()),
                    "ledger_path": str(ledger_path()),
                    "meter": read_meter_state(now_path=self.now_path),
                    "fleet": check_fleet(log=False),
                    "anchor": anc,
                },
            )
            return

        if clean_path.startswith("/api/ledger"):
            self._send_json(200, {"ok": True, "entries": read_recent_ledger(80)})
            return

        if clean_path.startswith("/api/fleet-detail"):
            port = 7463
            if "port=" in self.path:
                try:
                    port = int(self.path.split("port=", 1)[1].split("&", 1)[0])
                except ValueError:
                    port = 7463
            self._send_json(200, {"ok": True, "probe": inspect_port_snippet(port)})
            return

        self._send_json(404, {"ok": False, "error": "not found"})

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length).decode("utf-8", errors="replace")
        try:
            data = json.loads(raw) if raw.strip() else {}
        except json.JSONDecodeError as exc:
            self._send_json(400, {"ok": False, "error": f"invalid JSON: {exc}"})
            return

        try:
            if self.path == "/mark":
                res = post_mark(str(data.get("kind", "")), str(data.get("note", "")))
                self._send_json(200, {"ok": True, "result": res})
                return
            if self.path == "/drift":
                mk = data.get("mark") or None
                res = log_drift(str(data.get("relied_on", "")), str(data.get("actual_location", "")), mk)
                self._send_json(200, {"ok": True, "result": res})
                return
            if self.path == "/gap":
                res = log_gap(
                    str(data.get("phase", "")),
                    float(data.get("seconds", 0)),
                    str(data.get("activity", "")),
                )
                self._send_json(200, {"ok": True, "result": res})
                return
            if self.path == "/anchor":
                res = write_anchor(
                    list(data.get("files", ["watcher.py", "watcher_ui.html", "watcher_drift.html", "watcher_anchor.html", "watcher_ledger.html", "watcher_fleet.html", "watcher1.jpg", "watcheranni1.mp4"])),
                    list(data.get("protected", ["AlphaVox", "Smooches"])),
                    list(data.get("exercised", [])),
                    list(data.get("not_exercised", [])),
                )
                self._send_json(200, {"ok": True, "result": res})
                return
        except ValueError as exc:
            self._send_json(400, {"ok": False, "error": str(exc)})
            return

        self._send_json(404, {"ok": False, "error": "not found"})

    def log_message(self, format: str, *args: Any) -> None:
        return


def run_serve(port: int, now_path: Path) -> int:
    WatcherHandler.now_path = now_path
    server = ThreadingHTTPServer((LOOPBACK_HOST, port), WatcherHandler)
    print(f"WATCHER server on http://{LOOPBACK_HOST}:{port}/ (ledger: {ledger_path()})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="WATCHER local drift, meter & fleet runtime")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_once = sub.add_parser("once", help="Single meter read")
    p_once.add_argument("--now-path", type=Path, default=DEFAULT_NOW_PATH)

    p_fleet = sub.add_parser("fleet", help="Probe local fleet ports on 127.0.0.1")
    p_fleet.add_argument("--ports", nargs="*", type=int, default=None)

    p_serve = sub.add_parser("serve", help="Run loopback server on 127.0.0.1")
    p_serve.add_argument("--port", type=int, default=WATCHER_PORT)
    p_serve.add_argument("--now-path", type=Path, default=DEFAULT_NOW_PATH)

    p_watch = sub.add_parser("watch", help="Continuous meter + fleet loop on 127.0.0.1")
    p_watch.add_argument("--now-path", type=Path, default=DEFAULT_NOW_PATH)
    p_watch.add_argument("--interval", type=float, default=5.0)

    p_mark = sub.add_parser("mark", help="POST CORRECT | RESTATE | FALSE to 127.0.0.1:6116/mark")
    p_mark.add_argument("kind", choices=["CORRECT", "RESTATE", "FALSE"])
    p_mark.add_argument("--note", default="")

    p_drift = sub.add_parser("drift", help="Record one-sentence drift calibration")
    p_drift.add_argument("--relied-on", required=True)
    p_drift.add_argument("--actual", required=True)
    p_drift.add_argument("--mark", choices=["CORRECT", "RESTATE", "FALSE"], default=None)

    p_gap = sub.add_parser("gap", help="Record one-line explanation of wait or mid-answer stillness")
    p_gap.add_argument("--phase", choices=["pre-first-move", "mid-answer"], required=True)
    p_gap.add_argument("--seconds", type=float, required=True)
    p_gap.add_argument("--activity", required=True)

    p_anchor = sub.add_parser("anchor", help="Write compact state/verification anchor")
    p_anchor.add_argument("--files", nargs="*", default=[])
    p_anchor.add_argument("--protected", nargs="*", default=["AlphaVox", "Smooches"])
    p_anchor.add_argument("--exercised", nargs="*", default=[])
    p_anchor.add_argument("--not-exercised", nargs="*", default=[])

    args = parser.parse_args(argv)
    if args.cmd == "once":
        return run_once(args.now_path)
    if args.cmd == "fleet":
        services = (
            [{"name": f"port-{p}", "port": p, "path": "/"} for p in args.ports]
            if args.ports
            else DEFAULT_FLEET
        )
        print(json.dumps(check_fleet(services, log=True), indent=2))
        return 0
    if args.cmd == "serve":
        return run_serve(args.port, args.now_path)
    if args.cmd == "watch":
        return run_watch(args.now_path, args.interval)
    if args.cmd == "mark":
        print(json.dumps(post_mark(args.kind, args.note), indent=2))
        return 0
    if args.cmd == "drift":
        print(json.dumps(log_drift(args.relied_on, args.actual, args.mark), indent=2))
        return 0
    if args.cmd == "gap":
        print(json.dumps(log_gap(args.phase, args.seconds, args.activity), indent=2))
        return 0
    if args.cmd == "anchor":
        print(
            json.dumps(
                write_anchor(args.files, args.protected, args.exercised, args.not_exercised),
                indent=2,
            )
        )
        return 0
    return 1


if __name__ == "__main__":
    os.environ.setdefault("PYTHONUNBUFFERED", "1")
    sys.exit(main())
