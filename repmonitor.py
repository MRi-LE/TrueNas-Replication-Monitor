#!/usr/bin/env python3
import argparse
import json
import os
import re
import ssl
import sys
import time
from datetime import datetime, timezone
from typing import Any

import websocket


LEFT_W = 22
RIGHT_W = 51
TOTAL_W = LEFT_W + RIGHT_W + 5


def fit(text: Any, width: int) -> str:
    s = "" if text is None else str(text)
    if len(s) > width:
        if width <= 2:
            return s[:width]
        return s[: width - 2] + ".."
    return f"{s:<{width}}"


def print_row(left: Any, right: Any) -> None:
    print(f"│ {fit(left, LEFT_W)} │ {fit(right, RIGHT_W)} │")


def pct(value: float | None) -> str:
    return "unknown" if value is None else f"{value:.1f}%"


def norm_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, list):
        return [str(x) for x in value]
    return [str(value)]


def bytes_to_human(num_bytes: int | float | None) -> str:
    if num_bytes is None:
        return "unknown"
    value = float(num_bytes)
    for unit in ["B", "KiB", "MiB", "GiB", "TiB", "PiB"]:
        if value < 1024 or unit == "PiB":
            if unit == "B":
                return f"{int(value)} {unit}"
            return f"{value:.2f} {unit}"
        value /= 1024.0
    return "unknown"


def bps_to_human(bps: int | float | None) -> str:
    if bps is None:
        return "unknown"
    value = float(bps)
    for unit in ["B/s", "KiB/s", "MiB/s", "GiB/s", "TiB/s"]:
        if value < 1024 or unit == "TiB/s":
            return f"{value:.2f} {unit}"
        value /= 1024.0
    return "unknown"


def human_elapsed(seconds: float | None) -> str:
    if seconds is None or seconds < 0:
        return "unknown"
    seconds = int(seconds)
    days, rem = divmod(seconds, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, secs = divmod(rem, 60)

    if days > 0:
        return f"{days}d {hours:02d}h {minutes:02d}m"
    if hours > 0:
        return f"{hours}h {minutes:02d}m"
    return f"{minutes}m {secs:02d}s"


def parse_time(ts: Any) -> tuple[str, float | None]:
    if not ts:
        return "unknown", None
    try:
        if isinstance(ts, dict) and "$date" in ts:
            dt = datetime.fromtimestamp(int(ts["$date"]) / 1000, tz=timezone.utc).astimezone()
        elif isinstance(ts, str):
            dt = datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone()
        else:
            return str(ts), None
        return dt.strftime("%Y-%m-%d %H:%M:%S"), dt.timestamp()
    except Exception:
        return str(ts), None


def parse_progress_text(text: str | None) -> dict[str, str | None]:
    text = text or ""

    short = re.search(r'(Sending\s+\d+\s+of\s+\d+:\s+[\w.:-]+(?:/[\w.:-]+)+)', text)
    dataset_snap = re.search(r'([\w.:-]+(?:/[\w.:-]+)+)@([^ )\]]+)', text)
    current_pair = re.search(r'\(([^/]+?)\s*/\s*([^)]+?)\)', text)
    total_pair = re.search(r'\[total\s+(.+?)\s+of\s+(.+?)\]', text)

    progress_short = short.group(1) if short else (text.strip() if text else "unknown")
    dataset = dataset_snap.group(1) if dataset_snap else None
    snapshot = dataset_snap.group(2) if dataset_snap else None

    current_sent_text = current_pair.group(1).strip() if current_pair else "unknown"
    current_total_text = current_pair.group(2).strip() if current_pair else "unknown"

    overall_sent_text = total_pair.group(1).strip() if total_pair else "unknown"
    overall_total_text = total_pair.group(2).strip() if total_pair else "unknown"

    return {
        "progress_short": progress_short,
        "dataset": dataset,
        "snapshot": snapshot,
        "current_sent_text": current_sent_text,
        "current_total_text": current_total_text,
        "overall_sent_text": overall_sent_text,
        "overall_total_text": overall_total_text,
    }


def human_size_to_bytes(text: str | None) -> int | None:
    if not text or text == "unknown":
        return None

    match = re.match(r'^\s*([0-9]+(?:\.[0-9]+)?)\s*([KMGTP]?i?B|[KMGTP]?B|B)\s*$', text)
    if not match:
        return None

    value = float(match.group(1))
    unit = match.group(2)

    if unit == "B":
        return int(value)

    if unit.endswith("iB"):
        base = 1024
        power = "KMGTP".index(unit[0]) + 1
    else:
        base = 1000
        power = "KMGTP".index(unit[0]) + 1

    return int(value * (base ** power))


def last_path_part(path: str | None) -> str:
    if not path:
        return ""
    return str(path).rstrip("/").split("/")[-1]


def build_source_summary(sources: list[str], width: int = RIGHT_W) -> str:
    names = [last_path_part(src) for src in sources if src]
    count = len(sources)

    if not names:
        return "0"

    full = f"{count} ({', '.join(names)})"
    if len(full) <= width:
        return full

    parts: list[str] = []
    for i, name in enumerate(names):
        suffix = ", .." if i < len(names) - 1 else ""
        candidate = f"{count} ({', '.join(parts + [name])}{suffix})"
        if len(candidate) > width:
            if parts:
                return f"{count} ({', '.join(parts)}, ..)"
            max_name_len = max(1, width - len(f"{count} (, ..)"))
            trimmed = name[:max_name_len]
            return f"{count} ({trimmed}, ..)"
        parts.append(name)

    return f"{count} ({', '.join(parts)})"


class TrueNASWS:
    def __init__(self, url: str, api_key: str, verify_tls: bool = True, timeout: int = 15):
        self.api_key = api_key
        self.timeout = timeout
        self.req_id = 1
        self.ws = None
        self.sslopt = {"cert_reqs": ssl.CERT_REQUIRED if verify_tls else ssl.CERT_NONE}

        url = url.rstrip("/")
        if url.startswith("https://"):
            self.url = "wss://" + url[len("https://"):] + "/websocket"
        elif url.startswith("http://"):
            self.url = "ws://" + url[len("http://"):] + "/websocket"
        else:
            self.url = "wss://" + url + "/websocket"

    def connect(self) -> None:
        self.ws = websocket.create_connection(
            self.url,
            sslopt=self.sslopt,
            timeout=self.timeout,
        )
        self.ws.send(json.dumps({
            "msg": "connect",
            "version": "1",
            "support": ["1"],
        }))
        response = json.loads(self.ws.recv())
        if response.get("msg") != "connected":
            raise RuntimeError(f"Connect failed: {response}")

        if self.call("auth.login_with_api_key", [self.api_key]) is not True:
            raise RuntimeError("Auth failed")

    def call(self, method: str, params: list[Any] | None = None) -> Any:
        req_id = str(self.req_id)
        self.req_id += 1

        self.ws.send(json.dumps({
            "id": req_id,
            "msg": "method",
            "method": method,
            "params": params or [],
        }))

        while True:
            msg = json.loads(self.ws.recv())
            if msg.get("msg") == "ping":
                self.ws.send(json.dumps({"msg": "pong"}))
                continue

            if msg.get("id") == req_id:
                if msg.get("msg") == "result":
                    return msg.get("result")
                raise RuntimeError(msg.get("error", f"Error: {msg}"))

    def close(self) -> None:
        if self.ws:
            try:
                self.ws.close()
            except Exception:
                pass


def fetch_running_task(client: TrueNASWS) -> dict[str, Any] | None:
    try:
        tasks = client.call(
            "replication.query",
            [[["state.state", "=", "RUNNING"]], {"order_by": ["id"]}],
        )
    except Exception:
        tasks = client.call("replication.query", [[], {"order_by": ["id"]}])

    running = [
        task for task in tasks
        if ((task.get("state") or {}).get("state")) == "RUNNING"
    ]
    if not running:
        return None

    def sort_key(task: dict[str, Any]) -> float:
        dt = ((task.get("state") or {}).get("datetime"))
        _, epoch = parse_time(dt)
        return epoch or 0

    return max(running, key=sort_key)


def shorten_task_name(name: str | None, width: int = RIGHT_W) -> str:
    if not name:
        return "unknown"
    s = str(name)
    if len(s) <= width:
        return s
    return s[: width - 2] + ".."


def build_target_display(task: dict[str, Any]) -> str:
    target_dataset = (task or {}).get("target_dataset") or "unknown"
    ssh_attrs = (((task or {}).get("ssh_credentials") or {}).get("attributes") or {})
    target_host = str(ssh_attrs.get("host", "")).strip()

    if target_host:
        return f"{target_host} -> {target_dataset}"
    return target_dataset


def build_live_metrics(task: dict[str, Any]) -> list[tuple[str, str]]:
    task_obj = task or {}
    job = task_obj.get("job") or {}
    task_state = task_obj.get("state") or {}
    state_progress = task_state.get("progress") or {}
    job_progress = job.get("progress") or {}

    started_str, started_epoch = parse_time(job.get("time_started"))
    now_epoch = time.time()
    elapsed = (now_epoch - started_epoch) if started_epoch and (now_epoch - started_epoch) > 0 else None
    started_display = f"{started_str} (elapsed {human_elapsed(elapsed)})" if elapsed is not None else started_str

    state_name = job.get("state") or task_state.get("state") or "unknown"
    job_id = job.get("id", "-")

    parsed = parse_progress_text(job_progress.get("description", ""))

    dataset = state_progress.get("dataset") or parsed["dataset"]
    snapshot = state_progress.get("snapshot") or parsed["snapshot"] or "unknown"
    snapshots_sent = state_progress.get("snapshots_sent")
    snapshots_total = state_progress.get("snapshots_total")

    # Prefer job progress text when available because it tends to match the GUI/log wording.
    progress_short = parsed["progress_short"]
    if progress_short == "unknown" and dataset and snapshots_sent is not None and snapshots_total is not None:
        progress_short = f"Sending {snapshots_sent} of {snapshots_total}: {dataset}"

    # Current dataset values come from structured state.progress.
    current_sent_bytes = state_progress.get("bytes_sent") if isinstance(state_progress.get("bytes_sent"), (int, float)) else None
    current_total_bytes = state_progress.get("bytes_total") if isinstance(state_progress.get("bytes_total"), (int, float)) else None

    # Overall sent/total come from job progress text and are rounded by TrueNAS.
    overall_sent_bytes = human_size_to_bytes(parsed["overall_sent_text"])
    overall_total_bytes = human_size_to_bytes(parsed["overall_total_text"])

    overall_sent_text = parsed["overall_sent_text"] if parsed["overall_sent_text"] != "unknown" else bytes_to_human(overall_sent_bytes)
    overall_total_text = parsed["overall_total_text"] if parsed["overall_total_text"] != "unknown" else bytes_to_human(overall_total_bytes)

    current_sent_text = bytes_to_human(current_sent_bytes)
    current_total_text = bytes_to_human(current_total_bytes)

    overall_pct = None
    if isinstance(job_progress.get("percent"), (int, float)):
        overall_pct = float(job_progress.get("percent"))
    elif overall_sent_bytes is not None and overall_total_bytes not in (None, 0):
        overall_pct = (overall_sent_bytes / overall_total_bytes) * 100.0

    current_pct = None
    if current_sent_bytes is not None and current_total_bytes not in (None, 0):
        current_pct = (current_sent_bytes / current_total_bytes) * 100.0

    # This is an estimated average since start, not a live instantaneous rate.
    throughput_avg = None
    if elapsed and elapsed > 0:
        if overall_pct is not None and overall_total_bytes is not None:
            est_overall_sent_bytes = int((overall_pct / 100.0) * overall_total_bytes)
            throughput_avg = est_overall_sent_bytes / elapsed
        elif current_sent_bytes is not None:
            throughput_avg = current_sent_bytes / elapsed

    return [
        ("Job ID", f"{job_id} ({state_name})"),
        ("Started", started_display),
        ("Progress", progress_short or "unknown"),
        ("Snapshot", snapshot),
        ("Overall total", overall_total_text),
        ("Overall sent", overall_sent_text),
        ("Overall %", pct(overall_pct)),
        ("Current total", current_total_text),
        ("Current sent", current_sent_text),
        ("Current %", pct(current_pct)),
        ("Avg throughput", bps_to_human(throughput_avg)),
    ]


def build_static_task_rows(task: dict[str, Any]) -> list[tuple[str, str]]:
    task_obj = task or {}
    sources = norm_list(task_obj.get("source_datasets"))
    exclude_list = norm_list(task_obj.get("exclude"))
    exclude = ", ".join(exclude_list) if exclude_list else "-"

    return [
        ("Task ID", task_obj.get("id", "-")),
        ("Task name", shorten_task_name(task_obj.get("name") or "unknown", RIGHT_W)),
        ("Target", build_target_display(task_obj)),
        ("Source count", build_source_summary(sources, RIGHT_W)),
        ("Recursive", str(task_obj.get("recursive", "unknown"))),
        ("Readonly", task_obj.get("readonly") or "unknown"),
        ("Retention", task_obj.get("retention_policy") or "unknown"),
        ("Direction", task_obj.get("direction") or "unknown"),
        ("Transport", task_obj.get("transport") or "unknown"),
        ("Exclude", exclude),
    ]


def render_dashboard(live_rows: list[tuple[str, str]], task_rows: list[tuple[str, str]]) -> None:
    print("\033[2J\033[H", end="")
    print("┌" + "─" * TOTAL_W + "┐")
    print("│" + fit(" REPLICATION DASHBOARD ", TOTAL_W) + "│")
    print("├" + "─" * LEFT_W + "┬" + "─" * RIGHT_W + "┤")
    for key, value in live_rows:
        print_row(key, value)
    print("├" + "─" * LEFT_W + "┬" + "─" * RIGHT_W + "┤")
    for key, value in task_rows:
        print_row(key, value)
    print("└" + "─" * LEFT_W + "┴" + "─" * RIGHT_W + "┘")


def render_no_job() -> None:
    print("\033[2J\033[H", end="")
    print("┌" + "─" * TOTAL_W + "┐")
    print("│" + fit(" REPLICATION DASHBOARD ", TOTAL_W) + "│")
    print("├" + "─" * LEFT_W + "┬" + "─" * RIGHT_W + "┤")
    print_row("State", "No replication task currently RUNNING")
    print("└" + "─" * LEFT_W + "┴" + "─" * RIGHT_W + "┘")


def render_error(message: str, retry_seconds: float) -> None:
    msg = str(message).replace("\n", " ")
    print("\033[2J\033[H", end="")
    print("┌" + "─" * TOTAL_W + "┐")
    print("│" + fit(" REPLICATION DASHBOARD ", TOTAL_W) + "│")
    print("├" + "─" * LEFT_W + "┬" + "─" * RIGHT_W + "┤")
    print_row("State", "Connection/API error")
    print_row("Error", msg)
    print_row("Retrying", f"in {retry_seconds:.1f}s")
    print("└" + "─" * LEFT_W + "┴" + "─" * RIGHT_W + "┘")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", required=True, help="TrueNAS base URL")
    parser.add_argument("--api-key", default=os.environ.get("TRUENAS_API_KEY", ""), help="API key or TRUENAS_API_KEY")
    parser.add_argument("--no-verify-tls", action="store_true")
    parser.add_argument("--interval", type=float, default=2.0, help="Refresh interval in seconds")
    args = parser.parse_args()

    if not args.api_key:
        print("Missing API key. Use --api-key or TRUENAS_API_KEY.", file=sys.stderr)
        sys.exit(1)

    client: TrueNASWS | None = None

    while True:
        try:
            if client is None:
                client = TrueNASWS(args.url, args.api_key, verify_tls=not args.no_verify_tls)
                client.connect()

            task = fetch_running_task(client)

            if not task:
                render_no_job()
                time.sleep(args.interval)
                continue

            live_rows = build_live_metrics(task)
            static_rows = build_static_task_rows(task)

            render_dashboard(live_rows, static_rows)
            time.sleep(args.interval)

        except KeyboardInterrupt:
            break
        except Exception as exc:
            render_error(str(exc), args.interval)

            if client is not None:
                try:
                    client.close()
                except Exception:
                    pass
            client = None
            time.sleep(args.interval)

    if client is not None:
        client.close()


if __name__ == "__main__":
    main()
