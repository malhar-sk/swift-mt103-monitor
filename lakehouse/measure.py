"""Measure the lakehouse checks against the injected answer key, offline.

Reads pimon event files (``events-*.jsonl``, including ones already moved to ``uploaded/``)
and reports, with the same definitions as the gold tables:

* reconciliation: every sent payment ends up in exactly one of valid or quarantined
* catch rate per injected fault, and valid payments wrongly quarantined
* SLA breach rate and ack latency p50 / p95
* how fast the reference validator runs (messages per second on this machine)

Example::

    python measure.py --dir events            # markdown report
    python measure.py --dir events --json     # machine-readable
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
from collections import Counter
from datetime import datetime
from pathlib import Path

import mt103
from sample_events import TIME_FORMAT


def load_events(directory: Path) -> tuple[list[dict], int]:
    """Return (events, lines that were not valid JSON), de-duplicated like silver_events."""
    files = sorted(directory.glob("events-*.jsonl")) + sorted(directory.glob("uploaded/events-*.jsonl"))
    seen, events, bad = set(), [], 0
    for f in files:
        for line in f.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                e = json.loads(line)
            except json.JSONDecodeError:
                bad += 1
                continue
            key = (e.get("event"), e.get("tx_id"), e.get("ts"))
            if key not in seen:
                seen.add(key)
                events.append(e)
    return events, bad


def percentile(sorted_values: list[float], q: float) -> float | None:
    if not sorted_values:
        return None
    i = max(0, math.ceil(q * len(sorted_values)) - 1)
    return sorted_values[i]


def measure(events: list[dict]) -> dict:
    kinds = Counter(e.get("event") for e in events)
    sent = [e for e in events if e.get("event") == "sent"]

    t0 = time.perf_counter()
    checked = [(e.get("injected_fault") or "none", mt103.validate(e.get("raw", ""))[1]) for e in sent]
    elapsed = time.perf_counter() - t0

    valid = sum(1 for _, r in checked if not r)
    quarantined = len(checked) - valid
    by_fault: dict[str, dict] = {}
    for fault, reasons in checked:
        row = by_fault.setdefault(fault, {"messages": 0, "caught": 0})
        row["messages"] += 1
        if fault == "none":
            row["caught"] += bool(reasons)  # here "caught" = wrongly quarantined
        else:
            row["caught"] += mt103.REASON_FOR_FAULT[fault] in reasons
    for row in by_fault.values():
        row["catch_rate"] = row["caught"] / row["messages"]

    parse = lambda s: datetime.strptime(s, TIME_FORMAT)  # noqa: E731
    last_sent: dict[str, datetime] = {}
    latencies = []
    for e in sorted(events, key=lambda e: e.get("ts", "")):
        if e.get("event") == "sent":
            last_sent[e["tx_id"]] = parse(e["ts"])
        elif e.get("event") == "acked" and e["tx_id"] in last_sent:
            latencies.append((parse(e["ts"]) - last_sent[e["tx_id"]]).total_seconds() * 1000)
    latencies.sort()

    return {
        "events": len(events),
        "by_kind": dict(sorted(kinds.items())),
        "sent": len(sent),
        "valid": valid,
        "quarantined": quarantined,
        "reconciles": valid + quarantined == len(sent),
        "quality": dict(sorted(by_fault.items())),
        "sla_breach_rate": kinds["sla_breach"] / len(sent) if sent else None,
        "ack_latency_ms": {"acked": len(latencies), "p50": percentile(latencies, 0.5),
                           "p95": percentile(latencies, 0.95)},
        "validator_messages_per_second": round(len(sent) / elapsed) if elapsed > 0 else None,
    }


def markdown(m: dict) -> str:
    lines = [
        f"Events: {m['events']:,} ({', '.join(f'{k} {v:,}' for k, v in m['by_kind'].items())})",
        "",
        f"Reconciliation: {m['sent']:,} sent = {m['valid']:,} valid + {m['quarantined']:,} quarantined"
        f" -> {'OK' if m['reconciles'] else 'MISMATCH'}",
        "",
        "| Injected fault | Messages | Caught | Catch rate |",
        "|---|---:|---:|---:|",
    ]
    for fault, row in m["quality"].items():
        label = "none (caught = wrongly quarantined)" if fault == "none" else fault
        lines.append(f"| {label} | {row['messages']:,} | {row['caught']:,} | {row['catch_rate']:.1%} |")
    lat = m["ack_latency_ms"]
    if m["sla_breach_rate"] is not None:
        lines += ["", f"SLA breach rate: {m['sla_breach_rate']:.2%}"]
    if lat["acked"]:
        lines.append(f"Ack latency over {lat['acked']:,} acks: p50 {lat['p50']:.0f} ms, p95 {lat['p95']:.0f} ms")
    if m["validator_messages_per_second"]:
        lines.append(f"Reference validator speed: {m['validator_messages_per_second']:,} messages/s on this machine")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--dir", type=Path, default=Path("events"))
    p.add_argument("--json", action="store_true")
    a = p.parse_args(argv)
    events, bad = load_events(a.dir)
    if not events:
        print(f"no events found in {a.dir}", file=sys.stderr)
        return 1
    m = measure(events)
    m["invalid_json_lines"] = bad
    print(json.dumps(m, indent=2, default=str) if a.json else markdown(m))
    return 0 if m["reconciles"] else 2


if __name__ == "__main__":
    sys.exit(main())
