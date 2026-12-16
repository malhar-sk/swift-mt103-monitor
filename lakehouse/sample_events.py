"""Write pimon-style event files without Kafka or a Raspberry Pi.

The output has the same shape as the Go EventWriter (swift/events.go): one JSON object per
line, rolled into one finished ``events-<UTC start>.jsonl`` file per minute. The behaviour
mirrors the Go producer and monitor: two messages a second, random 6-digit transaction IDs
(so duplicates happen), drops before sending, labelled bad messages, acks after 1-2 s and
SLA breaches for messages left unacknowledged past 5 s.

Example::

    python sample_events.py --out events --minutes 30 --bad-rate 0.1 --seed 7
"""

from __future__ import annotations

import argparse
import json
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

BANKS = ["DEUTDEDB", "CHASUS33", "BARCGB22", "BNPAFRPP", "HSBCHKHH"]
FAULT_KINDS = ["bad_bic", "bad_currency", "non_positive_amount", "bad_date"]
SLA = timedelta(seconds=5)
TIME_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"  # matches TimeLayout in swift/events.go


def ts(t: datetime) -> str:
    return t.astimezone(timezone.utc).strftime(TIME_FORMAT)


def serialize(sender: str, receiver: str, value_date: str, currency: str, amount: float) -> str:
    """Same text as MT103.serialize in swift/producer.go."""
    return "{1:F01%s}{2:I103%sX}{4::32A:%s%s%.2f-}" % (sender, receiver, value_date, currency, amount)


def make_message(rng: random.Random, now: datetime, fault: str) -> tuple[str, str]:
    """Return (tx_id, raw), broken the same way as ApplyFault in swift/producer.go."""
    tx_id = "TXN%d" % rng.randrange(999999)
    sender, receiver = rng.choice(BANKS), rng.choice(BANKS)
    amount = rng.randrange(1000000) / 100.0
    currency = "USD"
    value_date = now.strftime("%y%m%d")
    if fault == "bad_bic":
        sender = "BANK1"
    elif fault == "bad_currency":
        currency = "ZZZ"
    elif fault == "non_positive_amount":
        amount = -amount - 1
    elif fault == "bad_date":
        value_date = "991399"
    return tx_id, serialize(sender, receiver, value_date, currency, amount)


@dataclass
class Config:
    minutes: int = 10
    rate_per_second: float = 2.0
    fail_rate: float = 0.15  # dropped before sending (PIMON_FAIL_RATE)
    bad_rate: float = 0.0  # deliberately broken (PIMON_BAD_RATE)
    slow_rate: float = 0.01  # never acknowledged, so the SLA sweep catches them
    seed: int = 7
    start: datetime = datetime(2026, 12, 10, 9, 0, tzinfo=timezone.utc)


def generate(cfg: Config) -> list[dict]:
    """Return every event, sorted by time."""
    rng = random.Random(cfg.seed)
    step = timedelta(seconds=1 / cfg.rate_per_second)
    seen: set[str] = set()
    out: list[tuple[datetime, int, dict]] = []
    n = int(cfg.minutes * 60 * cfg.rate_per_second)

    def add(t: datetime, event: str, tx_id: str, raw: str = "", fault: str = "") -> None:
        e = {"event": event, "tx_id": tx_id, "ts": ts(t)}
        if raw:
            e["raw"] = raw
        if fault:
            e["injected_fault"] = fault
        out.append((t, len(out), e))

    for i in range(n):
        t = cfg.start + i * step
        fault = rng.choice(FAULT_KINDS) if rng.random() < cfg.bad_rate else ""
        tx_id, raw = make_message(rng, t, fault)
        if rng.random() < cfg.fail_rate:
            add(t, "dropped_at_source", tx_id, raw, fault)
            continue
        add(t, "sent", tx_id, raw, fault)
        received = t + timedelta(milliseconds=rng.randint(2, 40))
        if tx_id in seen:
            add(received, "duplicate", tx_id)
            continue
        seen.add(tx_id)
        if rng.random() < cfg.slow_rate:
            add(received + SLA + timedelta(milliseconds=rng.randint(1, 999)), "sla_breach", tx_id)
        else:
            add(received + timedelta(milliseconds=rng.randint(1000, 2000)), "acked", tx_id)
    out.sort(key=lambda x: (x[0], x[1]))
    return [e for _, _, e in out]


def write_files(events: list[dict], out_dir: Path) -> list[Path]:
    """Write one finished events-<minute>.jsonl file per minute, like the Go writer."""
    out_dir.mkdir(parents=True, exist_ok=True)
    buckets: dict[str, list[dict]] = {}
    for e in events:
        minute = datetime.strptime(e["ts"], TIME_FORMAT).replace(second=0, microsecond=0)
        buckets.setdefault(minute.strftime("%Y%m%dT%H%M%S.000000000Z"), []).append(e)
    paths = []
    for name, rows in sorted(buckets.items()):
        path = out_dir / f"events-{name}.jsonl"
        path.write_text("".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows), encoding="utf-8")
        paths.append(path)
    return paths


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--out", type=Path, default=Path("events"))
    p.add_argument("--minutes", type=int, default=10)
    p.add_argument("--fail-rate", type=float, default=0.15)
    p.add_argument("--bad-rate", type=float, default=0.1)
    p.add_argument("--slow-rate", type=float, default=0.01)
    p.add_argument("--seed", type=int, default=7)
    a = p.parse_args(argv)
    for name in ("fail_rate", "bad_rate", "slow_rate"):
        if not 0 <= getattr(a, name) <= 1:
            p.error(f"--{name.replace('_', '-')} must be between 0 and 1")
    if a.minutes <= 0:
        p.error("--minutes must be positive")
    events = generate(Config(minutes=a.minutes, fail_rate=a.fail_rate, bad_rate=a.bad_rate,
                             slow_rate=a.slow_rate, seed=a.seed))
    paths = write_files(events, a.out)
    print(f"wrote {len(events)} events in {len(paths)} files to {a.out}")


if __name__ == "__main__":
    main()
