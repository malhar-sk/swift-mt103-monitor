import json
import re
from collections import Counter

import mt103
import sample_events
from measure import load_events, main as measure_main, measure
from sample_events import Config, generate, write_files


def test_generator_is_deterministic():
    assert generate(Config(minutes=1, seed=3)) == generate(Config(minutes=1, seed=3))
    assert generate(Config(minutes=1, seed=3)) != generate(Config(minutes=1, seed=4))


def test_events_have_go_writer_shape():
    ts_re = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z$")
    for e in generate(Config(minutes=2, bad_rate=0.5)):
        assert set(e) <= {"event", "tx_id", "raw", "injected_fault", "ts"}
        assert e["event"] in {"sent", "dropped_at_source", "acked", "sla_breach", "duplicate"}
        assert ts_re.match(e["ts"]), e["ts"]
        assert ("raw" in e) == (e["event"] in {"sent", "dropped_at_source"})


def test_injected_faults_match_the_reference_validator():
    for e in generate(Config(minutes=5, bad_rate=0.5, seed=11)):
        if e["event"] != "sent":
            continue
        _, reasons = mt103.validate(e["raw"])
        fault = e.get("injected_fault")
        assert reasons == ([mt103.REASON_FOR_FAULT[fault]] if fault else []), e


def test_rates_are_roughly_respected():
    events = generate(Config(minutes=30, fail_rate=0.15, bad_rate=0.1, seed=5))
    kinds = Counter(e["event"] for e in events)
    produced = kinds["sent"] + kinds["dropped_at_source"]
    assert produced == 30 * 60 * 2
    assert 0.12 < kinds["dropped_at_source"] / produced < 0.18
    sent = [e for e in events if e["event"] == "sent"]
    bad = sum(1 for e in sent if e.get("injected_fault"))
    assert 0.08 < bad / len(sent) < 0.12


def test_every_first_time_message_is_acked_or_breached_once():
    events = generate(Config(minutes=10, slow_rate=0.05, seed=9))
    kinds = Counter(e["event"] for e in events)
    assert kinds["acked"] + kinds["sla_breach"] + kinds["duplicate"] == kinds["sent"]
    assert kinds["sla_breach"] > 0


def test_files_are_one_per_minute_and_round_trip(tmp_path):
    events = generate(Config(minutes=3, seed=2))
    paths = write_files(events, tmp_path)
    # acks for the last messages land in the following minute, hence a 4th file
    assert [p.name[:24] for p in paths] == [
        "events-20261210T090000.0", "events-20261210T090100.0", "events-20261210T090200.0",
        "events-20261210T090300.0"]
    loaded, bad = load_events(tmp_path)
    assert bad == 0
    assert loaded == events


def test_measure_reconciles_and_scores(tmp_path):
    write_files(generate(Config(minutes=10, bad_rate=0.2, seed=4)), tmp_path)
    m = measure(load_events(tmp_path)[0])
    assert m["reconciles"]
    assert m["valid"] + m["quarantined"] == m["sent"]
    assert m["quality"]["none"]["caught"] == 0
    for fault in mt103.REASON_FOR_FAULT:
        assert m["quality"][fault]["catch_rate"] == 1.0
    assert 1000 <= m["ack_latency_ms"]["p50"] <= 2100


def test_measure_counts_uploaded_files_and_ignores_replays(tmp_path):
    paths = write_files(generate(Config(minutes=2, seed=1)), tmp_path)
    (tmp_path / "uploaded").mkdir()
    paths[0].rename(tmp_path / "uploaded" / paths[0].name)
    replay = tmp_path / ("events-replay" + paths[1].name[6:])
    replay.write_text(paths[1].read_text(encoding="utf-8"), encoding="utf-8")
    events, _ = load_events(tmp_path)
    assert len(events) == len(generate(Config(minutes=2, seed=1)))


def test_measure_cli(tmp_path, capsys):
    write_files(generate(Config(minutes=1, bad_rate=0.3)), tmp_path)
    assert measure_main(["--dir", str(tmp_path), "--json"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["reconciles"] is True
    assert measure_main(["--dir", str(tmp_path / "missing")]) == 1


def test_sample_cli(tmp_path, capsys):
    sample_events.main(["--out", str(tmp_path), "--minutes", "2"])
    assert "events in 3 files" in capsys.readouterr().out  # 2 minutes + trailing acks
