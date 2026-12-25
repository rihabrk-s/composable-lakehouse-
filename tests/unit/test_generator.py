import csv
import json
from datetime import date, datetime, timezone

from lakehouse.ingestion.generator import generate_batch, master_data
from lakehouse.streaming.event_generator import EventSimulator, Imperfections

SMALL = {"customers": 20, "products": 10, "orders_per_day": 50}
NOW = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)


def files(directory):
    return {path.name: path.read_text() for path in directory.iterdir()}


def test_same_seed_gives_identical_files(tmp_path):
    for name in ("a", "b"):
        generate_batch(tmp_path / name, date(2026, 1, 2), seed=7, **SMALL)
    generate_batch(tmp_path / "c", date(2026, 1, 2), seed=8, **SMALL)
    first, second, other = (files(tmp_path / name / "2026-01-02") for name in "abc")
    assert first == second
    assert first["orders.csv"] != other["orders.csv"]


def test_a_day_is_the_same_in_every_batch(tmp_path):
    """Batches may overlap without contradicting each other."""

    def orders_of(batch, days):
        generate_batch(tmp_path, batch, days=days, defect_rate=0, **SMALL)
        with (tmp_path / batch.isoformat() / "orders.csv").open() as file:
            return {r["order_id"]: r for r in csv.DictReader(file) if "20260101" in r["order_id"]}

    alone = orders_of(date(2026, 1, 1), 1)
    assert len(alone) == 50
    assert alone == orders_of(date(2026, 1, 2), 2)


def test_manifest_counts_match_the_files(tmp_path):
    manifest = generate_batch(tmp_path, date(2026, 1, 2), defect_rate=0.2, **SMALL)
    for entity in manifest["entities"].values():
        lines = (tmp_path / "2026-01-02" / entity["file"]).read_text().splitlines()
        header = 1 if entity["file"].endswith(".csv") else 0
        assert len(lines) - header == entity["rows"]
        assert entity["rows"] - entity["valid_rows"] == sum(entity["defects"].values())


def simulate(count, **rates):
    simulator = EventSimulator(3, master_data(1, 20, 10), Imperfections(**rates))
    return [message for _ in range(count) for message in simulator.messages(NOW)]


def test_simulated_events_are_reproducible_and_complete():
    messages = simulate(400)
    assert messages == simulate(400)
    events = [json.loads(m.value) for m in messages]
    assert len({e["event_id"] for e in events}) == 400
    assert {e["event_type"] for e in events} == {
        "order_created", "order_updated", "order_cancelled", "payment_completed", "payment_failed",
    }  # fmt: skip
    assert all(m.key == e["order_id"] for m, e in zip(messages, events))


def test_an_order_starts_with_its_creation():
    seen = set()
    for message in simulate(300):
        if message.event_type == "order_created":
            seen.add(message.key)
        assert message.key in seen


def test_imperfections_are_simulated():
    kinds = {m.kind for m in simulate(300, duplicate_rate=0.1, late_rate=0.2, malformed_rate=0.1)}
    assert kinds == {"normal", "duplicate", "late", "malformed"}
