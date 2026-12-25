import re
from itertools import combinations
from pathlib import Path

import pytest
import yaml

from lakehouse.serving.setup import SERVED_TABLES
from lakehouse.serving.trino import TrinoError, register_tables
from lakehouse.storage.base import TableRef

DASHBOARD = yaml.safe_load(
    (Path(__file__).parents[2] / "config" / "dashboard.yaml").read_text(encoding="utf-8")
)
CARDS = [(tab["name"], card) for tab in DASHBOARD["tabs"] for card in tab["cards"]]


def test_dashboard_only_reads_registered_tables():
    served = {f"{table.layer}.{table.name}" for table in SERVED_TABLES}
    for _, card in CARDS:
        used = set(re.findall(r"\b(?:bronze|silver|gold|governance)\.\w+", card.get("sql", "")))
        assert used <= served, card.get("name")


def test_cards_fit_the_grid_without_overlap():
    for _, card in CARDS:
        _, column, width, _ = card["at"]
        assert column + width <= 24
    for (tab, one), (other_tab, two) in combinations(CARDS, 2):
        if tab != other_tab:
            continue
        (r1, c1, w1, h1), (r2, c2, w2, h2) = one["at"], two["at"]
        apart = r1 + h1 <= r2 or r2 + h2 <= r1 or c1 + w1 <= c2 or c2 + w2 <= c1
        assert apart, (one.get("name"), two.get("name"))


class FakeTrino:
    def __init__(self, error=None):
        self.error = error
        self.calls = []

    def execute(self, sql):
        if "information_schema" in sql:
            return [["silver", "orders"]]
        self.calls.append(sql)
        if self.error and "gold" in sql and sql.startswith("CALL"):
            raise TrinoError(self.error)
        return []


TABLES = [TableRef("silver", "orders"), TableRef("silver", "products"), TableRef("gold", "sales")]


def test_only_unknown_tables_are_registered_and_missing_ones_returned():
    trino = FakeTrino("No transaction log found in location s3://x")
    assert register_tables(trino, "s3a://lake/", TABLES) == [TableRef("gold", "sales")]
    calls = [sql for sql in trino.calls if sql.startswith("CALL")]
    assert len(calls) == 2
    assert "'s3://lake/silver/products'" in calls[0]


def test_other_errors_are_not_hidden():
    with pytest.raises(TrinoError):
        register_tables(FakeTrino("Access denied"), "s3a://lake", TABLES)
