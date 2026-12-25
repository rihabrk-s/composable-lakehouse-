import pytest
from pyspark.sql import functions as F

from lakehouse.quality.engine import QualityGateError, enforce_gate, validate
from lakehouse.quality.rules import (
    ForeignKey,
    RuleSet,
    Severity,
    UniqueKey,
    allowed,
    business,
    required,
)

RULES = RuleSet(
    entity="sample",
    rules=(
        required("id"),
        allowed("kind", ("a", "b")),
        business("positive", "amount <= 0"),
        business("small", "amount > 100", Severity.WARN),
    ),
    foreign_keys=(ForeignKey("parent_id", "parents"),),
    unique_key=UniqueKey("id", "version"),
    malformed="broken",
)
SCHEMA = (
    "id string, kind string, amount int, parent_id string, version int, broken boolean"
)


@pytest.fixture
def check(spark):
    parents = spark.createDataFrame([("p1",), ("p1",), (None,)], "parent_id string")
    results = []

    def run(*rows):
        result = validate(spark.createDataFrame(list(rows), SCHEMA), RULES, {"parents": parents})
        results.append(result)
        return result

    yield run
    for result in results:
        result.release()


def errors(result):
    return {row["id"]: row["_errors"] for row in result.rejected.collect()}


def test_valid_row_passes_with_a_result_for_every_rule(check):
    result = check(("1", "a", 5, "p1", 1, False))
    assert result.valid.count() == 1
    assert result.rows_rejected == 0
    assert {r.rule for r in result.results} == {
        "well_formed", "id_required", "kind_allowed", "positive", "small",
        "parent_id_exists_in_parents", "id_unique",
    }  # fmt: skip
    assert {r.status for r in result.results} == {"passed"}


def test_all_broken_rules_of_a_row_are_listed(check):
    result = check(("1", "z", -1, "p9", 1, False))
    assert errors(result) == {"1": ["kind_allowed", "positive", "parent_id_exists_in_parents"]}


def test_warning_keeps_the_row(check):
    result = check(("1", "a", 500, "p1", 1, False))
    assert result.valid.count() == 1
    assert {r.rule: r.status for r in result.results}["small"] == "warning"


def test_missing_reference_is_not_an_orphan(check):
    assert check(("1", "a", 5, None, 1, False)).rows_rejected == 0


def test_latest_duplicate_wins(check):
    result = check(("1", "a", 5, "p1", 1, False), ("1", "b", 6, "p1", 2, False))
    assert [r["kind"] for r in result.valid.collect()] == ["b"]
    assert errors(result) == {"1": ["id_unique"]}


def test_invalid_copy_does_not_displace_a_valid_row(check):
    result = check(("1", "a", 5, "p1", 1, False), ("1", "a", -5, "p1", 2, False))
    assert [r["amount"] for r in result.valid.collect()] == [5]
    assert errors(result) == {"1": ["positive"]}


def test_malformed_row_reports_only_that(check):
    assert errors(check((None, None, None, None, None, True))) == {None: ["well_formed"]}


def test_no_row_is_lost(check):
    rows = [(str(i % 7), "abz"[i % 3], i % 5 - 1, "p1", i, i % 11 == 0) for i in range(100)]
    result = check(*rows)
    assert result.valid.count() + result.rejected.count() == result.rows_checked == 100
    assert result.rejected.where(F.size("_errors") == 0).count() == 0


def test_gate_stops_a_bad_dataset(check):
    result = check(("1", "a", 5, "p1", 1, False), ("2", "z", 5, "p1", 1, False))
    enforce_gate("sample", result, 0.5)
    with pytest.raises(QualityGateError, match="1 of 2"):
        enforce_gate("sample", result, 0.4)
