import pytest

from lakehouse.governance import lineage
from lakehouse.governance.contracts import CONTRACTS, SchemaValidationError
from lakehouse.processing.gold import GOLD_TABLES
from lakehouse.quality.rulesets import batch_ruleset, event_ruleset


def test_missing_column_breaks_the_contract():
    received = [c for c in CONTRACTS["orders"].columns if c != "status"]
    with pytest.raises(SchemaValidationError, match="status"):
        CONTRACTS["orders"].check_columns(received)


def test_new_column_is_reported_not_refused():
    check = CONTRACTS["orders"].check_columns([*CONTRACTS["orders"].columns, "coupon"])
    assert check.unexpected == ("coupon",)


@pytest.mark.parametrize("entity", CONTRACTS)
def test_rule_names_are_unique_per_entity(entity):
    names = [rule.name for rule in batch_ruleset(entity).rules]
    assert len(names) == len(set(names))


def test_event_rule_names_are_unique():
    names = [rule.name for rule in event_ruleset().rules]
    assert len(names) == len(set(names))


def test_every_gold_table_has_lineage():
    declared = {output for step in lineage.STEPS for output in step.outputs}
    assert {f"gold.{name}" for name in GOLD_TABLES} <= declared


def test_every_input_is_produced_by_a_step_or_is_external():
    outputs = {output for step in lineage.STEPS for output in step.outputs}
    inputs = {source for step in lineage.STEPS for source in step.inputs}
    assert {i for i in inputs - outputs if not i.startswith(("landing.", "kafka."))} == set()
