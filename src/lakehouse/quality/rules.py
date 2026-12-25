"""Declarative data-quality rules.

A rule is a SQL expression that is true for a bad row, so rules are plain data:
they can be listed, documented and tested without a Spark session.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from enum import Enum


class Severity(str, Enum):
    """What happens to a row that breaks a rule."""

    REJECT = "reject"  # kept out of Silver, stored in governance.rejected_records
    WARN = "warn"  # accepted, counted


@dataclass(frozen=True)
class Rule:
    """A row-level check. A NULL result counts as "not violated"."""

    name: str
    kind: str
    violation: str
    severity: Severity = Severity.REJECT


@dataclass(frozen=True)
class ForeignKey:
    """Values of ``column`` must exist in the same-named key of ``references``."""

    column: str
    references: str
    severity: Severity = Severity.REJECT

    @property
    def name(self) -> str:
        """Rule name used in results."""
        return f"{self.column}_exists_in_{self.references}"


@dataclass(frozen=True)
class UniqueKey:
    """One row per ``column``; the row with the highest ``latest_by`` is kept."""

    column: str
    latest_by: str

    @property
    def name(self) -> str:
        """Rule name used in results."""
        return f"{self.column}_unique"


@dataclass(frozen=True)
class RuleSet:
    """All checks for one dataset."""

    entity: str
    rules: tuple[Rule, ...]
    foreign_keys: tuple[ForeignKey, ...] = ()
    unique_key: UniqueKey | None = None
    # True for a row that could not be parsed. Other rules are skipped for it.
    malformed: str | None = field(default=None)


def required(column: str, when: str | None = None) -> Rule:
    """``column`` must have a value (optionally only for rows matching ``when``)."""
    condition = f"{column} IS NULL"
    return Rule(
        f"{column}_required", "required", f"({when}) AND {condition}" if when else condition
    )


def castable(column: str, raw: str) -> Rule:
    """``raw`` holds a value, but it could not be converted to the typed ``column``."""
    return Rule(f"{column}_type", "type", f"{raw} IS NOT NULL AND {column} IS NULL")


def null_monitor(column: str, raw: str) -> Rule:
    """Count missing values of an optional column."""
    return Rule(f"{column}_nulls", "null_monitoring", f"{raw} IS NULL", Severity.WARN)


def allowed(column: str, values: Sequence[str]) -> Rule:
    """``column`` must be one of ``values``."""
    listed = ", ".join(f"'{value}'" for value in values)
    return Rule(f"{column}_allowed", "business", f"{column} NOT IN ({listed})")


def business(name: str, violation: str, severity: Severity = Severity.REJECT) -> Rule:
    """A domain rule written directly as a violation expression."""
    return Rule(name, "business", violation, severity)
