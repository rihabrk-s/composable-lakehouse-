"""Evaluation of rule sets on DataFrames, shared by batch and streaming."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from pyspark.sql import Window
from pyspark.sql import functions as F

from lakehouse.quality.rules import RuleSet, Severity
from lakehouse.storage.base import StorageAdapter
from lakehouse.storage.tables import QUALITY_RESULTS

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, SparkSession

logger = logging.getLogger(__name__)

WELL_FORMED = "well_formed"
_RESULT_SCHEMA = (
    "run_id string, pipeline string, entity string, batch_id string, rule string, kind string, "
    "severity string, rows_checked bigint, rows_violating bigint, violation_rate double, "
    "status string, checked_at timestamp"
)


class QualityGateError(RuntimeError):
    """Too many rows were rejected for the result to be trusted."""


@dataclass(frozen=True)
class RuleResult:
    """Outcome of one rule on one dataset."""

    rule: str
    kind: str
    severity: str
    rows_checked: int
    rows_violating: int

    @property
    def violation_rate(self) -> float:
        """Share of rows that broke the rule."""
        return self.rows_violating / self.rows_checked if self.rows_checked else 0.0

    @property
    def status(self) -> str:
        """``passed``, ``warning`` or ``failed``."""
        if self.rows_violating == 0:
            return "passed"
        return "failed" if self.severity == Severity.REJECT.value else "warning"


@dataclass
class ValidationResult:
    """Rows split by validity, with one result per rule.

    Both frames read a cached copy of the evaluated rows: call :meth:`release`
    when they have been written.
    """

    valid: DataFrame
    rejected: DataFrame  # has a ``_errors`` array with the names of broken rules
    results: list[RuleResult]
    rows_checked: int
    rows_rejected: int
    _cached: DataFrame

    @property
    def rejection_rate(self) -> float:
        """Share of rows that were rejected."""
        return self.rows_rejected / self.rows_checked if self.rows_checked else 0.0

    def release(self) -> None:
        """Free the cached rows."""
        self._cached.unpersist()


def _names_of(violations: list[tuple[str, Column]]) -> Column:
    """Array with the names of the violated rules of a row."""
    if not violations:
        return F.array().cast("array<string>")
    return F.filter(
        F.array(*[F.when(F.coalesce(bad, F.lit(False)), F.lit(name)) for name, bad in violations]),
        lambda name: name.isNotNull(),
    )


def validate(
    df: DataFrame, ruleset: RuleSet, references: Mapping[str, DataFrame] | None = None
) -> ValidationResult:
    """Evaluate ``ruleset`` on ``df`` and split valid from rejected rows.

    ``references`` maps the entity of each foreign key to a DataFrame holding
    the referenced column. Every rule yields a result, including those that no
    row broke. Uniqueness is judged among otherwise valid rows only, so an
    invalid copy never displaces a valid one.
    """
    references = references or {}
    input_columns = df.columns
    is_parsed = ~F.coalesce(F.expr(ruleset.malformed or "false"), F.lit(False))
    by_severity: dict[Severity, list[tuple[str, Column]]] = {s: [] for s in Severity}
    described: list[tuple[str, str, Severity]] = []

    if ruleset.malformed:
        by_severity[Severity.REJECT].append((WELL_FORMED, ~is_parsed))
        described.append((WELL_FORMED, "schema", Severity.REJECT))

    for rule in ruleset.rules:
        by_severity[rule.severity].append((rule.name, is_parsed & F.expr(rule.violation)))
        described.append((rule.name, rule.kind, rule.severity))

    for key in ruleset.foreign_keys:
        found = f"_found_{key.name}"
        known = (
            references[key.references]
            .select(F.col(key.column).alias(f"_ref_{key.name}"))
            .where(F.col(f"_ref_{key.name}").isNotNull())
            .distinct()
            .withColumn(found, F.lit(True))
        )
        df = df.join(known, df[key.column] == known[f"_ref_{key.name}"], "left")
        is_orphan = is_parsed & F.col(key.column).isNotNull() & F.col(found).isNull()
        by_severity[key.severity].append((key.name, is_orphan))
        described.append((key.name, "referential_integrity", key.severity))

    checked = df.withColumn("_errors", _names_of(by_severity[Severity.REJECT])).withColumn(
        "_warnings", _names_of(by_severity[Severity.WARN])
    )

    if ruleset.unique_key:
        unique = ruleset.unique_key
        is_clean = F.size("_errors") == 0
        window = Window.partitionBy(F.col(unique.column), is_clean).orderBy(
            F.col(unique.latest_by).desc_nulls_last()
        )
        checked = (
            checked.withColumn("_rank", F.row_number().over(window))
            .withColumn(
                "_errors",
                F.when(is_clean & (F.col("_rank") > 1), F.array(F.lit(unique.name))).otherwise(
                    F.col("_errors")
                ),
            )
            .drop("_rank")
        )
        described.append((unique.name, "duplicate", Severity.REJECT))

    checked = checked.select(*input_columns, "_errors", "_warnings").persist()
    source = {Severity.REJECT: "_errors", Severity.WARN: "_warnings"}
    counts = checked.agg(
        F.count(F.lit(1)).alias("total"),
        F.count_if(F.size("_errors") > 0).alias("rejected"),
        *[
            F.count_if(F.array_contains(source[severity], name)).alias(f"rule_{i}")
            for i, (name, _, severity) in enumerate(described)
        ],
    ).first()
    assert counts is not None

    return ValidationResult(
        valid=checked.where(F.size("_errors") == 0).drop("_errors", "_warnings"),
        rejected=checked.where(F.size("_errors") > 0).drop("_warnings"),
        results=[
            RuleResult(name, kind, severity.value, counts["total"], counts[f"rule_{i}"])
            for i, (name, kind, severity) in enumerate(described)
        ],
        rows_checked=counts["total"],
        rows_rejected=counts["rejected"],
        _cached=checked,
    )


def store_results(
    spark: SparkSession,
    storage: StorageAdapter,
    results: list[RuleResult],
    *,
    run_id: str,
    pipeline: str,
    entity: str,
    batch_id: str,
) -> None:
    """Append rule results to ``governance.quality_results`` and log violations."""
    now = datetime.now(timezone.utc)
    rows = [
        (
            run_id, pipeline, entity, batch_id, r.rule, r.kind, r.severity, r.rows_checked,
            r.rows_violating, r.violation_rate, r.status, now,
        )
        for r in results
    ]  # fmt: skip
    if not rows:
        return
    storage.write(spark.createDataFrame(rows, _RESULT_SCHEMA), QUALITY_RESULTS)
    for result in results:
        if result.rows_violating:
            logger.warning(
                "Quality rule violated",
                extra={
                    "entity": entity, "batch_id": batch_id, "rule": result.rule,
                    "severity": result.severity, "rows_violating": result.rows_violating,
                },
            )  # fmt: skip


def enforce_gate(entity: str, result: ValidationResult, max_rejection_rate: float) -> None:
    """Fail when a larger share of rows than allowed was rejected."""
    if result.rejection_rate > max_rejection_rate:
        raise QualityGateError(
            f"{entity}: {result.rows_rejected} of {result.rows_checked} rows rejected "
            f"({result.rejection_rate:.1%}), more than the {max_rejection_rate:.1%} allowed"
        )
