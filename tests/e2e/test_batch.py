"""Landing files to Gold, compared with what the generator planned."""

import shutil
from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from lakehouse.governance.contracts import SchemaValidationError
from lakehouse.governance.report import IncompleteRunError, report_run
from lakehouse.ingestion.bronze import ingest_entity
from lakehouse.ingestion.generator import generate_batch
from lakehouse.processing.gold import GOLD_TABLES, build_gold
from lakehouse.processing.silver import transform_entity
from lakehouse.quality.engine import QualityGateError
from lakehouse.storage.tables import (
    LINEAGE,
    PIPELINE_RUNS,
    QUALITY_RESULTS,
    REJECTED_RECORDS,
    bronze,
    gold,
    silver,
)

DAY = date(2026, 1, 3)
BATCH = DAY.isoformat()
SIZE = {"customers": 60, "products": 60, "orders_per_day": 60}
ENTITIES = ("customers", "products", "orders", "order_items", "payments")


def run(context, batch=BATCH):
    for entity in ENTITIES:
        ingest_entity(context, entity, batch)
    for entity in ENTITIES:
        transform_entity(context, entity, batch)
    build_gold(context, batch)


def snapshot(context):
    """Contents of all business tables, without technical columns."""
    tables = [silver(e) for e in ENTITIES] + [gold(name) for name in GOLD_TABLES]
    result = {}
    for table in tables:
        df = context.storage.read(table)
        columns = [c for c in df.columns if not c.startswith("_")]
        result[str(table)] = sorted(map(str, df.select(columns).collect()))
    return result


def test_batch_pipeline_end_to_end(context):
    landing = context.config.get("batch.landing_dir")
    manifest = generate_batch(landing, DAY, days=2, defect_rate=0.15, **SIZE)
    run(context)
    storage = context.storage

    # Bronze keeps every line; Silver keeps exactly the valid ones.
    for entity, expected in manifest["entities"].items():
        assert storage.read(bronze(entity)).count() == expected["rows"], entity
        assert storage.read(silver(entity)).count() == expected["valid_rows"], entity

        # Each planned defect was caught by the intended rule.
        reasons = (
            storage.read(REJECTED_RECORDS)
            .where(F.col("entity") == entity)
            .select(F.explode("reasons").alias("rule"))
            .groupBy("rule").count().collect()
        )  # fmt: skip
        found = {row["rule"]: row["count"] for row in reasons}
        assert {rule: found.get(rule) for rule in expected["defects"]} == expected["defects"]

    # Gold agrees with a calculation made directly on the generated orders.
    sales = storage.read(gold("daily_sales")).orderBy("order_date").collect()
    assert [row["orders_count"] for row in sales] == [60, 60]
    active = storage.read(silver("orders")).where("status <> 'cancelled'")
    assert sum(r["revenue"] for r in sales) == active.agg(F.sum("total_amount")).first()[0]
    assert sum(r["revenue"] for r in sales) > Decimal(0)

    # Execution, quality and lineage were recorded, and the report is satisfied.
    report_run(context, BATCH)
    assert storage.read(PIPELINE_RUNS).where("status = 'success'").count() == 15
    assert storage.read(QUALITY_RESULTS).where("kind = 'reconciliation'").count() == 4
    assert storage.read(LINEAGE).where("output = 'gold.daily_sales'").count() == 2

    # Running the batch again changes nothing.
    before = snapshot(context)
    rejected = storage.read(REJECTED_RECORDS).count()
    run(context)
    assert snapshot(context) == before
    assert storage.read(REJECTED_RECORDS).count() == rejected
    assert storage.read(bronze("orders")).count() == manifest["entities"]["orders"]["rows"]


def test_missing_column_stops_the_batch_and_is_recorded(context, tmp_path):
    generate_batch(tmp_path / "landing", DAY, **SIZE)
    path = tmp_path / "landing" / BATCH / "customers.csv"
    path.write_text(path.read_text().replace("email", "e_mail", 1))
    with pytest.raises(SchemaValidationError, match="email"):
        ingest_entity(context, "customers", BATCH)
    failed = context.storage.read(PIPELINE_RUNS).collect()
    assert [(r["step"], r["status"]) for r in failed] == [("bronze_customers", "failed")]
    assert "email" in failed[0]["error"]


def test_new_source_column_reaches_bronze_only(context, tmp_path):
    generate_batch(tmp_path / "landing", DAY, defect_rate=0, **SIZE)
    path = tmp_path / "landing" / BATCH / "customers.csv"
    header, *lines = path.read_text().splitlines()
    path.write_text("\n".join([f"{header},loyalty", *(f"{line},gold" for line in lines)]) + "\n")
    ingest_entity(context, "customers", BATCH)
    transform_entity(context, "customers", BATCH)
    assert "loyalty" in context.storage.read(bronze("customers")).columns
    assert "loyalty" not in context.storage.read(silver("customers")).columns
    assert context.storage.read(silver("customers")).count() == 60


def test_gate_stops_a_mostly_invalid_file(make_context, tmp_path):
    context = make_context(batch__max_rejection_rate=0.05)
    generate_batch(tmp_path / "landing", DAY, defect_rate=0.5, **SIZE)
    ingest_entity(context, "customers", BATCH)
    with pytest.raises(QualityGateError):
        transform_entity(context, "customers", BATCH)
    assert not context.storage.table_exists(silver("customers"))
    assert context.storage.read(REJECTED_RECORDS).count() == 30  # kept for investigation
    with pytest.raises(IncompleteRunError, match="silver_customers"):
        report_run(context, BATCH)


def test_replaying_an_old_batch_keeps_newer_state(context, tmp_path):
    generate_batch(tmp_path / "landing", DAY, defect_rate=0, **SIZE)
    old, new = tmp_path / "landing" / BATCH, tmp_path / "landing" / "2026-01-04"
    shutil.copytree(old, new)
    header, first, *_ = (old / "customers.csv").read_text().splitlines()
    values = dict(zip(header.split(","), first.split(",")))
    values |= {"city": "Tangier", "updated_at": "2026-01-04T00:00:00Z"}
    (new / "customers.csv").write_text(f"{header}\n{','.join(values.values())}\n")
    for batch in (BATCH, "2026-01-04", BATCH):
        ingest_entity(context, "customers", batch)
        transform_entity(context, "customers", batch)
    row = context.storage.read(silver("customers")).where(
        F.col("customer_id") == values["customer_id"]
    )
    assert row.first()["city"] == "Tangier"
