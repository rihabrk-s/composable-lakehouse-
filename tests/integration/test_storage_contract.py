"""Behaviour that every storage adapter must have.

To check a new format, add its name to ``FORMATS``.
"""

import logging
from concurrent.futures import ThreadPoolExecutor

import pytest

from lakehouse.storage import TableNotFoundError, TableRef

FORMATS = ["delta"]
TABLE = TableRef("silver", "sample")


@pytest.fixture(params=FORMATS)
def storage(request, make_context):
    return make_context(storage__format=request.param).storage


@pytest.fixture
def frame(spark):
    return lambda *rows, schema="id int, value string, batch string": spark.createDataFrame(
        list(rows), schema
    )


def rows(storage):
    return sorted(tuple(row) for row in storage.read(TABLE).collect())


def test_missing_table(storage):
    assert not storage.table_exists(TABLE)
    with pytest.raises(TableNotFoundError, match=r"silver\.sample"):
        storage.read(TABLE)


def test_append_and_overwrite(storage, frame):
    storage.write(frame((1, "a", "x")), TABLE)
    storage.write(frame((2, "b", "x")), TABLE)
    assert rows(storage) == [(1, "a", "x"), (2, "b", "x")]
    storage.write(frame((3, "c", "x")), TABLE, mode="overwrite")
    assert rows(storage) == [(3, "c", "x")]


def test_replace_where_touches_only_matching_rows(storage, frame):
    storage.write(frame((1, "a", "x"), (2, "b", "y")), TABLE, partition_by=["batch"])
    for _ in range(2):
        storage.write(frame((3, "c", "y")), TABLE, mode="overwrite", replace_where="batch = 'y'")
    assert rows(storage) == [(1, "a", "x"), (3, "c", "y")]


def test_replace_where_needs_overwrite(storage, frame):
    with pytest.raises(ValueError, match="overwrite"):
        storage.write(frame((1, "a", "x")), TABLE, replace_where="batch = 'x'")


def test_merge_creates_updates_and_inserts(storage, frame):
    storage.merge(frame((1, "a", "x")), TABLE, ["id"])
    storage.merge(frame((1, "A", "y"), (2, "b", "y")), TABLE, ["id"])
    assert rows(storage) == [(1, "A", "y"), (2, "b", "y")]


def test_merge_respects_condition_and_insert_only(storage, frame):
    storage.merge(frame((1, "b", "x")), TABLE, ["id"])
    storage.merge(
        frame((1, "a", "x")), TABLE, ["id"], update_condition="source.value > target.value"
    )
    storage.merge(frame((1, "z", "x"), (2, "n", "x")), TABLE, ["id"], update=False)
    assert rows(storage) == [(1, "b", "x"), (2, "n", "x")]


def test_new_columns_are_added(storage, frame):
    storage.write(frame((1, "a", "x")), TABLE)
    wider = "id int, value string, batch string, extra int"
    storage.write(frame((2, "b", "x", 9), schema=wider), TABLE)
    storage.merge(frame((1, "a", "x", 7), schema=wider), TABLE, ["id"])
    assert rows(storage) == [(1, "a", "x", 7), (2, "b", "x", 9)]


def test_changed_column_type_is_refused(storage, frame):
    storage.write(frame((1, "a", "x")), TABLE)
    with pytest.raises(Exception, match=r"(?i)merge fields|incompatible|cannot|failed"):
        storage.write(
            frame(("one", ["a"], "x"), schema="id string, value array<string>, batch string"), TABLE
        )
    assert rows(storage) == [(1, "a", "x")]


def test_metadata_and_optimize(storage, frame):
    for number in range(4):
        storage.write(frame((number, "a", "x")), TABLE)
    before = storage.get_table_metadata(TABLE)
    assert before.columns == {"id": "int", "value": "string", "batch": "string"}
    assert before.num_files >= 4
    storage.optimize(TABLE, ["id"])
    assert storage.get_table_metadata(TABLE).num_files < before.num_files
    assert len(rows(storage)) == 4


def test_conflicting_merges_are_retried(make_context, frame, caplog):
    storage = make_context(storage__commit_retries=20).storage
    storage.write(frame((1, "0", "x")), TABLE)

    def merge(number):
        storage.merge(frame((1, str(number), "x"), (number, "new", "x")), TABLE, ["id"])

    with caplog.at_level(logging.WARNING), ThreadPoolExecutor(4) as pool:
        list(pool.map(merge, range(2, 14)))
    assert {row[0] for row in rows(storage)} == set(range(1, 14))
    assert "Concurrent commit, retrying" in caplog.messages, "no conflict was provoked"
