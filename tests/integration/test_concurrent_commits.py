"""Batch and streaming drivers are separate processes that commit to the same
tables on object storage. These tests prove that commits cannot be lost."""

import subprocess
import sys

import pytest

from lakehouse.storage.delta import DeltaStorageAdapter
from lakehouse.storage.tables import silver

pytestmark = pytest.mark.services

WRITER = """
import sys
from lakehouse.common.spark import build_session
from lakehouse.storage.delta import DeltaStorageAdapter
from lakehouse.storage.tables import silver
root, writer = sys.argv[1:]
spark = build_session("writer", {"spark.master": "local[1]", "spark.ui.enabled": "false"})
storage = DeltaStorageAdapter(spark, root, commit_retries=10, commit_backoff_seconds=0.2)
for number in range(8):
    row = spark.createDataFrame([(writer, number)], "writer string, n int")
    storage.write(row, silver("shared"))
"""


@pytest.fixture
def log_store(spark):
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    store = getattr(jvm, spark.conf.get("spark.delta.logStore.s3a.impl"))(conf)

    def write(path, *lines, overwrite=False):
        target = jvm.org.apache.hadoop.fs.Path(path)
        store.write(target, jvm.java.util.ArrayList(list(lines)).iterator(), overwrite, conf)
        return [status.getPath().getName() for status in iterate(store.listFrom(target, conf))]

    return write


def iterate(java_iterator):
    while java_iterator.hasNext():
        yield java_iterator.next()


def test_a_log_file_can_be_created_only_once(spark, s3_root, log_store):
    path = f"{s3_root}/_delta_log/00000000000000000001.json"
    assert log_store(path, "first") == ["00000000000000000001.json"]
    with pytest.raises(Exception, match="FileAlreadyExistsException"):
        log_store(path, "second")
    assert spark.read.text(path).collect()[0][0] == "first"

    log_store(path, "first")  # our own upload, repeated after a lost response
    log_store(path, "replaced", overwrite=True)
    assert spark.read.text(path).collect()[0][0] == "replaced"


def test_two_drivers_lose_no_commits(spark, s3_root):
    storage = DeltaStorageAdapter(spark, s3_root)
    storage.write(spark.createDataFrame([], "writer string, n int"), silver("shared"))
    writers = [
        subprocess.Popen(
            [sys.executable, "-c", WRITER, s3_root, name],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        for name in ("batch", "stream")
    ]  # fmt: skip
    outputs = [writer.communicate(timeout=240)[0] for writer in writers]
    assert [writer.returncode for writer in writers] == [0, 0], outputs
    stored = storage.read(silver("shared")).groupBy("writer").count().collect()
    counts = {row["writer"]: row["count"] for row in stored}
    assert counts == {"batch": 8, "stream": 8}
    assert storage.get_table_metadata(silver("shared")).version == "16"
