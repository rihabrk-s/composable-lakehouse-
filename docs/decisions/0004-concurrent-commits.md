# 0004: Delta commits use conditional writes on object storage

**Status:** accepted

**Context.** The batch and streaming drivers are separate processes that write to
the same tables. A Delta commit creates the next numbered log file, and must fail
if another writer has created that file first. Delta's default S3 log store
guarantees this only inside a single driver. With two drivers, the second
silently overwrites the first and its rows disappear.

This was observed here: of two drivers that appended eight commits each, one
ended with seven. No error was raised.

Hadoop 3.4.2 has the setting `fs.s3a.create.conditional.enabled`, on by default,
but it does not help. It only allows conditional writes for callers of the newer
`createFile()` API, and Delta calls `create()`.

**Decision.** `S3ConditionalWriteLogStore` (about 40 lines of Java, compiled into
the Spark image) uploads log files with `If-None-Match: *`. MinIO then refuses the
second creation, Delta sees a normal commit conflict, and the storage adapter
retries. Delta offers `spark.delta.logStore.s3a.impl` for this purpose.

**Alternatives.**
- *Delta's DynamoDB log store:* needs another service only for locking.
- *One writer per table:* would split Silver into batch and streaming copies.

**Consequences.**
- `tests/integration/test_concurrent_commits.py` checks that a log file cannot be
  created twice, and that two parallel drivers lose nothing. The first check is
  the reliable one: the second depends on timing.
- Every program that writes to these tables must use the project's Spark image.
  Another Delta writer without this log store could overwrite commits again.
