# 0007: A small PySpark quality framework instead of Great Expectations

**Status:** accepted

**Context.** Rules must split rows into valid and rejected, name every broken rule
per row, and work the same on a batch and on a streaming micro-batch.

**Decision.** `lakehouse.quality` holds rules as SQL expressions and evaluates all
of them in one pass.

**Why.** Great Expectations is made to judge whole datasets. Routing single rows
to a rejection table would need extra code around it, and it adds a large
dependency to the Spark image.

**Consequences.** There is no ready-made report site. Results are ordinary tables
(`governance.quality_results`), shown in Grafana.
