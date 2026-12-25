# 0002: Version matrix

**Status:** accepted, December 2026

| Component | Version | Why this one |
|---|---|---|
| Spark | 4.1.4 | Latest maintenance release of a line that Delta documents as supported |
| Delta Lake | 4.3.1 (`delta-spark_4.1_2.13`) | Artifact built for Spark 4.1 |
| Scala / Java | 2.13 / 17 | Set by the Spark image |
| Python | 3.10 | Version in the Spark image; Airflow has a matching image |
| Hadoop S3A | 3.4.2 | Must equal the Hadoop version inside Spark 4.1.4 |
| AWS SDK | 2.29.52 | Version that Hadoop 3.4.2 declares |
| kafka-clients | 3.9.1 | Version that Spark 4.1.4 is built against |
| Kafka broker | 4.2.1 | KRaft only; accepts 3.x clients |
| Airflow | 3.3.2 | Last minor line that still has a Python 3.10 image |
| PostgreSQL | 17 | Supported by Airflow 3.3 |

**Consequences.**
- Spark 4.2 and 4.3 exist, but Delta's published compatibility table did not
  list them when this was written.
- The Python minor version must match between driver and workers. That is why
  Airflow uses its Python 3.10 image, and why it copies Java and Spark from the
  project's Spark image instead of installing its own.
- Connector jars are pinned by SHA-256 in the Dockerfile. To upgrade, change the
  version and checksum together and run the whole test suite.
