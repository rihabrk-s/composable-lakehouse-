# 0003: MinIO is compiled from source

**Status:** accepted, December 2026

**Context.** MinIO stopped publishing community images and binaries in October
2025, and `minio/minio` can no longer be pulled from Docker Hub. The source
repository is archived.

**Decision.** `infrastructure/minio/Dockerfile` compiles the last community
release, `RELEASE.2025-10-15T17-29-55Z`. Go verifies the source against its
public checksum database.

**Alternatives.** Rebuilt images from third parties were rejected because the
project would have to trust an unknown publisher. Another object store would
change the agreed technology stack.

**Consequences.**
- The first build takes a few minutes longer.
- This release gets no security fixes. That is acceptable for a local
  demonstration that listens on 127.0.0.1 only, and not for production.
- Only the S3 API is used, so another S3-compatible store can replace MinIO. It
  must support conditional writes (see [0004](0004-concurrent-commits.md)).
