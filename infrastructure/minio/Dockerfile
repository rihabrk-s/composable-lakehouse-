# syntax=docker/dockerfile:1
#
# MinIO stopped publishing community images and binaries in October 2025, so
# the last community release is compiled from source. The Go checksum database
# verifies the module. See docs/decisions/0003-minio-from-source.md.
FROM golang:1.25-alpine AS build
# Pseudo-version of tag RELEASE.2025-10-15T17-29-55Z (commit 9e49d5e7a648).
ARG MINIO_VERSION=v0.0.0-20251015172955-9e49d5e7a648
ARG MINIO_RELEASE=RELEASE.2025-10-15T17-29-55Z
RUN CGO_ENABLED=0 go install -trimpath \
      -ldflags "-s -w -X github.com/minio/minio/cmd.ReleaseTag=${MINIO_RELEASE} -X github.com/minio/minio/cmd.Version=2025-10-15T17:29:55Z" \
      "github.com/minio/minio@${MINIO_VERSION}"

FROM alpine:3.22
RUN addgroup -S -g 1000 minio && adduser -S -u 1000 -G minio minio \
    && mkdir /data && chown minio:minio /data
COPY --from=build /go/bin/minio /usr/local/bin/minio
USER minio
VOLUME /data
EXPOSE 9000 9001
ENTRYPOINT ["minio"]
CMD ["server", "/data", "--console-address", ":9001"]
