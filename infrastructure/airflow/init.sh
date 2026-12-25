#!/bin/bash
# One-off preparation: folder ownership, database schema and admin user.
set -euo pipefail

mkdir -p /opt/airflow/logs /opt/lakehouse/data/landing
chown -R "${AIRFLOW_UID}:0" /opt/airflow/logs /opt/lakehouse/data/landing
# Spark workers read the landing files under another user id.
chmod -R a+rX /opt/lakehouse/data/landing

# The image's entrypoint migrates the database and creates the user from the
# _AIRFLOW_* variables before it runs the command.
exec /entrypoint airflow version
