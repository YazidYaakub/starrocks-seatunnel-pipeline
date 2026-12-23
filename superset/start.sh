#!/bin/sh
# Prepare the metadata database and an admin user, then serve Superset on 8088.
set -e
superset db upgrade
superset fab create-admin --username admin --firstname Demo --lastname Admin \
  --email admin@example.com --password "${SUPERSET_ADMIN_PASSWORD}" || true
superset init
exec gunicorn --bind 0.0.0.0:8088 --workers 2 --timeout 120 "superset.app:create_app()"
