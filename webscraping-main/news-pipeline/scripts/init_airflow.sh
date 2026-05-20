#!/bin/bash
# scripts/init_airflow.sh
# Initialize Airflow database and create admin user
set -e

echo "=== Initializing Airflow ==="

echo "→ Initializing Airflow database..."
airflow db init

echo "→ Creating Airflow admin user..."
airflow users create \
  --username admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@newspipeline.local \
  --password admin 2>/dev/null || echo "User already exists"

echo "→ Creating Spark connection..."
airflow connections add 'spark_local' \
  --conn-type 'spark' \
  --conn-host 'local' \
  --conn-extra '{"spark-home": "/opt/spark"}' 2>/dev/null || echo "Connection already exists"

echo "✓ Airflow initialization complete"