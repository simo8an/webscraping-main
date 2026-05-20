#!/bin/bash
# scripts/entrypoint.sh
set -e

echo "=== News Pipeline Container Starting ==="

# Verify Java is available
echo "→ Java version: $(java -version 2>&1 | head -1)"

# Verify Spark is available
echo "→ Spark version: $("${SPARK_HOME}/bin/spark-submit" --version 2>&1 | head -1)"

# Clean stale PID files to prevent gunicorn crash loops
rm -f /opt/airflow/airflow-webserver.pid /opt/airflow/airflow-scheduler.pid

# Handle different commands
case "$1" in
  "init")
    echo "→ Initializing Airflow database..."
    airflow db init

    echo "→ Creating Airflow admin user..."
    airflow users create \
      --username admin \
      --firstname Admin \
      --lastname User \
      --role Admin \
      --email admin@newspipeline.local \
      --password admin || echo "User already exists"

    echo "→ Creating Spark connection in Airflow..."
    airflow connections add 'spark_local' \
      --conn-type 'spark' \
      --conn-host 'local' \
      --conn-extra '{"spark-home": "/opt/spark"}' || echo "Connection already exists"

    echo "✓ Airflow initialization complete"
    ;;

  "webserver")
    echo "→ Starting Streamlit dashboard in background..."
    nohup streamlit run /opt/airflow/project/visualization/dashboard.py \
      --server.port 8501 \
      --server.address 0.0.0.0 \
      --server.headless true \
      > /opt/airflow/logs/streamlit.log 2>&1 &

    echo "→ Starting Airflow webserver..."
    exec airflow webserver
    ;;

  "scheduler")
    echo "→ Starting Airflow scheduler..."
    exec airflow scheduler
    ;;

  *)
    echo "→ Running command: $@"
    exec "$@"
    ;;
esac