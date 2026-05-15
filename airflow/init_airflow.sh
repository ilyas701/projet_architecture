#!/bin/bash
# Airflow initialization script

export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}"
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"
export PYSPARK_DRIVER_PYTHON="${PYSPARK_DRIVER_PYTHON:-python3}"
export PATH="/home/airflow/.local/bin:${JAVA_HOME}/bin:${PATH}"

# Initialize Airflow database
echo "Initializing Airflow database..."
airflow db init

# Wait a moment for DB initialization
sleep 5

# Create or reset admin user
echo "Setting up admin user..."
airflow users delete --username admin 2>/dev/null || true
airflow users create \
  --username admin \
  --firstname Admin \
  --lastname Admin \
  --role Admin \
  --email admin@admin.com \
  --password admin123

if [ $? -eq 0 ]; then
  echo "Admin user created successfully!"
else
  echo "Failed to create admin user"
fi

# Start Airflow webserver and scheduler
echo "Starting Airflow webserver and scheduler..."
airflow webserver -D
sleep 10
exec airflow scheduler
