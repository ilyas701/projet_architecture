"""
Spark Job Wrapper for Airflow
Provides functions to execute Spark jobs from Airflow
"""
import subprocess
import logging
import os
import shutil
from pathlib import Path

logger = logging.getLogger(__name__)


def _validate_spark_runtime():
    """
    Fail early when the Airflow container is missing runtime dependencies
    required by PySpark's spark-submit wrapper.
    """
    missing = []

    spark_submit = shutil.which("spark-submit")

    if not spark_submit:
        missing.append("spark-submit")

    if not shutil.which("ps"):
        missing.append("ps (install procps)")

    java_home = os.getenv("JAVA_HOME")
    java_from_path = shutil.which("java")
    java_from_home = (
        Path(java_home) / "bin" / ("java.exe" if os.name == "nt" else "java")
        if java_home
        else None
    )

    if not java_home and not java_from_path:
        missing.append("JAVA_HOME or java on PATH")
    elif java_home and java_from_home and not java_from_home.exists() and not java_from_path:
        missing.append(f"valid JAVA_HOME (current value: {java_home})")

    if missing:
        raise RuntimeError(
            "Airflow container is missing Spark runtime dependencies: "
            + ", ".join(missing)
            + ". Rebuild/recreate the Airflow service so airflow/Dockerfile installs "
            + "openjdk-17-jre-headless and procps."
        )


def submit_spark_job(job_name: str, job_script: str, args: list = None):
    """
    Submit a Spark job using spark-submit
    
    Args:
        job_name: Name of the Spark job
        job_script: Path to the Python script to execute
        args: List of arguments to pass to the script
    
    Returns:
        bool: True if job succeeded, False otherwise
    """
    
    _validate_spark_runtime()

    spark_master = os.getenv("SPARK_MASTER", "spark://spark-master:7077")
    pyspark_python = os.getenv("PYSPARK_PYTHON", "python3")
    pyspark_driver_python = os.getenv("PYSPARK_DRIVER_PYTHON", "python3")
    
    # Build spark-submit command
    cmd = [
        shutil.which("spark-submit") or "spark-submit",
        "--master", spark_master,
        "--deploy-mode", "client",
        "--name", job_name,
        "--conf", "spark.sql.shuffle.partitions=4",
        "--conf", "spark.sql.adaptive.enabled=true",
        "--conf", f"spark.pyspark.python={pyspark_python}",
        "--conf", f"spark.pyspark.driver.python={pyspark_driver_python}",
        "--conf", f"spark.executorEnv.PYSPARK_PYTHON={pyspark_python}",
        "--driver-memory", "2g",
        "--executor-memory", "2g",
        "--packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.261,org.postgresql:postgresql:42.6.0",
        job_script
    ]
    
    # Add arguments if provided
    if args:
        cmd.extend(args)
    
    logger.info(f"Submitting Spark job: {job_name}")
    logger.info(f"Command: {' '.join(cmd)}")
    
    try:
        result = subprocess.run(
            cmd,
            check=True,
            capture_output=True,
            text=True,
            timeout=3600  # 1 hour timeout
        )
        
        logger.info(f"Spark job {job_name} completed successfully")
        logger.info(f"Output: {result.stdout}")
        return True
        
    except subprocess.TimeoutExpired:
        logger.error(f"Spark job {job_name} timed out after 1 hour")
        return False
    except subprocess.CalledProcessError as e:
        logger.error(f"Spark job {job_name} failed with return code {e.returncode}")
        logger.error(f"stderr: {e.stderr}")
        logger.error(f"stdout: {e.stdout}")
        return False
    except Exception as e:
        logger.error(f"Error submitting Spark job {job_name}: {str(e)}")
        return False


def run_bronze_to_silver(**context):
    """
    Airflow task to run Bronze to Silver transformation
    """
    job_script = "/opt/spark/jobs/bronze_to_silver.py"
    
    if not os.path.exists(job_script):
        raise FileNotFoundError(f"Spark job not found: {job_script}")
    
    args = [
        "s3a://bronze/articles/",
        "s3a://silver/articles/"
    ]
    
    success = submit_spark_job("bronze-to-silver", job_script, args)
    
    if not success:
        raise Exception("Bronze to Silver transformation failed")
    
    return "bronze_to_silver_completed"


def run_silver_to_gold(**context):
    """
    Airflow task to run Silver to Gold transformation
    """
    job_script = "/opt/spark/jobs/silver_to_gold.py"
    
    if not os.path.exists(job_script):
        raise FileNotFoundError(f"Spark job not found: {job_script}")
    
    args = [
        "s3a://silver/articles/",
        "s3a://gold/"
    ]
    
    success = submit_spark_job("silver-to-gold", job_script, args)
    
    if not success:
        raise Exception("Silver to Gold transformation failed")
    
    return "silver_to_gold_completed"


def run_quality_checks(**context):
    """
    Airflow task to run Quality Checks
    """
    job_script = "/opt/spark/jobs/quality_checks.py"
    
    if not os.path.exists(job_script):
        raise FileNotFoundError(f"Spark job not found: {job_script}")
    
    args = [
        "s3a://silver/articles/",
        "s3a://gold/quality_checks/"
    ]
    
    success = submit_spark_job("quality-checks", job_script, args)
    
    if not success:
        raise Exception("Quality checks failed")
    
    return "quality_checks_completed"


if __name__ == "__main__":
    logger.info("Spark Job Wrapper loaded successfully")
