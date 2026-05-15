#!/usr/bin/env python3
"""
Configuration verification script
Validates that all necessary files are in place and correctly configured
"""
import os
import sys
import json
import yaml
from pathlib import Path

class PipelineValidator:
    def __init__(self, project_root):
        self.project_root = Path(project_root)
        self.errors = []
        self.warnings = []
        self.checks_passed = 0
        self.checks_failed = 0
    
    def check_file_exists(self, path, description):
        """Check if a file exists"""
        full_path = self.project_root / path
        if full_path.exists():
            print(f"  ✓ {description}: {path}")
            self.checks_passed += 1
            return True
        else:
            print(f"  ✗ {description}: {path} NOT FOUND")
            self.errors.append(f"Missing: {path}")
            self.checks_failed += 1
            return False
    
    def check_contains_string(self, path, search_str, description):
        """Check if a file contains a string"""
        full_path = self.project_root / path
        if not full_path.exists():
            print(f"  ✗ {description}: File not found {path}")
            self.checks_failed += 1
            return False
        
        with open(full_path, 'r', errors='ignore') as f:
            content = f.read()
            if search_str in content:
                print(f"  ✓ {description}")
                self.checks_passed += 1
                return True
            else:
                print(f"  ✗ {description}: NOT FOUND in {path}")
                self.errors.append(f"Missing config in {path}: {search_str}")
                self.checks_failed += 1
                return False
    
    def validate_docker_compose(self):
        """Validate docker-compose.yml"""
        print("\n" + "=" * 80)
        print("Validating docker-compose.yml")
        print("=" * 80)
        
        self.check_file_exists(
            "docker-compose.yml",
            "docker-compose.yml exists"
        )
        
        self.check_contains_string(
            "docker-compose.yml",
            "./spark/jobs:/opt/spark/jobs",
            "Spark jobs volume mount"
        )
        
        self.check_contains_string(
            "docker-compose.yml",
            "./spark/config:/opt/spark/config",
            "Spark config volume mount"
        )
        
        self.check_contains_string(
            "docker-compose.yml",
            "./warehouse:/opt/warehouse",
            "Warehouse volume mount"
        )
    
    def validate_airflow_dockerfile(self):
        """Validate Airflow Dockerfile"""
        print("\n" + "=" * 80)
        print("Validating Airflow Dockerfile")
        print("=" * 80)
        
        self.check_file_exists(
            "airflow/Dockerfile",
            "Airflow Dockerfile exists"
        )
        
        self.check_contains_string(
            "airflow/Dockerfile",
            "openjdk-17-jre-headless",
            "Java JDK installation"
        )
        
        self.check_contains_string(
            "airflow/Dockerfile",
            "procps",
            "Procps installation for Spark"
        )
        
        self.check_contains_string(
            "airflow/Dockerfile",
            "spark-3.5.1-bin-hadoop3.tgz",
            "Spark distribution download"
        )
        
        self.check_contains_string(
            "airflow/Dockerfile",
            "SPARK_HOME=/opt/spark",
            "SPARK_HOME environment variable"
        )
    
    def validate_dag(self):
        """Validate DAG"""
        print("\n" + "=" * 80)
        print("Validating news_pipeline_dag.py")
        print("=" * 80)
        
        self.check_file_exists(
            "airflow/dags/news_pipeline_dag.py",
            "news_pipeline_dag.py exists"
        )
        
        self.check_contains_string(
            "airflow/dags/news_pipeline_dag.py",
            "logger = logging.getLogger(__name__)",
            "Logger definition"
        )
        
        self.check_contains_string(
            "airflow/dags/news_pipeline_dag.py",
            "def load_to_warehouse",
            "load_to_warehouse function"
        )
        
        self.check_contains_string(
            "airflow/dags/news_pipeline_dag.py",
            "submit_spark_job",
            "Spark job submission"
        )
        
        self.check_contains_string(
            "airflow/dags/news_pipeline_dag.py",
            "kafka_to_bronze >> bronze_to_silver",
            "DAG dependencies"
        )
    
    def validate_spark_wrapper(self):
        """Validate Spark job wrapper"""
        print("\n" + "=" * 80)
        print("Validating spark_job_wrapper.py")
        print("=" * 80)
        
        self.check_file_exists(
            "spark/jobs/spark_job_wrapper.py",
            "spark_job_wrapper.py exists"
        )
        
        self.check_contains_string(
            "spark/jobs/spark_job_wrapper.py",
            "def submit_spark_job",
            "submit_spark_job function"
        )
        
        self.check_contains_string(
            "spark/jobs/spark_job_wrapper.py",
            "org.postgresql:postgresql:42.6.0",
            "PostgreSQL JDBC driver in packages"
        )
        
        self.check_contains_string(
            "spark/jobs/spark_job_wrapper.py",
            "_validate_spark_runtime",
            "Spark runtime validation"
        )
    
    def validate_warehouse_loader(self):
        """Validate warehouse loader"""
        print("\n" + "=" * 80)
        print("Validating warehouse/load_dw.py")
        print("=" * 80)
        
        self.check_file_exists(
            "warehouse/load_dw.py",
            "load_dw.py exists"
        )
        
        self.check_contains_string(
            "warehouse/load_dw.py",
            "class DataWarehouseLoader",
            "DataWarehouseLoader class"
        )
        
        self.check_contains_string(
            "warehouse/load_dw.py",
            "def load_fact_articles",
            "load_fact_articles method"
        )
        
        self.check_contains_string(
            "warehouse/load_dw.py",
            "create_spark_session_with_minio",
            "Spark session with MinIO"
        )
    
    def validate_spark_config(self):
        """Validate Spark config"""
        print("\n" + "=" * 80)
        print("Validating spark/config/spark_config.py")
        print("=" * 80)
        
        self.check_file_exists(
            "spark/config/spark_config.py",
            "spark_config.py exists"
        )
        
        self.check_contains_string(
            "spark/config/spark_config.py",
            "def create_spark_session_with_minio",
            "create_spark_session_with_minio function"
        )
        
        self.check_contains_string(
            "spark/config/spark_config.py",
            "fs.s3a.endpoint",
            "MinIO S3A endpoint configuration"
        )
    
    def validate_sql_scripts(self):
        """Validate SQL scripts"""
        print("\n" + "=" * 80)
        print("Validating SQL scripts")
        print("=" * 80)
        
        self.check_file_exists(
            "warehouse/sql/schema.sql",
            "schema.sql exists"
        )
        
        self.check_file_exists(
            "warehouse/sql/init-databases.sql",
            "init-databases.sql exists"
        )
        
        self.check_file_exists(
            "warehouse/sql/generate_analytics.sql",
            "generate_analytics.sql exists (NEW)"
        )
        
        self.check_contains_string(
            "warehouse/sql/schema.sql",
            "fact_articles",
            "fact_articles table in schema"
        )
    
    def validate_new_scripts(self):
        """Validate newly created scripts"""
        print("\n" + "=" * 80)
        print("Validating new utility scripts")
        print("=" * 80)
        
        self.check_file_exists(
            "diagnostic.py",
            "diagnostic.py exists (NEW)"
        )
        
        self.check_file_exists(
            "PIPELINE_GUIDE.md",
            "PIPELINE_GUIDE.md exists (NEW)"
        )
        
        self.check_file_exists(
            "MODIFICATIONS.md",
            "MODIFICATIONS.md exists (NEW)"
        )
        
        self.check_file_exists(
            "spark/jobs/load_to_postgres_simple.py",
            "load_to_postgres_simple.py exists (NEW)"
        )
    
    def run_all_checks(self):
        """Run all validation checks"""
        print("\n" + "=" * 80)
        print("PIPELINE CONFIGURATION VALIDATION")
        print("=" * 80)
        
        self.validate_docker_compose()
        self.validate_airflow_dockerfile()
        self.validate_dag()
        self.validate_spark_wrapper()
        self.validate_warehouse_loader()
        self.validate_spark_config()
        self.validate_sql_scripts()
        self.validate_new_scripts()
        
        print("\n" + "=" * 80)
        print("SUMMARY")
        print("=" * 80)
        print(f"✓ Checks passed: {self.checks_passed}")
        print(f"✗ Checks failed: {self.checks_failed}")
        
        if self.errors:
            print("\nErrors:")
            for error in self.errors:
                print(f"  - {error}")
        
        if self.warnings:
            print("\nWarnings:")
            for warning in self.warnings:
                print(f"  - {warning}")
        
        print("\n" + "=" * 80)
        
        if self.checks_failed == 0:
            print("✓ All checks passed! Pipeline is ready.")
            return True
        else:
            print(f"✗ {self.checks_failed} check(s) failed. Please fix errors above.")
            return False

def main():
    """Main entry point"""
    project_root = Path(__file__).parent
    
    validator = PipelineValidator(project_root)
    success = validator.run_all_checks()
    
    exit(0 if success else 1)

if __name__ == "__main__":
    main()
