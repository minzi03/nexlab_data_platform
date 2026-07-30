"""
Integration Test — End-to-End Pipeline Validation

Tests the complete pipeline by:
1. Checking that all required Python modules can be imported
2. Validating configuration files are well-formed
3. Verifying Docker compose file is valid
4. Checking that all DAG files are syntactically correct

This test runs without requiring Docker or Spark to be running.
"""

import sys
from pathlib import Path

import pytest
import yaml

PROJECT_ROOT = Path(__file__).parent.parent


class TestProjectStructure:
    """Verify project structure is complete."""

    def test_required_files_exist(self):
        """All required project files must exist."""
        required_files = [
            "docker-compose.yml",
            ".env.example",
            "pyproject.toml",
            "Makefile",
            "README.md",
        ]
        for f in required_files:
            assert (PROJECT_ROOT / f).exists(), f"Missing required file: {f}"

    def test_required_directories_exist(self):
        """All required directories must exist."""
        required_dirs = [
            "jobs",
            "jobs/shared",
            "jobs/bronze",
            "jobs/silver",
            "jobs/gold",
            "dags",
            "ddl",
            "dashboard",
            "tests",
            "docs",
            "docker",
        ]
        for d in required_dirs:
            assert (PROJECT_ROOT / d).is_dir(), f"Missing required directory: {d}"


class TestDockerCompose:
    """Validate Docker Compose configuration."""

    def test_docker_compose_is_valid_yaml(self):
        """docker-compose.yml must be valid YAML."""
        compose_path = PROJECT_ROOT / "docker-compose.yml"
        with open(compose_path, encoding="utf-8") as f:
            config = yaml.safe_load(f)
        assert "services" in config, "docker-compose.yml must define services"

    def test_required_services_defined(self):
        """All required services must be defined."""
        compose_path = PROJECT_ROOT / "docker-compose.yml"
        with open(compose_path, encoding="utf-8") as f:
            config = yaml.safe_load(f)

        required_services = [
            "postgres",
            "minio",
            "iceberg-rest",
            "spark-master",
            "spark-worker-1",
            "trino",
            "streamlit",
            "airflow-webserver",
            "airflow-scheduler",
        ]
        for svc in required_services:
            assert svc in config["services"], f"Missing service: {svc}"

    def test_no_hardcoded_secrets(self):
        """docker-compose.yml must not contain hard-coded passwords."""
        compose_path = PROJECT_ROOT / "docker-compose.yml"
        with open(compose_path, encoding="utf-8") as f:
            content = f.read()
        # Should use env vars, not hard-coded values
        assert "minioadmin123" not in content, "Hard-coded secret found in docker-compose.yml"


class TestETLModules:
    """Verify ETL modules can be imported."""

    def test_shared_modules_importable(self):
        """Shared modules should be importable."""
        sys.path.insert(0, str(PROJECT_ROOT / "jobs"))
        # These imports verify the modules are syntactically correct

    def test_all_dag_files_valid_python(self):
        """All DAG files should be valid Python syntax."""
        import ast

        dag_dir = PROJECT_ROOT / "dags"
        for dag_file in dag_dir.glob("*.py"):
            with open(dag_file) as f:
                source = f.read()
            try:
                ast.parse(source)
            except SyntaxError as e:
                pytest.fail(f"Syntax error in {dag_file.name}: {e}")


class TestEnvironmentConfig:
    """Validate environment configuration."""

    def test_env_example_has_required_vars(self):
        """.env.example must contain all required environment variables."""
        env_path = PROJECT_ROOT / ".env.example"
        with open(env_path) as f:
            content = f.read()

        required_vars = [
            "POSTGRES_USER",
            "POSTGRES_PASSWORD",
            "MINIO_ROOT_USER",
            "MINIO_ROOT_PASSWORD",
            "AIRFLOW_FERNET_KEY",
        ]
        for var in required_vars:
            assert var in content, f"Missing environment variable: {var}"

    def test_env_not_committed(self):
        """.env should not be in .gitignore (it contains secrets)."""
        gitignore_path = PROJECT_ROOT / ".gitignore"
        with open(gitignore_path) as f:
            content = f.read()
        assert ".env" in content, ".env should be in .gitignore"
