#!/usr/bin/env python3
"""
Comprehensive validation script for Project 2.
Checks code syntax, dependencies, configuration, and file structure.
"""
import ast
import json
import logging
import os
import subprocess
import sys
from pathlib import Path
from typing import List, Tuple

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# Color codes
GREEN = '\033[0;32m'
RED = '\033[0;31m'
YELLOW = '\033[1;33m'
BLUE = '\033[0;34m'
NC = '\033[0m'  # No Color


class ProjectValidator:
    """Validates Project 2 codebase and configuration."""

    def __init__(self, project_root: Path = None):
        self.project_root = project_root or Path.cwd()
        self.errors = []
        self.warnings = []
        self.passed_checks = []

    def log_pass(self, msg: str):
        """Log passed check."""
        print(f"{GREEN}✓{NC} {msg}")
        self.passed_checks.append(msg)

    def log_error(self, msg: str):
        """Log error."""
        print(f"{RED}✗{NC} {msg}")
        self.errors.append(msg)

    def log_warn(self, msg: str):
        """Log warning."""
        print(f"{YELLOW}⚠{NC} {msg}")
        self.warnings.append(msg)

    def log_info(self, msg: str):
        """Log info."""
        print(f"{BLUE}ℹ{NC} {msg}")

    # ===== File Structure Checks =====
    def validate_file_structure(self) -> bool:
        """Check all required files and directories exist."""
        self.log_info("Checking file structure...")

        required_files = [
            "README.md",
            "requirements.txt",
            ".env.example",
            ".gitignore",
            "docker-compose.yml",
            "spark-jobs/common.py",
            "spark-jobs/01_bronze.py",
            "spark-jobs/02_silver.py",
            "spark-jobs/03_gold.py",
            "spark-jobs/04_sync_mongo.py",
            "api/main.py",
            "docker/spark.Dockerfile",
            "scripts/generate_events.py",
            "scripts/run_pipeline_local.sh",
            "scripts/run_mongo_sync_local.sh",
            "scripts/upload_raw_to_minio.sh",
            "mongo-init/01-init.js",
            "k8s/base/namespace.yaml",
            "k8s/base/spark-job.yaml",
            "k8s/base/spark-cronjob.yaml",
        ]

        required_dirs = [
            "spark-jobs",
            "api",
            "docker",
            "scripts",
            "mongo-init",
            "k8s/base",
            "data/raw",
        ]

        all_valid = True

        for file_path in required_files:
            full_path = self.project_root / file_path
            if full_path.exists():
                self.log_pass(f"Found: {file_path}")
            else:
                self.log_error(f"Missing: {file_path}")
                all_valid = False

        for dir_path in required_dirs:
            full_path = self.project_root / dir_path
            if full_path.is_dir():
                self.log_pass(f"Found directory: {dir_path}")
            else:
                self.log_error(f"Missing directory: {dir_path}")
                all_valid = False

        return all_valid

    # ===== Python Syntax Checks =====
    def validate_python_syntax(self) -> bool:
        """Check Python files for syntax errors."""
        self.log_info("Checking Python syntax...")

        python_files = list(self.project_root.glob("spark-jobs/*.py")) + \
                       list(self.project_root.glob("api/*.py")) + \
                       list(self.project_root.glob("scripts/*.py"))

        all_valid = True

        for py_file in python_files:
            try:
                with open(py_file) as f:
                    ast.parse(f.read())
                self.log_pass(f"Syntax OK: {py_file.relative_to(self.project_root)}")
            except SyntaxError as e:
                self.log_error(f"Syntax error in {py_file.relative_to(self.project_root)}: {e}")
                all_valid = False
            except Exception as e:
                self.log_error(f"Error reading {py_file.relative_to(self.project_root)}: {e}")
                all_valid = False

        return all_valid

    # ===== Configuration Checks =====
    def validate_env_file(self) -> bool:
        """Check .env.example has required variables."""
        self.log_info("Checking environment configuration...")

        env_example = self.project_root / ".env.example"
        
        if not env_example.exists():
            self.log_error(".env.example not found")
            return False

        required_env_vars = [
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "S3_ENDPOINT",
            "S3_RAW_BUCKET",
            "S3_LAKE_BUCKET",
            "MONGO_URI",
            "MONGO_DATABASE",
            "SPARK_MASTER",
            "EVENT_TIMEZONE",
        ]

        with open(env_example) as f:
            env_content = f.read()

        all_valid = True
        for var in required_env_vars:
            if var in env_content:
                self.log_pass(f"Env var defined: {var}")
            else:
                self.log_error(f"Missing env var: {var}")
                all_valid = False

        return all_valid

    # ===== Dependencies Check =====
    def validate_requirements(self) -> bool:
        """Check requirements.txt has expected packages."""
        self.log_info("Checking dependencies...")

        req_file = self.project_root / "requirements.txt"
        
        if not req_file.exists():
            self.log_error("requirements.txt not found")
            return False

        # API/Web packages (required locally)
        required_api_packages = [
            "fastapi",
            "uvicorn",
            "pydantic",
            "pymongo",
            "python-dotenv",
        ]

        with open(req_file) as f:
            req_content = f.read().lower()

        all_valid = True
        
        # Check API packages (required)
        for pkg in required_api_packages:
            if pkg.lower() in req_content:
                self.log_pass(f"Package declared: {pkg}")
            else:
                self.log_error(f"Missing package: {pkg}")
                all_valid = False
        
        # Spark packages are optional locally (only needed in Docker)
        if "pyspark" not in req_content or "delta-spark" not in req_content:
            self.log_warn("Spark packages not in requirements.txt (only needed in Docker, commented out is OK)")

        return all_valid

    # ===== Docker Configuration Check =====
    def validate_docker_compose(self) -> bool:
        """Check docker-compose.yml is valid."""
        self.log_info("Checking Docker configuration...")

        compose_file = self.project_root / "docker-compose.yml"
        
        if not compose_file.exists():
            self.log_error("docker-compose.yml not found")
            return False

        # Check required services
        required_services = ["minio", "mongodb", "spark-client"]
        
        with open(compose_file) as f:
            content = f.read()

        all_valid = True
        for service in required_services:
            if service in content:
                self.log_pass(f"Service defined: {service}")
            else:
                self.log_error(f"Service missing: {service}")
                all_valid = False

        return all_valid

    # ===== Spark Jobs Logic Check =====
    def validate_spark_jobs(self) -> bool:
        """Check Spark job structure and imports."""
        self.log_info("Checking Spark job structure...")

        spark_job_files = {
            "spark-jobs/01_bronze.py": ["RAW_EVENT_SCHEMA", "bronze_path"],
            "spark-jobs/02_silver.py": ["clean_and_dedupe", "silver_path"],
            "spark-jobs/03_gold.py": ["compute_dau", "compute_events_by_page_daily"],
            "spark-jobs/04_sync_mongo.py": ["sync_dau_to_mongo", "get_mongo_client"],
        }

        all_valid = True

        for file_path, expected_funcs in spark_job_files.items():
            full_path = self.project_root / file_path
            
            if not full_path.exists():
                self.log_error(f"Spark job missing: {file_path}")
                all_valid = False
                continue

            with open(full_path) as f:
                content = f.read()

            for func in expected_funcs:
                if func in content:
                    self.log_pass(f"Found in {file_path}: {func}")
                else:
                    self.log_error(f"Missing in {file_path}: {func}")
                    all_valid = False

        return all_valid

    # ===== API Validation =====
    def validate_api(self) -> bool:
        """Check FastAPI endpoints."""
        self.log_info("Checking API structure...")

        api_file = self.project_root / "api/main.py"
        
        if not api_file.exists():
            self.log_error("api/main.py not found")
            return False

        # Check for endpoint functions (more flexible than exact string matching)
        required_endpoints = [
            ("health", "def health"),
            ("dau", "def get_dau"),
            ("top-pages", "def get_top_pages"),
        ]

        with open(api_file) as f:
            content = f.read()

        all_valid = True
        for endpoint_name, function_name in required_endpoints:
            if function_name in content:
                self.log_pass(f"Endpoint defined: /{endpoint_name} ({function_name})")
            else:
                self.log_error(f"Endpoint missing: /{endpoint_name}")
                all_valid = False

        # Also check for FastAPI app initialization
        if "app = FastAPI(" in content:
            self.log_pass("FastAPI app initialized")
        else:
            self.log_error("FastAPI app not initialized")
            all_valid = False

        return all_valid

    # ===== Script Validation =====
    def validate_scripts(self) -> bool:
        """Check shell scripts are executable."""
        self.log_info("Checking shell scripts...")

        scripts = [
            "scripts/run_pipeline_local.sh",
            "scripts/run_mongo_sync_local.sh",
            "scripts/upload_raw_to_minio.sh",
        ]

        all_valid = True

        for script_path in scripts:
            full_path = self.project_root / script_path
            
            if not full_path.exists():
                self.log_error(f"Script missing: {script_path}")
                all_valid = False
                continue

            if os.access(full_path, os.X_OK):
                self.log_pass(f"Script executable: {script_path}")
            else:
                self.log_warn(f"Script not executable: {script_path} (run: chmod +x {script_path})")

        return all_valid

    # ===== Main Validation =====
    def run_all_checks(self) -> bool:
        """Run all validation checks."""
        print(f"\n{BLUE}{'='*60}{NC}")
        print(f"{BLUE}PROJECT 2 - VALIDATION SUITE{NC}")
        print(f"{BLUE}{'='*60}{NC}\n")

        checks = [
            ("File Structure", self.validate_file_structure),
            ("Python Syntax", self.validate_python_syntax),
            ("Environment Config", self.validate_env_file),
            ("Requirements", self.validate_requirements),
            ("Docker Configuration", self.validate_docker_compose),
            ("Spark Jobs", self.validate_spark_jobs),
            ("API Endpoints", self.validate_api),
            ("Shell Scripts", self.validate_scripts),
        ]

        results = []

        for check_name, check_func in checks:
            print(f"\n{BLUE}[{check_name}]{NC}")
            try:
                result = check_func()
                results.append((check_name, result))
            except Exception as e:
                self.log_error(f"Check failed with exception: {e}")
                results.append((check_name, False))

        # Print summary
        print(f"\n{BLUE}{'='*60}{NC}")
        print(f"{BLUE}VALIDATION SUMMARY{NC}")
        print(f"{BLUE}{'='*60}{NC}\n")

        passed = sum(1 for _, result in results if result)
        total = len(results)

        for check_name, result in results:
            status = f"{GREEN}PASS{NC}" if result else f"{RED}FAIL{NC}"
            print(f"{status} - {check_name}")

        print(f"\n{BLUE}Total Passed: {passed}/{total}{NC}")
        print(f"{BLUE}Total Warnings: {len(self.warnings)}{NC}")
        print(f"{BLUE}Total Errors: {len(self.errors)}{NC}")

        if self.errors:
            print(f"\n{RED}ERRORS:{NC}")
            for error in self.errors:
                print(f"  • {error}")

        if self.warnings:
            print(f"\n{YELLOW}WARNINGS:{NC}")
            for warning in self.warnings:
                print(f"  • {warning}")

        print(f"\n{BLUE}{'='*60}{NC}\n")

        return passed == total


def main():
    """Main entry point."""
    validator = ProjectValidator()
    success = validator.run_all_checks()
    
    if success:
        print(f"{GREEN}✓ All validations passed! Ready to test.{NC}\n")
        return 0
    else:
        print(f"{RED}✗ Some validations failed. Please fix issues above.{NC}\n")
        return 1


if __name__ == "__main__":
    sys.exit(main())