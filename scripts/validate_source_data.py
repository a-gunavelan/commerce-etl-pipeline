"""
Source Data Quality Validation Engine.

Executes SQL validations against PostgreSQL
and generates a timestamped CSV report.
"""

import csv
import logging
import os
import sys

from datetime import datetime, timezone
from pathlib import Path

import psycopg

from dotenv import load_dotenv


# ==========================================
# PROJECT CONFIGURATION
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

SQL_FILE = (
    PROJECT_ROOT
    / "scripts"
    / "sql"
    / "validation"
    / "001_source_data_quality.sql"
)

REPORT_DIR = PROJECT_ROOT / "logs"

REPORT_DIR.mkdir(exist_ok=True)

load_dotenv(PROJECT_ROOT / ".env")


# ==========================================
# DATABASE CONFIGURATION
# ==========================================

DB_CONFIG = {
    "host": os.getenv("SOURCE_DB_HOST", "localhost"),
    "port": int(os.getenv("SOURCE_DB_PORT", "5433")),
    "dbname": os.getenv("SOURCE_DB_NAME", "commerce_source"),
    "user": os.getenv("DB_USER", "etl_user"),
    "password": os.getenv("SOURCE_DB_PASSWORD"),
}


# ==========================================
# LOGGING CONFIGURATION
# ==========================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


# ==========================================
# VALIDATE CONFIGURATION
# ==========================================

def validate_configuration():

    if not DB_CONFIG["password"]:
        raise ValueError(
            "SOURCE_DB_PASSWORD is missing."
        )

    if not SQL_FILE.exists():
        raise FileNotFoundError(
            f"SQL validation file not found: {SQL_FILE}"
        )


# ==========================================
# EXECUTE SQL VALIDATIONS
# ==========================================

def run_quality_checks():

    logger.info("Connecting to source database.")

    with psycopg.connect(**DB_CONFIG) as connection:

        with connection.cursor() as cursor:

            sql_query = SQL_FILE.read_text(
                encoding="utf-8"
            )

            cursor.execute(sql_query)

            results = cursor.fetchall()

    return results


# ==========================================
# GENERATE CSV REPORT
# ==========================================

def generate_report(results):

    timestamp = datetime.now(
        timezone.utc
    ).strftime("%Y%m%d_%H%M%S")

    report_file = (
        REPORT_DIR
        / f"source_data_quality_{timestamp}.csv"
    )

    with report_file.open(
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.writer(file)

        writer.writerow([
            "check_name",
            "actual_value",
            "expected_value",
            "status",
            "details",
        ])

        writer.writerows(results)

    return report_file


# ==========================================
# PRINT VALIDATION SUMMARY
# ==========================================

def print_summary(results):

    passed = 0
    failed = 0

    print("\n" + "=" * 85)
    print("SOURCE DATA QUALITY REPORT")
    print("=" * 85)

    print(
        f"{'CHECK NAME':35}"
        f"{'ACTUAL':12}"
        f"{'STATUS':12}"
    )

    print("-" * 85)

    for row in results:

        check_name = row[0]
        actual_value = row[1]
        status = row[3]

        print(
            f"{check_name:35}"
            f"{actual_value:12}"
            f"{status:12}"
        )

        if status == "PASS":
            passed += 1
        else:
            failed += 1

    print("-" * 85)

    print(f"Total checks : {len(results)}")
    print(f"Passed       : {passed}")
    print(f"Failed       : {failed}")

    print("=" * 85)

    return failed


# ==========================================
# MAIN EXECUTION
# ==========================================

def main():

    try:

        validate_configuration()

        logger.info("Starting source data quality checks.")

        results = run_quality_checks()

        if not results:
            raise RuntimeError(
                "No validation results returned."
            )

        report_file = generate_report(results)

        failed = print_summary(results)

        logger.info(
            "Quality report saved: %s",
            report_file
        )

        if failed > 0:

            logger.error(
                "Source data quality validation failed."
            )

            return 1

        logger.info(
            "All source data quality checks passed."
        )

        return 0

    except Exception:

        logger.exception(
            "Source data quality validation encountered an error."
        )

        return 1


if __name__ == "__main__":

    sys.exit(main())