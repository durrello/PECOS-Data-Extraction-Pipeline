"""
pecos_pipeline/spark_jobs/etl_detail_tables.py
────────────────────────────────────────────────
ETL job for the Enrollment Detail Tables dataset from PECOS.

The detail table captures enrollment-level events including:
reassignments, program type, reason codes, and temporal status.
This is the most granular PECOS table and drives enrollment analytics.

Transformations:
  - Parse all date columns
  - Derive enrollment duration in days (active or at termination)
  - Decode reason codes to human-readable descriptions
  - Flag recent enrollments (< 180 days) and stale records (> 5 years)
  - Compute reassignment rate by group_npi
  - Add SLA breach flag for long-pending enrollments
"""

import sys
import os
from typing import Any, Dict

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from spark_jobs.base_etl import BaseETL
from spark_jobs.utils import get_logger, log_record_counts


# PECOS reason code lookup table
REASON_CODE_MAP = {
    "01": "Initial Enrollment",
    "02": "Re-enrollment after Gap",
    "03": "Change of Information",
    "04": "Reactivation",
    "05": "Voluntary Termination",
    "06": "Involuntary Termination",
    "07": "Death",
    "08": "Fraud/Abuse Termination",
    "09": "License Revocation",
    "10": "Administrative Action",
}


class DetailTablesETL(BaseETL):
    """
    Transforms enrollment detail records from PECOS.
    Provides granular event-level data for downstream analytics.
    """

    JOB_NAME = "detail_tables"

    def transform(self, df: DataFrame, context: Dict[str, Any]) -> DataFrame:
        logger = get_logger(
            f"pecos.etl.{self.JOB_NAME}",
            log_file=context["log_file"],
        )
        exec_id = context["execution_id"]

        # ── 1. Standardize keys ───────────────────────────────
        logger.info("[%s] Standardizing NPIs and keys", exec_id)
        df_std = (
            df
            .withColumn("npi", F.lpad(F.col("npi").cast("string"), 10, "0"))
            .withColumn("group_npi", F.lpad(F.col("group_npi").cast("string"), 10, "0"))
            .withColumn("state", F.upper(F.trim(F.col("state"))))
            .withColumn("enrollment_type", F.trim(F.col("enrollment_type")))
            .withColumn("program_type", F.trim(F.col("program_type")))
            .withColumn("status", F.upper(F.trim(F.col("status"))))
        )

        # ── 2. Parse all date columns ─────────────────────────
        logger.info("[%s] Parsing date columns", exec_id)
        df_dated = (
            df_std
            .withColumn("enrollment_date",
                        F.to_date(F.col("enrollment_date"), "yyyy-MM-dd"))
            .withColumn("effective_date",
                        F.to_date(F.col("effective_date"), "yyyy-MM-dd"))
            .withColumn("termination_date",
                        F.to_date(F.col("termination_date"), "yyyy-MM-dd"))
        )

        # ── 3. Decode reason_code ─────────────────────────────
        logger.info("[%s] Decoding reason codes", exec_id)
        reason_map_expr = F.create_map(
            *[F.lit(k) for pair in REASON_CODE_MAP.items() for k in pair]
        )
        df_decoded = df_dated.withColumn(
            "reason_description_derived",
            F.coalesce(
                reason_map_expr[F.col("reason_code")],
                F.col("reason_description"),
                F.lit("Unknown"),
            ),
        )

        # ── 4. Enrollment duration ────────────────────────────
        logger.info("[%s] Computing enrollment duration", exec_id)
        df_duration = df_decoded.withColumn(
            "enrollment_duration_days",
            F.when(
                F.col("termination_date").isNotNull(),
                F.datediff(F.col("termination_date"), F.col("effective_date")),
            ).otherwise(
                F.datediff(F.current_date(), F.col("effective_date")),
            ),
        )

        # ── 5. Time-based flags ───────────────────────────────
        logger.info("[%s] Deriving temporal flags", exec_id)
        df_flags = (
            df_duration
            .withColumn(
                "is_recent_enrollment",
                F.when(
                    F.datediff(F.current_date(), F.col("enrollment_date")) <= 180,
                    F.lit(True),
                ).otherwise(F.lit(False)),
            )
            .withColumn(
                "is_stale_record",
                F.when(
                    (F.col("status") == "A") &
                    (F.datediff(F.current_date(), F.col("effective_date")) > 1825),
                    F.lit(True),
                ).otherwise(F.lit(False)),
            )
            .withColumn(
                "is_reassigned",
                F.when(
                    F.upper(F.col("reassignment_flag")) == "Y",
                    F.lit(True),
                ).otherwise(F.lit(False)),
            )
        )

        # ── 6. Group-level reassignment rate (window agg) ─────
        logger.info("[%s] Computing reassignment rate per group", exec_id)
        group_window = Window.partitionBy("group_npi")
        df_group_stats = (
            df_flags
            .withColumn(
                "group_total_enrollments",
                F.count("enrollment_id").over(group_window),
            )
            .withColumn(
                "group_reassigned_count",
                F.sum(F.col("is_reassigned").cast("int")).over(group_window),
            )
            .withColumn(
                "group_reassignment_rate",
                F.round(
                    F.col("group_reassigned_count") /
                    F.col("group_total_enrollments"),
                    4,
                ),
            )
        )

        # ── 7. Termination type classification ────────────────
        df_term = df_group_stats.withColumn(
            "termination_type",
            F.when(F.col("termination_date").isNull(), F.lit("Active"))
             .when(F.col("reason_code").isin("05"), F.lit("Voluntary"))
             .when(F.col("reason_code").isin("06", "08", "09", "10"), F.lit("Involuntary"))
             .when(F.col("reason_code") == "07", F.lit("Deceased"))
             .otherwise(F.lit("Other")),
        )

        # ── 8. Deduplicate ────────────────────────────────────
        df_deduped = df_term.dropDuplicates(["enrollment_id"])
        log_record_counts(df_deduped, "after_dedup", logger)

        # ── 9. Final selection ────────────────────────────────
        df_final = df_deduped.select(
            "enrollment_id",
            "npi",
            "pac_id",
            "group_npi",
            "enrollment_type",
            "program_type",
            "specialty_code",
            "state",
            "status",
            "enrollment_date",
            "effective_date",
            "termination_date",
            "enrollment_duration_days",
            "reason_code",
            "reason_description_derived",
            "termination_type",
            "reassignment_flag",
            "is_reassigned",
            "is_recent_enrollment",
            "is_stale_record",
            "group_total_enrollments",
            "group_reassigned_count",
            "group_reassignment_rate",
            "_pipeline_execution_id",
            "_pipeline_ingested_at",
            "_pipeline_source_file",
        )

        log_record_counts(df_final, "final_output", logger)
        return df_final


if __name__ == "__main__":
    import argparse, json

    parser = argparse.ArgumentParser(description="PECOS Detail Tables ETL")
    parser.add_argument("--execution-id", required=True)
    parser.add_argument("--config", default="config/pipeline_config.yaml")
    args = parser.parse_args()

    job = DetailTablesETL(config_path=args.config)
    result = job.run(execution_id=args.execution_id)
    print(json.dumps(result, indent=2, default=str))
    sys.exit(0 if result["status"] == "SUCCESS" else 1)
