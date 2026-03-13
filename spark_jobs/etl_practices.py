"""
pecos_pipeline/spark_jobs/etl_practices.py
────────────────────────────────────────────
ETL job for the Practices dataset from PECOS.

The practices table contains organizational provider information
including group practices, hospitals, and other organizational entities.

Transformations:
  - Normalize address and contact information
  - Derive practice type classifications
  - Add data quality flags
"""

import sys
import os
import argparse
from typing import Any, Dict

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from spark_jobs.base_etl import BaseETL
from spark_jobs.utils import get_logger, log_record_counts


class PracticesETL(BaseETL):
    JOB_NAME = "practices"

    def transform(self, df: DataFrame, context: Dict[str, Any]) -> DataFrame:
        logger = get_logger(f"pecos.etl.{self.JOB_NAME}", log_file=context["log_file"])
        exec_id = context["execution_id"]

        active_status = context.get("active_status_value", "A")
        logger.info("[%s] Filtering to active practices (status=%s)", exec_id, active_status)
        df_active = df.filter(F.col("status") == active_status)
        log_record_counts(df_active, "after_active_filter", logger)

        # Use practice_id as the primary key instead of npi
        df_norm = (
            df_active
            .withColumn("state", F.upper(F.trim(F.col("state"))))
            .withColumn("city", F.initcap(F.trim(F.col("city"))))
            .withColumn("practice_name", F.trim(F.col("practice_name")))
            .withColumn("zip", F.lpad(F.col("zip").cast("string"), 5, "0"))
        )

        df_dated = df_norm.withColumn("enrollment_date", F.to_date(F.col("enrollment_date"), "yyyy-MM-dd"))

        df_derived = (
            df_dated
            .withColumn(
                "practice_type",
                F.when(F.col("practice_name").rlike("(?i)(hospital|medical center)"), F.lit("Hospital"))
                 .when(F.col("practice_name").rlike("(?i)(clinic|center)"), F.lit("Clinic"))
                 .when(F.col("practice_name").rlike("(?i)(group|practice)"), F.lit("Group Practice"))
                 .otherwise(F.lit("Other Organization")),
            )
            .withColumn(
                "years_enrolled",
                F.round(F.datediff(F.current_date(), F.col("enrollment_date")) / 365.25, 1),
            )
            .withColumn(
                "is_hospital",
                F.when(F.col("practice_name").rlike("(?i)(hospital|medical center)"), F.lit(True))
                 .otherwise(F.lit(False)),
            )
        )

        # Deduplicate on practice_id and state instead of npi
        df_deduped = df_derived.dropDuplicates(["practice_id", "state"])
        log_record_counts(df_deduped, "after_dedup", logger)

        df_qc = df_deduped.withColumn(
            "dq_has_address",
            F.when(
                F.col("address_line1").isNotNull() & (F.trim(F.col("address_line1")) != ""),
                F.lit(True),
            ).otherwise(F.lit(False)),
        )

        # Final selection without npi
        df_final = df_qc.select(
            "practice_id", "pac_id", "practice_name", "practice_type", "is_hospital",
            "address_line1", "address_line2", "city", "state", "zip",
            "phone", "enrollment_date", "years_enrolled", "status",
            "dq_has_address",
            "_pipeline_execution_id", "_pipeline_ingested_at", "_pipeline_source_file",
        )

        log_record_counts(df_final, "final_output", logger)
        return df_final
    
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="PECOS Practices ETL")
    parser.add_argument("--execution-id", required=True)
    parser.add_argument("--config", default="config/pipeline_config.yaml")
    args = parser.parse_args()

    job = PracticesETL(config_path=args.config)
    result = job.run(args.execution_id)
    print(f"Job completed with status: {result['status']}")
