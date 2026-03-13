"""
pecos_pipeline/spark_jobs/etl_clinicians.py

FIX (Bug #8): removed nonexistent 'from notifications import send_notification'
              import that caused an ImportError on every run.
"""

import sys
import os
import json
import argparse
from typing import Any, Dict

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from spark_jobs.base_etl import BaseETL
from spark_jobs.utils import get_logger, log_record_counts


class CliniciansETL(BaseETL):
    JOB_NAME = "clinicians"

    def transform(self, df: DataFrame, context: Dict[str, Any]) -> DataFrame:
        logger = get_logger(f"pecos.etl.{self.JOB_NAME}", log_file=context["log_file"])
        exec_id = context["execution_id"]

        active_status = context.get("active_status_value", "A")
        logger.info("[%s] Filtering to active providers (status=%s)", exec_id, active_status)
        df_active = df.filter(F.col("status") == active_status)
        log_record_counts(df_active, "after_active_filter", logger)

        df_npi = df_active.withColumn("npi", F.lpad(F.col("npi").cast("string"), 10, "0"))

        df_norm = (
            df_npi
            .withColumn("state", F.upper(F.trim(F.col("state"))))
            .withColumn("last_name", F.initcap(F.trim(F.col("last_name"))))
            .withColumn("first_name", F.initcap(F.trim(F.col("first_name"))))
            .withColumn("specialty_description", F.trim(F.col("specialty_description")))
            .withColumn("zip", F.lpad(F.col("zip").cast("string"), 5, "0"))
        )

        df_dated = df_norm.withColumn("enrollment_date", F.to_date(F.col("enrollment_date"), "yyyy-MM-dd"))

        df_derived = (
            df_dated
            .withColumn(
                "is_individual",
                F.when(F.col("credential").isin("MD", "DO", "NP", "PA", "RN", "DDS", "DMD"), F.lit(True))
                 .otherwise(F.lit(False)),
            )
            .withColumn(
                "credential_group",
                F.when(F.col("credential").isin("MD", "DO"), F.lit("Physician"))
                 .when(F.col("credential").isin("NP", "PA"), F.lit("Mid-Level"))
                 .when(F.col("credential") == "RN", F.lit("Nursing"))
                 .otherwise(F.lit("Other")),
            )
            .withColumn(
                "years_enrolled",
                F.round(F.datediff(F.current_date(), F.col("enrollment_date")) / 365.25, 1),
            )
            .withColumn("full_name", F.concat_ws(" ", F.col("first_name"), F.col("last_name")))
        )

        df_deduped = df_derived.dropDuplicates(["npi", "state"])
        log_record_counts(df_deduped, "after_dedup", logger)

        df_qc = df_deduped.withColumn(
            "dq_has_specialty",
            F.when(
                F.col("specialty_code").isNotNull() & (F.trim(F.col("specialty_code")) != ""),
                F.lit(True),
            ).otherwise(F.lit(False)),
        )

        df_final = df_qc.select(
            "npi", "pac_id", "last_name", "first_name", "full_name",
            "credential", "credential_group", "is_individual",
            "specialty_code", "specialty_description", "state", "zip",
            "practice_name", "enrollment_date", "years_enrolled", "status",
            "dq_has_specialty",
            "_pipeline_execution_id", "_pipeline_ingested_at", "_pipeline_source_file",
        )

        log_record_counts(df_final, "final_output", logger)
        return df_final


if __name__ == "__main__":
    # FIX (Bug #8): removed nonexistent 'from notifications import send_notification'
    parser = argparse.ArgumentParser(description="PECOS Clinicians ETL")
    parser.add_argument("--execution-id", required=True)
    parser.add_argument("--config", default="config/pipeline_config.yaml")
    args = parser.parse_args()

    job = CliniciansETL(config_path=args.config)
    result = job.run(execution_id=args.execution_id)

    print("\n" + "=" * 60)
    print(json.dumps(result, indent=2, default=str))
    sys.exit(0 if result["status"] == "SUCCESS" else 1)
