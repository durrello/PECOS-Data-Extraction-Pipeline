"""
pecos_pipeline/spark_jobs/etl_canonical_providers.py
─────────────────────────────────────────────────────
ETL job for the Canonical Providers dataset from PECOS.

The canonical provider table is the golden record layer:
it de-duplicates individuals and organizations into a single
authoritative provider identity used for joins across all PECOS tables.

Transformations:
  - Separate individuals vs. organizations
  - Build canonical full name (individual) or org name
  - Derive telehealth eligibility flags
  - Compute participation score (Medicare + Medicaid + Telehealth)
  - Handle NULL secondary specialties gracefully
  - Deduplicate on canonical_id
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


class CanonicalProvidersETL(BaseETL):
    """
    Builds the canonical provider golden record from raw PECOS data.
    This is the reference table joined by all downstream PECOS consumers.
    """

    JOB_NAME = "canonical_providers"

    def transform(self, df: DataFrame, context: Dict[str, Any]) -> DataFrame:
        logger = get_logger(
            f"pecos.etl.{self.JOB_NAME}",
            log_file=context["log_file"],
        )
        exec_id = context["execution_id"]

        # ── 1. Standardize NPIs ───────────────────────────────
        logger.info("[%s] Standardizing NPI", exec_id)
        df_npi = (
            df
            .withColumn("npi", F.lpad(F.col("npi").cast("string"), 10, "0"))
            .withColumn("state", F.upper(F.trim(F.col("state"))))
            .withColumn("zip", F.lpad(F.col("zip").cast("string"), 5, "0"))
            .withColumn("provider_type", F.trim(F.col("provider_type")))
            .withColumn("primary_specialty", F.trim(F.col("primary_specialty")))
        )

        # ── 2. Parse last_updated date ────────────────────────
        df_dated = df_npi.withColumn(
            "last_updated",
            F.to_date(F.col("last_updated"), "yyyy-MM-dd"),
        )

        # ── 3. Build display name ─────────────────────────────
        logger.info("[%s] Building canonical display name", exec_id)
        df_named = df_dated.withColumn(
            "display_name",
            F.when(
                F.col("is_organization") == "Y",
                F.trim(F.col("practice_name")),
            ).otherwise(
                F.concat_ws(
                    " ",
                    F.initcap(F.trim(F.col("first_name"))),
                    F.initcap(F.trim(F.col("last_name"))),
                )
            ),
        )

        # ── 4. Participation score (0–3) ──────────────────────
        logger.info("[%s] Computing participation score", exec_id)
        bool_to_int = lambda col_name: (
            F.when(F.upper(F.col(col_name)) == "Y", F.lit(1)).otherwise(F.lit(0))
        )
        df_scored = (
            df_named
            .withColumn("medicare_score", bool_to_int("medicare_participation"))
            .withColumn("medicaid_score", bool_to_int("medicaid_participation"))
            .withColumn("telehealth_score", bool_to_int("telehealth"))
            .withColumn(
                "participation_score",
                F.col("medicare_score") + F.col("medicaid_score") + F.col("telehealth_score"),
            )
            .withColumn(
                "participation_tier",
                F.when(F.col("participation_score") == 3, F.lit("Full"))
                 .when(F.col("participation_score") == 2, F.lit("Partial"))
                 .when(F.col("participation_score") == 1, F.lit("Limited"))
                 .otherwise(F.lit("None")),
            )
        )

        # ── 5. Handle secondary specialty NULLs ───────────────
        df_spec = df_scored.withColumn(
            "secondary_specialty",
            F.when(
                F.col("secondary_specialty").isNull() |
                (F.trim(F.col("secondary_specialty")) == ""),
                F.lit("None"),
            ).otherwise(F.trim(F.col("secondary_specialty"))),
        )

        # ── 6. Window-based ranking (latest record per NPI) ───
        logger.info("[%s] Ranking records by last_updated per NPI", exec_id)
        window = Window.partitionBy("npi").orderBy(F.col("last_updated").desc())
        df_ranked = df_spec.withColumn("_row_rank", F.row_number().over(window))
        df_latest = df_ranked.filter(F.col("_row_rank") == 1).drop("_row_rank")

        # ── 7. Deduplication on canonical_id ──────────────────
        df_deduped = df_latest.dropDuplicates(["canonical_id"])
        log_record_counts(df_deduped, "after_dedup", logger)

        # ── 8. Final column selection ─────────────────────────
        df_final = df_deduped.select(
            "canonical_id",
            "npi",
            "pac_id",
            "provider_type",
            "display_name",
            "first_name",
            "last_name",
            "practice_name",
            "is_organization",
            "primary_specialty",
            "secondary_specialty",
            "state",
            "zip",
            "last_updated",
            "medicare_participation",
            "medicaid_participation",
            "telehealth",
            "participation_score",
            "participation_tier",
            "_pipeline_execution_id",
            "_pipeline_ingested_at",
            "_pipeline_source_file",
        )

        log_record_counts(df_final, "final_output", logger)
        return df_final


if __name__ == "__main__":
    import argparse, json

    parser = argparse.ArgumentParser(description="PECOS Canonical Providers ETL")
    parser.add_argument("--execution-id", required=True)
    parser.add_argument("--config", default="config/pipeline_config.yaml")
    args = parser.parse_args()

    job = CanonicalProvidersETL(config_path=args.config)
    result = job.run(execution_id=args.execution_id)
    print(json.dumps(result, indent=2, default=str))
    sys.exit(0 if result["status"] == "SUCCESS" else 1)
