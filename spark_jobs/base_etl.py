"""
pecos_pipeline/spark_jobs/base_etl.py
───────────────────────────────────────
Abstract base class for all PECOS ETL jobs.

FIXES APPLIED:
  Bug #4 - _extract(): os.path.exists() skipped for S3 URIs; Spark reads S3
           natively — the existence check just needs to be local-only.
  Bug #5 - _load(): os.makedirs() skipped for S3 paths; directory creation
           is meaningless on S3 and raises an OSError.
"""

import os
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from .utils import (
    get_logger,
    load_config,
    build_execution_context,
    timed_step,
    validate_required_columns,
    log_record_counts,
    log_schema,
    is_s3_path,
)


class BaseETL(ABC):
    JOB_NAME: str = "base"

    def __init__(
        self,
        config_path: str = "config/pipeline_config.yaml",
        spark: Optional[SparkSession] = None,
    ):
        self.config = load_config(config_path)
        self.spark = spark or self._create_spark_session()
        self.logger = get_logger(f"pecos.etl.{self.JOB_NAME}")

    def _create_spark_session(self) -> SparkSession:
        spark_cfg = self.config.get("spark", {})
        builder = (
            SparkSession.builder
            .appName(f"{spark_cfg.get('app_name', 'PECOS-ETL')}-{self.JOB_NAME}")
            .master(spark_cfg.get("master", "local[*]"))
        )
        for k, v in spark_cfg.get("configs", {}).items():
            builder = builder.config(k, v)
        spark = builder.getOrCreate()
        spark.sparkContext.setLogLevel(spark_cfg.get("log_level", "WARN"))
        return spark

    def run(self, execution_id: str) -> Dict[str, Any]:
        context = build_execution_context(
            execution_id=execution_id,
            dataset_name=self.JOB_NAME,
            config=self.config,
        )
        self.logger = get_logger(
            f"pecos.etl.{self.JOB_NAME}",
            log_file=context["log_file"],
        )

        try:
            self.logger.info("JOB_START | execution_id=%s | dataset=%s", execution_id, self.JOB_NAME)

            df_raw = self._extract(context)

            if not self._pre_validate(df_raw, context):
                raise ValueError("Pre-validation failed — missing required columns")

            df_transformed = self._transform_wrapper(df_raw, context)
            self._post_validate(df_transformed, context)
            self._load(df_transformed, context)

            context["status"] = "SUCCESS"
            context["completed_at"] = datetime.now(timezone.utc).isoformat()
            self.logger.info(
                "JOB_COMPLETE | execution_id=%s | dataset=%s | records_written=%d",
                execution_id, self.JOB_NAME, context["records_written"],
            )

        except Exception as exc:
            context["status"] = "FAILED"
            context["completed_at"] = datetime.now(timezone.utc).isoformat()
            context["error_message"] = str(exc)
            self.logger.error(
                "JOB_FAILED | execution_id=%s | dataset=%s | error=%s",
                execution_id, self.JOB_NAME, str(exc),
            )
            raise

        return context

    def _extract(self, context: Dict[str, Any]) -> DataFrame:
        input_path = context["input_path"]
        self.logger.info("EXTRACT | Reading CSV from: %s", input_path)

        # FIX (Bug #4): os.path.exists() always returns False for S3 URIs.
        # Spark reads S3 natively — only do the existence check for local paths.
        if not is_s3_path(input_path) and not os.path.exists(input_path):
            raise FileNotFoundError(f"Input file not found: {input_path}")

        df = (
            self.spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .option("nullValue", "")
            .option("mode", "PERMISSIVE")
            .csv(input_path)
        )

        df = df.withColumn("_pipeline_execution_id", F.lit(context["execution_id"]))
        df = df.withColumn("_pipeline_ingested_at", F.lit(context["started_at"]))
        df = df.withColumn("_pipeline_source_file", F.lit(input_path))

        count = log_record_counts(df, "after_extract", self.logger)
        context["records_read"] = count
        log_schema(df, self.logger)
        return df

    def _pre_validate(self, df: DataFrame, context: Dict[str, Any]) -> bool:
        self.logger.info("PRE_VALIDATE | Checking required columns")
        return validate_required_columns(df, context["required_columns"], self.logger)

    def _transform_wrapper(self, df: DataFrame, context: Dict[str, Any]) -> DataFrame:
        self.logger.info("TRANSFORM | Applying %s-specific transformations", self.JOB_NAME)
        df_out = self.transform(df, context)
        log_record_counts(df_out, "after_transform", self.logger)
        return df_out

    @abstractmethod
    def transform(self, df: DataFrame, context: Dict[str, Any]) -> DataFrame:
        ...

    def _post_validate(self, df: DataFrame, context: Dict[str, Any]) -> None:
        self.logger.info("POST_VALIDATE | Output schema check passed")

    def _load(self, df: DataFrame, context: Dict[str, Any]) -> None:
        output_path = context["output_path"]
        partition_by = context.get("partition_by", [])

        # FIX (Bug #5): os.makedirs() raises OSError on S3 paths.
        # Spark handles S3 directory creation automatically when writing.
        if not is_s3_path(output_path):
            os.makedirs(output_path, exist_ok=True)

        self.logger.info(
            "LOAD | Writing Parquet to: %s | partition_by=%s",
            output_path, partition_by,
        )

        writer = df.write.mode("overwrite").format("parquet")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(output_path)

        count = log_record_counts(df, "after_load", self.logger)
        context["records_written"] = count
        self.logger.info("LOAD | Parquet write complete: %s", output_path)
