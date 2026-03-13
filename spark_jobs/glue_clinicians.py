"""
PECOS Pipeline — AWS Glue ETL: Clinicians
==========================================
FULLY SELF-CONTAINED. Zero imports from spark_jobs/.

ROOT CAUSE FIX: ModuleNotFoundError: No module named 'spark_jobs'
  Glue runs each script in total isolation on a separate container.
  `from spark_jobs.base_etl import BaseETL` fails because there is
  no spark_jobs package on the Glue worker's Python path.
  Solution: inline every utility — config loader, logger, S3 path
  helper — directly into this file. No external package needed.
"""

import sys
import os
import json
import logging
import argparse
from datetime import datetime, timezone
from typing import Any, Dict

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ─────────────────────────────────────────────────────────────
# INLINED UTILITIES
# ─────────────────────────────────────────────────────────────

def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        logger.setLevel(logging.INFO)
        h = logging.StreamHandler(sys.stdout)
        h.setFormatter(logging.Formatter(
            "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%S",
        ))
        logger.addHandler(h)
    return logger

def load_config_from_s3(s3_uri: str) -> Dict[str, Any]:
    import boto3, yaml
    from urllib.parse import urlparse
    p = urlparse(s3_uri)
    obj = boto3.client("s3").get_object(Bucket=p.netloc, Key=p.path.lstrip("/"))
    return yaml.safe_load(obj["Body"].read().decode("utf-8"))

def s3_join(base: str, *parts: str) -> str:
    r = base.rstrip("/")
    for p in parts:
        r = r.rstrip("/") + "/" + p.lstrip("/")
    return r

def notify(config: Dict, execution_id: str, status: str, details: Dict) -> None:
    arn = config.get("notifications", {}).get("sns_topic_arn")
    if not arn:
        return
    try:
        import boto3
        boto3.client("sns").publish(
            TopicArn=arn,
            Subject=f"[PECOS] {status} — clinicians — {execution_id}",
            Message=json.dumps({
                "pipeline": "PECOS-Extraction-Pipeline", "job": "clinicians",
                "execution_id": execution_id, "status": status,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "details": details,
            }, default=str),
        )
    except Exception as e:
        get_logger("pecos.notify").warning("SNS failed: %s", e)

# ─────────────────────────────────────────────────────────────
# ETL
# ─────────────────────────────────────────────────────────────

def run(execution_id: str, config: Dict[str, Any]) -> Dict[str, Any]:
    log = get_logger("pecos.glue.clinicians")
    log.info("JOB_START | execution_id=%s | job=clinicians", execution_id)

    ds          = config["datasets"]["clinicians"]
    input_path  = s3_join(config["paths"]["base_input_dir"],  ds["input_file"])
    output_path = s3_join(config["paths"]["base_output_dir"], ds["output_dir"])
    started_at  = datetime.now(timezone.utc).isoformat()
    log.info("Input : %s", input_path)
    log.info("Output: %s", output_path)

    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # Extract
    df = (spark.read
          .option("header", "true").option("inferSchema", "true")
          .option("nullValue", "").option("mode", "PERMISSIVE")
          .csv(input_path))
    df = (df.withColumn("_pipeline_execution_id", F.lit(execution_id))
            .withColumn("_pipeline_ingested_at",  F.lit(started_at))
            .withColumn("_pipeline_source_file",  F.lit(input_path)))
    records_read = df.count()
    log.info("EXTRACT | %d rows", records_read)

    # Transform
    df = df.filter(F.col("status") == "A")
    df = df.withColumn("npi",   F.lpad(F.col("npi").cast("string"), 10, "0"))
    df = df.withColumn("state", F.upper(F.trim(F.col("state"))))
    df = df.withColumn("last_name",  F.initcap(F.trim(F.col("last_name"))))
    df = df.withColumn("first_name", F.initcap(F.trim(F.col("first_name"))))
    df = df.withColumn("specialty_description", F.trim(F.col("specialty_description")))
    df = df.withColumn("zip", F.lpad(F.col("zip").cast("string"), 5, "0"))
    df = df.withColumn("enrollment_date", F.to_date(F.col("enrollment_date"), "yyyy-MM-dd"))
    df = df.withColumn("is_individual",
        F.when(F.col("credential").isin("MD","DO","NP","PA","RN","DDS","DMD"), F.lit(True))
         .otherwise(F.lit(False)))
    df = df.withColumn("credential_group",
        F.when(F.col("credential").isin("MD","DO"), F.lit("Physician"))
         .when(F.col("credential").isin("NP","PA"), F.lit("Mid-Level"))
         .when(F.col("credential") == "RN",         F.lit("Nursing"))
         .otherwise(F.lit("Other")))
    df = df.withColumn("years_enrolled",
        F.round(F.datediff(F.current_date(), F.col("enrollment_date")) / 365.25, 1))
    df = df.withColumn("full_name",
        F.concat_ws(" ", F.col("first_name"), F.col("last_name")))
    df = df.dropDuplicates(["npi", "state"])
    df = df.withColumn("dq_has_specialty",
        F.when(F.col("specialty_code").isNotNull() &
               (F.trim(F.col("specialty_code")) != ""), F.lit(True))
         .otherwise(F.lit(False)))
    df = df.select(
        "npi","pac_id","last_name","first_name","full_name",
        "credential","credential_group","is_individual",
        "specialty_code","specialty_description","state","zip",
        "practice_name","enrollment_date","years_enrolled","status",
        "dq_has_specialty",
        "_pipeline_execution_id","_pipeline_ingested_at","_pipeline_source_file",
    )

    # Load
    log.info("LOAD | Writing Parquet → %s", output_path)
    df.write.mode("overwrite").partitionBy("state").parquet(output_path)
    records_written = df.count()
    log.info("LOAD | %d rows written", records_written)

    result = {
        "job": "clinicians", "status": "SUCCESS",
        "execution_id": execution_id,
        "input_path": input_path, "output_path": output_path,
        "records_read": records_read, "records_written": records_written,
        "completed_at": datetime.now(timezone.utc).isoformat(),
    }
    log.info("JOB_COMPLETE | %s", json.dumps(result))
    return result

# ─────────────────────────────────────────────────────────────
# ENTRYPOINT
# ─────────────────────────────────────────────────────────────
if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--execution-id", required=True)
    parser.add_argument("--config", required=True)
    args, _ = parser.parse_known_args()
    log = get_logger("pecos.glue.clinicians")
    try:
        config = load_config_from_s3(args.config)
        result = run(args.execution_id, config)
        notify(config, args.execution_id, "SUCCESS", result)
    except Exception as exc:
        log.exception("FATAL | %s", exc)
        try:
            config = load_config_from_s3(args.config)
            notify(config, args.execution_id, "FAILED", {"error": str(exc)})
        except Exception:
            pass
        sys.exit(1)
