"""
PECOS Pipeline — AWS Glue ETL: Canonical Providers
===================================================
FULLY SELF-CONTAINED. Zero imports from spark_jobs/.
"""

import sys, os, json, logging, argparse
from datetime import datetime, timezone
from typing import Any, Dict

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def get_logger(name):
    logger = logging.getLogger(name)
    if not logger.handlers:
        logger.setLevel(logging.INFO)
        h = logging.StreamHandler(sys.stdout)
        h.setFormatter(logging.Formatter("%(asctime)s | %(levelname)-8s | %(name)s | %(message)s", datefmt="%Y-%m-%dT%H:%M:%S"))
        logger.addHandler(h)
    return logger

def load_config_from_s3(s3_uri):
    import boto3, yaml
    from urllib.parse import urlparse
    p = urlparse(s3_uri)
    obj = boto3.client("s3").get_object(Bucket=p.netloc, Key=p.path.lstrip("/"))
    return yaml.safe_load(obj["Body"].read().decode("utf-8"))

def s3_join(base, *parts):
    r = base.rstrip("/")
    for p in parts:
        r = r.rstrip("/") + "/" + p.lstrip("/")
    return r

def notify(config, execution_id, status, details):
    arn = config.get("notifications", {}).get("sns_topic_arn")
    if not arn: return
    try:
        import boto3
        boto3.client("sns").publish(
            TopicArn=arn,
            Subject=f"[PECOS] {status} — canonical_providers — {execution_id}",
            Message=json.dumps({"pipeline":"PECOS-Extraction-Pipeline","job":"canonical_providers",
                "execution_id":execution_id,"status":status,
                "timestamp":datetime.now(timezone.utc).isoformat(),"details":details}, default=str),
        )
    except Exception as e:
        get_logger("pecos.notify").warning("SNS failed: %s", e)

def run(execution_id, config):
    log = get_logger("pecos.glue.canonical_providers")
    log.info("JOB_START | execution_id=%s | job=canonical_providers", execution_id)

    ds          = config["datasets"]["canonical_providers"]
    input_path  = s3_join(config["paths"]["base_input_dir"],  ds["input_file"])
    output_path = s3_join(config["paths"]["base_output_dir"], ds["output_dir"])
    started_at  = datetime.now(timezone.utc).isoformat()

    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df = (spark.read.option("header","true").option("inferSchema","true")
          .option("nullValue","").option("mode","PERMISSIVE").csv(input_path))
    df = (df.withColumn("_pipeline_execution_id", F.lit(execution_id))
            .withColumn("_pipeline_ingested_at",  F.lit(started_at))
            .withColumn("_pipeline_source_file",  F.lit(input_path)))
    records_read = df.count()
    log.info("EXTRACT | %d rows", records_read)

    # Transform
    df = df.withColumn("npi",   F.lpad(F.col("npi").cast("string"), 10, "0"))
    df = df.withColumn("state", F.upper(F.trim(F.col("state"))))
    df = df.withColumn("zip",   F.lpad(F.col("zip").cast("string"), 5, "0"))
    df = df.withColumn("provider_type",    F.trim(F.col("provider_type")))
    df = df.withColumn("primary_specialty",F.trim(F.col("primary_specialty")))
    df = df.withColumn("last_updated", F.to_date(F.col("last_updated"), "yyyy-MM-dd"))

    df = df.withColumn("display_name",
        F.when(F.col("is_organization") == "Y", F.trim(F.col("practice_name")))
         .otherwise(F.concat_ws(" ", F.initcap(F.trim(F.col("first_name"))),
                                     F.initcap(F.trim(F.col("last_name"))))))

    bool_int = lambda c: F.when(F.upper(F.col(c)) == "Y", F.lit(1)).otherwise(F.lit(0))
    df = (df.withColumn("medicare_score",  bool_int("medicare_participation"))
            .withColumn("medicaid_score",  bool_int("medicaid_participation"))
            .withColumn("telehealth_score", bool_int("telehealth"))
            .withColumn("participation_score",
                F.col("medicare_score") + F.col("medicaid_score") + F.col("telehealth_score"))
            .withColumn("participation_tier",
                F.when(F.col("participation_score") == 3, F.lit("Full"))
                 .when(F.col("participation_score") == 2, F.lit("Partial"))
                 .when(F.col("participation_score") == 1, F.lit("Limited"))
                 .otherwise(F.lit("None"))))

    df = df.withColumn("secondary_specialty",
        F.when(F.col("secondary_specialty").isNull() | (F.trim(F.col("secondary_specialty")) == ""),
               F.lit("None"))
         .otherwise(F.trim(F.col("secondary_specialty"))))

    # Deduplicate: latest record per NPI
    w = Window.partitionBy("npi").orderBy(F.col("last_updated").desc())
    df = df.withColumn("_row_rank", F.row_number().over(w))
    df = df.filter(F.col("_row_rank") == 1).drop("_row_rank")
    df = df.dropDuplicates(["canonical_id"])

    df = df.select(
        "canonical_id","npi","pac_id","provider_type","display_name",
        "first_name","last_name","practice_name","is_organization",
        "primary_specialty","secondary_specialty","state","zip","last_updated",
        "medicare_participation","medicaid_participation","telehealth",
        "participation_score","participation_tier",
        "_pipeline_execution_id","_pipeline_ingested_at","_pipeline_source_file",
    )

    log.info("LOAD | Writing Parquet → %s", output_path)
    df.write.mode("overwrite").partitionBy("state").parquet(output_path)
    records_written = df.count()
    log.info("LOAD | %d rows written", records_written)

    result = {"job":"canonical_providers","status":"SUCCESS","execution_id":execution_id,
              "records_read":records_read,"records_written":records_written,
              "output_path":output_path,"completed_at":datetime.now(timezone.utc).isoformat()}
    log.info("JOB_COMPLETE | %s", json.dumps(result))
    return result

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--execution-id", required=True)
    parser.add_argument("--config", required=True)
    args, _ = parser.parse_known_args()
    log = get_logger("pecos.glue.canonical_providers")
    try:
        config = load_config_from_s3(args.config)
        result = run(args.execution_id, config)
        notify(config, args.execution_id, "SUCCESS", result)
    except Exception as exc:
        log.exception("FATAL | %s", exc)
        try:
            config = load_config_from_s3(args.config)
            notify(config, args.execution_id, "FAILED", {"error": str(exc)})
        except Exception: pass
        sys.exit(1)
