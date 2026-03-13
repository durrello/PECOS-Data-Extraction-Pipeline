"""
PECOS Pipeline — AWS Glue ETL: Detail Tables
=============================================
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
            Subject=f"[PECOS] {status} — detail_tables — {execution_id}",
            Message=json.dumps({"pipeline":"PECOS-Extraction-Pipeline","job":"detail_tables",
                "execution_id":execution_id,"status":status,
                "timestamp":datetime.now(timezone.utc).isoformat(),"details":details}, default=str),
        )
    except Exception as e:
        get_logger("pecos.notify").warning("SNS failed: %s", e)

REASON_CODE_MAP = {
    "01":"Initial Enrollment","02":"Re-enrollment after Gap","03":"Change of Information",
    "04":"Reactivation","05":"Voluntary Termination","06":"Involuntary Termination",
    "07":"Death","08":"Fraud/Abuse Termination","09":"License Revocation","10":"Administrative Action",
}

def run(execution_id, config):
    log = get_logger("pecos.glue.detail_tables")
    log.info("JOB_START | execution_id=%s | job=detail_tables", execution_id)

    ds          = config["datasets"]["detail_tables"]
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
    df = (df.withColumn("npi",       F.lpad(F.col("npi").cast("string"), 10, "0"))
            .withColumn("group_npi", F.lpad(F.col("group_npi").cast("string"), 10, "0"))
            .withColumn("state",     F.upper(F.trim(F.col("state"))))
            .withColumn("enrollment_type", F.trim(F.col("enrollment_type")))
            .withColumn("program_type",    F.trim(F.col("program_type")))
            .withColumn("status",          F.upper(F.trim(F.col("status")))))

    df = (df.withColumn("enrollment_date", F.to_date(F.col("enrollment_date"), "yyyy-MM-dd"))
            .withColumn("effective_date",  F.to_date(F.col("effective_date"),  "yyyy-MM-dd"))
            .withColumn("termination_date",F.to_date(F.col("termination_date"),"yyyy-MM-dd")))

    reason_expr = F.create_map(*[F.lit(x) for pair in REASON_CODE_MAP.items() for x in pair])
    df = df.withColumn("reason_description_derived",
        F.coalesce(reason_expr[F.col("reason_code")], F.col("reason_description"), F.lit("Unknown")))

    df = df.withColumn("enrollment_duration_days",
        F.when(F.col("termination_date").isNotNull(),
               F.datediff(F.col("termination_date"), F.col("effective_date")))
         .otherwise(F.datediff(F.current_date(), F.col("effective_date"))))

    df = (df.withColumn("is_recent_enrollment",
              F.when(F.datediff(F.current_date(), F.col("enrollment_date")) <= 180, F.lit(True))
               .otherwise(F.lit(False)))
            .withColumn("is_stale_record",
              F.when((F.col("status") == "A") &
                     (F.datediff(F.current_date(), F.col("effective_date")) > 1825), F.lit(True))
               .otherwise(F.lit(False)))
            .withColumn("is_reassigned",
              F.when(F.upper(F.col("reassignment_flag")) == "Y", F.lit(True))
               .otherwise(F.lit(False))))

    gw = Window.partitionBy("group_npi")
    df = (df.withColumn("group_total_enrollments", F.count("enrollment_id").over(gw))
            .withColumn("group_reassigned_count",  F.sum(F.col("is_reassigned").cast("int")).over(gw))
            .withColumn("group_reassignment_rate",
                F.round(F.col("group_reassigned_count") / F.col("group_total_enrollments"), 4)))

    df = df.withColumn("termination_type",
        F.when(F.col("termination_date").isNull(),              F.lit("Active"))
         .when(F.col("reason_code").isin("05"),                 F.lit("Voluntary"))
         .when(F.col("reason_code").isin("06","08","09","10"),  F.lit("Involuntary"))
         .when(F.col("reason_code") == "07",                    F.lit("Deceased"))
         .otherwise(F.lit("Other")))

    df = df.dropDuplicates(["enrollment_id"])

    df = df.select(
        "enrollment_id","npi","pac_id","group_npi","enrollment_type","program_type",
        "specialty_code","state","status","enrollment_date","effective_date","termination_date",
        "enrollment_duration_days","reason_code","reason_description_derived","termination_type",
        "reassignment_flag","is_reassigned","is_recent_enrollment","is_stale_record",
        "group_total_enrollments","group_reassigned_count","group_reassignment_rate",
        "_pipeline_execution_id","_pipeline_ingested_at","_pipeline_source_file",
    )

    log.info("LOAD | Writing Parquet → %s", output_path)
    df.write.mode("overwrite").partitionBy("state","status").parquet(output_path)
    records_written = df.count()
    log.info("LOAD | %d rows written", records_written)

    result = {"job":"detail_tables","status":"SUCCESS","execution_id":execution_id,
              "records_read":records_read,"records_written":records_written,
              "output_path":output_path,"completed_at":datetime.now(timezone.utc).isoformat()}
    log.info("JOB_COMPLETE | %s", json.dumps(result))
    return result

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--execution-id", required=True)
    parser.add_argument("--config", required=True)
    args, _ = parser.parse_known_args()
    log = get_logger("pecos.glue.detail_tables")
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
