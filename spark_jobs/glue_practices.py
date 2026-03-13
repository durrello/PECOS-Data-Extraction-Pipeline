"""
PECOS Pipeline — AWS Glue ETL: Practices
=========================================
FULLY SELF-CONTAINED. Zero imports from spark_jobs/.
"""

import sys, os, json, logging, argparse
from datetime import datetime, timezone
from typing import Any, Dict

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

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
            Subject=f"[PECOS] {status} — practices — {execution_id}",
            Message=json.dumps({"pipeline": "PECOS-Extraction-Pipeline", "job": "practices",
                "execution_id": execution_id, "status": status,
                "timestamp": datetime.now(timezone.utc).isoformat(), "details": details}, default=str),
        )
    except Exception as e:
        get_logger("pecos.notify").warning("SNS failed: %s", e)

REGION_MAP = {
    "CT":"Northeast","ME":"Northeast","MA":"Northeast","NH":"Northeast","RI":"Northeast","VT":"Northeast",
    "NJ":"Northeast","NY":"Northeast","PA":"Northeast",
    "IN":"Midwest","IL":"Midwest","MI":"Midwest","OH":"Midwest","WI":"Midwest",
    "IA":"Midwest","KS":"Midwest","MN":"Midwest","MO":"Midwest","NE":"Midwest","ND":"Midwest","SD":"Midwest",
    "DE":"South","FL":"South","GA":"South","MD":"South","NC":"South","SC":"South","VA":"South","DC":"South","WV":"South",
    "AL":"South","KY":"South","MS":"South","TN":"South",
    "AR":"South","LA":"South","OK":"South","TX":"South",
    "AZ":"West","CO":"West","ID":"West","MT":"West","NV":"West","NM":"West","UT":"West","WY":"West",
    "AK":"West","CA":"West","HI":"West","OR":"West","WA":"West",
}

def run(execution_id, config):
    log = get_logger("pecos.glue.practices")
    log.info("JOB_START | execution_id=%s | job=practices", execution_id)

    ds          = config["datasets"]["practices"]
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
    df = df.filter(F.col("status") == "A")
    df = df.withColumn("state", F.upper(F.trim(F.col("state"))))
    df = df.withColumn("zip",   F.lpad(F.col("zip").cast("string"), 5, "0"))
    df = df.withColumn("enrollment_date", F.to_date(F.col("enrollment_date"), "yyyy-MM-dd"))
    df = df.withColumn("num_providers", F.col("num_providers").cast("int"))
    df = df.withColumn("practice_size_category",
        F.when(F.col("num_providers") == 1,  F.lit("Solo"))
         .when(F.col("num_providers") <= 10, F.lit("Small"))
         .when(F.col("num_providers") <= 50, F.lit("Medium"))
         .otherwise(F.lit("Large")))

    # Region mapping via join
    region_rows = [(k, v) for k, v in REGION_MAP.items()]
    region_df   = spark.createDataFrame(region_rows, ["state_code", "region"])
    df = df.join(region_df, df.state == region_df.state_code, "left").drop("state_code")
    df = df.withColumn("region", F.coalesce(F.col("region"), F.lit("Other")))
    df = df.withColumn("is_multi_specialty",
        F.when(F.col("specialty_mix").contains(","), F.lit(True)).otherwise(F.lit(False)))
    df = df.dropDuplicates(["practice_id"])

    df = df.select(
        "practice_id","practice_name","address_line1","city","state","zip",
        "phone","enrollment_date","status","group_npi","pac_id",
        "num_providers","specialty_mix","practice_size_category","region","is_multi_specialty",
        "_pipeline_execution_id","_pipeline_ingested_at","_pipeline_source_file",
    )

    log.info("LOAD | Writing Parquet → %s", output_path)
    df.write.mode("overwrite").partitionBy("state").parquet(output_path)
    records_written = df.count()
    log.info("LOAD | %d rows written", records_written)

    result = {"job":"practices","status":"SUCCESS","execution_id":execution_id,
              "records_read":records_read,"records_written":records_written,
              "output_path":output_path,"completed_at":datetime.now(timezone.utc).isoformat()}
    log.info("JOB_COMPLETE | %s", json.dumps(result))
    return result

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--execution-id", required=True)
    parser.add_argument("--config", required=True)
    args, _ = parser.parse_known_args()
    log = get_logger("pecos.glue.practices")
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
