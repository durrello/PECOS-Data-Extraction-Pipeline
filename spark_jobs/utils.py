"""
pecos_pipeline/spark_jobs/utils.py
───────────────────────────────────
Shared utilities: logging, config loader, notifications, timing decorators.

FIXES APPLIED:
  Bug #6 - build_execution_context: S3 URIs assembled with path_join(), not
           os.path.join() which corrupts s3:// → s3:/
  Bug #7 - log_schema: uses public df.schema.simpleString() instead of
           private _jdf.schema().treeString() JVM bridge (breaks on EMR)
"""

import os
import sys
import json
import time
import logging
import functools
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Optional

import yaml


# ─────────────────────────────────────────────────────────────
# PATH HELPERS  (Bug #6 fix)
# ─────────────────────────────────────────────────────────────

def path_join(base: str, *parts: str) -> str:
    """
    Join path segments that may be S3 URIs or local paths.
    os.path.join('s3://bucket', 'key') → 's3:/bucket/key' on Linux (WRONG).
    This function preserves the s3:// scheme correctly.
    """
    if base.startswith("s3://") or base.startswith("s3a://"):
        result = base.rstrip("/")
        for part in parts:
            result = result.rstrip("/") + "/" + part.lstrip("/")
        return result
    return os.path.join(base, *parts)


def is_s3_path(path: str) -> bool:
    return isinstance(path, str) and (path.startswith("s3://") or path.startswith("s3a://"))


# ─────────────────────────────────────────────────────────────
# LOGGING
# ─────────────────────────────────────────────────────────────

def get_logger(name: str, log_file: Optional[str] = None, level: str = "INFO") -> logging.Logger:
    logger = logging.getLogger(name)
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))

    if logger.handlers:
        return logger

    fmt = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)-35s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )

    ch = logging.StreamHandler(sys.stdout)
    ch.setFormatter(fmt)
    logger.addHandler(ch)

    # Only write local log files — S3 paths are handled by CloudWatch on EMR
    if log_file and not is_s3_path(log_file):
        Path(log_file).parent.mkdir(parents=True, exist_ok=True)
        fh = logging.FileHandler(log_file, encoding="utf-8")
        fh.setFormatter(fmt)
        logger.addHandler(fh)

    return logger


# ─────────────────────────────────────────────────────────────
# CONFIG LOADER
# ─────────────────────────────────────────────────────────────

def load_config(config_path: str = "config/pipeline_config.yaml") -> Dict[str, Any]:
    """Load YAML config from local path or S3 URI."""
    if is_s3_path(config_path):
        return _load_config_from_s3(config_path)
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")
    with open(path, "r") as f:
        return yaml.safe_load(f)


def _load_config_from_s3(s3_uri: str) -> Dict[str, Any]:
    try:
        import boto3
        from urllib.parse import urlparse
        parsed = urlparse(s3_uri)
        bucket = parsed.netloc
        key = parsed.path.lstrip("/")
        obj = boto3.client("s3").get_object(Bucket=bucket, Key=key)
        return yaml.safe_load(obj["Body"].read().decode("utf-8"))
    except Exception as e:
        raise RuntimeError(f"Failed to load config from S3 ({s3_uri}): {e}") from e


def get_dataset_config(config: Dict[str, Any], dataset_name: str) -> Dict[str, Any]:
    datasets = config.get("datasets", {})
    if dataset_name not in datasets:
        raise ValueError(
            f"Dataset '{dataset_name}' not found in config. "
            f"Available: {list(datasets.keys())}"
        )
    return datasets[dataset_name]


# ─────────────────────────────────────────────────────────────
# EXECUTION CONTEXT  (Bug #6 fix)
# ─────────────────────────────────────────────────────────────

def build_execution_context(
    execution_id: str,
    dataset_name: str,
    config: Dict[str, Any],
) -> Dict[str, Any]:
    ds_cfg = get_dataset_config(config, dataset_name)
    
    # Use local paths if environment is "local", otherwise use S3 paths
    if config.get("pipeline", {}).get("environment") == "local":
        base_input = config["local_paths"]["base_input_dir"]
        base_output = config["local_paths"]["base_output_dir"]
        log_dir = config["local_paths"]["log_dir"]
    else:
        base_input = config["paths"]["base_input_dir"]
        base_output = config["paths"]["base_output_dir"]
        log_dir = config["paths"]["log_dir"]

    # FIX: path_join preserves s3:// scheme; os.path.join would corrupt it
    input_path = path_join(base_input, ds_cfg["input_file"])
    output_path = path_join(base_output, ds_cfg["output_dir"])

    # On EMR, CloudWatch captures stdout — no local log file needed
    log_file = (
        None if is_s3_path(log_dir)
        else os.path.join(log_dir, f"{execution_id}_{dataset_name}.log")
    )

    return {
        "execution_id": execution_id,
        "dataset_name": dataset_name,
        "started_at": datetime.now(timezone.utc).isoformat(),
        "input_path": input_path,
        "output_path": output_path,
        "partition_by": ds_cfg.get("partition_by", []),
        "primary_key": ds_cfg.get("primary_key"),
        "required_columns": ds_cfg.get("required_columns", []),
        "active_status_value": ds_cfg.get("active_status_value"),
        "log_file": log_file,
        "status": "RUNNING",
        "records_read": 0,
        "records_written": 0,
        "errors": [],
    }


# ─────────────────────────────────────────────────────────────
# TIMING DECORATOR
# ─────────────────────────────────────────────────────────────

def timed_step(step_name: str):
    def decorator(fn: Callable) -> Callable:
        @functools.wraps(fn)
        def wrapper(context: Dict[str, Any], *args, **kwargs):
            logger = get_logger(f"pecos.{step_name}", log_file=context.get("log_file"))
            exec_id = context.get("execution_id", "UNKNOWN")
            dataset = context.get("dataset_name", "UNKNOWN")
            logger.info("STEP_START | execution_id=%s | dataset=%s | step=%s", exec_id, dataset, step_name)
            t0 = time.perf_counter()
            try:
                result = fn(context, *args, **kwargs)
                elapsed = time.perf_counter() - t0
                logger.info("STEP_END | execution_id=%s | dataset=%s | step=%s | status=SUCCESS | elapsed=%.3fs",
                            exec_id, dataset, step_name, elapsed)
                return result
            except Exception as exc:
                elapsed = time.perf_counter() - t0
                tb = traceback.format_exc()
                logger.error("STEP_ERROR | execution_id=%s | dataset=%s | step=%s | status=FAILED | elapsed=%.3fs | error=%s",
                             exec_id, dataset, step_name, elapsed, str(exc))
                context["errors"].append({
                    "step": step_name, "error": str(exc),
                    "traceback": tb, "timestamp": datetime.now(timezone.utc).isoformat(),
                })
                raise
        return wrapper
    return decorator


# ─────────────────────────────────────────────────────────────
# NOTIFICATIONS
# ─────────────────────────────────────────────────────────────

class Notifier:
    def __init__(self, config: Dict[str, Any]):
        self.mode = config.get("notifications", {}).get("mode", "local")
        self.sns_topic_arn = config.get("notifications", {}).get("sns_topic_arn")
        self.logger = get_logger("pecos.notifier")

    def notify(self, execution_id: str, status: str, details: Dict[str, Any]) -> None:
        msg = {
            "pipeline": "PECOS-Extraction-Pipeline",
            "execution_id": execution_id,
            "status": status,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "details": details,
        }
        if self.mode == "local":
            self.logger.info("=" * 70)
            self.logger.info("PIPELINE NOTIFICATION")
            self.logger.info(json.dumps(msg, indent=2))
            self.logger.info("=" * 70)
        elif self.mode == "sns":
            self._notify_sns(msg)

    def _notify_sns(self, msg: Dict[str, Any]) -> None:
        try:
            import boto3
            status = msg["status"]
            response = boto3.client("sns").publish(
                TopicArn=self.sns_topic_arn,
                Subject=f"[PECOS Pipeline] {status} — {msg['execution_id']}",
                Message=json.dumps(msg, indent=2),
                MessageAttributes={
                    "status": {"DataType": "String", "StringValue": status},
                    "execution_id": {"DataType": "String", "StringValue": msg["execution_id"]},
                },
            )
            self.logger.info("SNS notification sent | MessageId=%s", response["MessageId"])
        except ImportError:
            self.logger.warning("boto3 not available — falling back to local notification")
            self.logger.info(json.dumps(msg, indent=2))
        except Exception as e:
            self.logger.error("SNS notification failed: %s", str(e))


# ─────────────────────────────────────────────────────────────
# DATA QUALITY HELPERS
# ─────────────────────────────────────────────────────────────

def validate_required_columns(df, required_columns: list, logger: logging.Logger) -> bool:
    actual = set(df.columns)
    missing = [c for c in required_columns if c not in actual]
    if missing:
        logger.error("Missing required columns: %s", missing)
        return False
    logger.info("Column validation passed. Required columns present: %s", required_columns)
    return True


def log_record_counts(df, stage: str, logger: logging.Logger) -> int:
    count = df.count()
    logger.info("Record count [%s]: %d rows", stage, count)
    return count


def log_schema(df, logger: logging.Logger) -> None:
    """
    FIX (Bug #7): Use public PySpark API instead of private _jdf JVM bridge.
    df._jdf.schema().treeString() breaks on some EMR/PySpark versions.
    df.schema.simpleString() is stable across all versions.
    """
    try:
        logger.info("Schema: %s", df.schema.simpleString())
    except Exception as e:
        logger.warning("Could not log schema: %s", e)
