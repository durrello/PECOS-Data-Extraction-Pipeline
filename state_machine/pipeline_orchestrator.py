"""
pecos_pipeline/state_machine/pipeline_orchestrator.py
───────────────────────────────────────────────────────
Local simulation of the AWS Step Functions state machine.

State machine flow (mirrors the ASL definition exactly):
  [ValidateInput]
       │
  [ExtractParallel] ──┬── CliniciansTask
       │              ├── PracticesTask
       │              ├── CanonicalProvidersTask
       │              └── DetailTablesTask
       │
  [AllSucceeded?] ──── (Choice)
       │ YES                │ NO
  [NotifySuccess]    [NotifyFailure]
       │
  [PipelineSucceed]  [PipelineFail]

Runs all four Spark ETL jobs in parallel using ThreadPoolExecutor,
matching the semantics of Step Functions Parallel state.
"""

import os
import sys
import json
import time
import uuid
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from spark_jobs.utils import get_logger, load_config, Notifier
from spark_jobs.etl_clinicians import CliniciansETL
from spark_jobs.etl_practices import PracticesETL
from spark_jobs.etl_canonical_providers import CanonicalProvidersETL
from spark_jobs.etl_detail_tables import DetailTablesETL


# ─────────────────────────────────────────────────────────────
# State definitions (mirrors Step Functions state types)
# ─────────────────────────────────────────────────────────────

class StateType:
    PASS = "Pass"
    TASK = "Task"
    PARALLEL = "Parallel"
    CHOICE = "Choice"
    SUCCEED = "Succeed"
    FAIL = "Fail"
    WAIT = "Wait"


class StateMachineExecution:
    """
    Manages the execution lifecycle of the PECOS pipeline state machine.
    Tracks state transitions, timing, and final status.
    """

    def __init__(self, execution_id: str, config: Dict[str, Any]):
        self.execution_id = execution_id
        self.config = config
        self.logger = get_logger(
            "pecos.statemachine",
            log_file=os.path.join(
                config["paths"]["log_dir"],
                f"{execution_id}_state_machine.log",
            ),
        )
        self.notifier = Notifier(config)
        self.state_history: List[Dict[str, Any]] = []
        self.parallel_results: Dict[str, Dict[str, Any]] = {}

    def _enter_state(self, state_name: str, state_type: str, input_data: Any = None) -> None:
        record = {
            "state": state_name,
            "type": state_type,
            "entered_at": datetime.now(timezone.utc).isoformat(),
            "input": input_data,
        }
        self.state_history.append(record)
        self.logger.info(
            "STATE_ENTER | state=%-30s | type=%-10s | execution_id=%s",
            state_name, state_type, self.execution_id,
        )

    def _exit_state(
        self,
        state_name: str,
        status: str,
        output: Any = None,
        error: Optional[str] = None,
    ) -> None:
        for record in reversed(self.state_history):
            if record["state"] == state_name and "exited_at" not in record:
                record["exited_at"] = datetime.now(timezone.utc).isoformat()
                record["status"] = status
                record["output"] = output
                record["error"] = error
                break
        self.logger.info(
            "STATE_EXIT  | state=%-30s | status=%-10s | execution_id=%s",
            state_name, status, self.execution_id,
        )

    # ── States ─────────────────────────────────────────────────

    def state_validate_input(self, input_event: Dict[str, Any]) -> Dict[str, Any]:
        """Pass state: validates and enriches the input event."""
        self._enter_state("ValidateInput", StateType.PASS, input_event)

        output = {
            **input_event,
            "execution_id": self.execution_id,
            "pipeline_version": self.config["pipeline"]["version"],
            "environment": self.config["pipeline"]["environment"],
            "validated_at": datetime.now(timezone.utc).isoformat(),
            "datasets": ["clinicians", "practices", "canonical_providers", "detail_tables"],
        }

        self.logger.info(
            "ValidateInput | Execution validated | datasets=%s",
            output["datasets"],
        )
        self._exit_state("ValidateInput", "SUCCESS", output)
        return output

    def _run_etl_task(
        self,
        dataset_name: str,
        etl_class,
        config_path: str,
        retries: int,
        backoff: float,
    ) -> Dict[str, Any]:
        """
        Task state: runs one ETL job with retry logic.
        Mirrors a Step Functions Task state with Retry configuration.
        """
        state_name = f"Extract{dataset_name.title().replace('_', '')}Task"
        self._enter_state(state_name, StateType.TASK)

        attempt = 0
        last_error = None

        while attempt <= retries:
            try:
                if attempt > 0:
                    wait_time = backoff * (2 ** (attempt - 1))
                    self.logger.warning(
                        "RETRY | state=%s | attempt=%d/%d | waiting=%.1fs",
                        state_name, attempt, retries, wait_time,
                    )
                    time.sleep(wait_time)

                job = etl_class(config_path=config_path)
                result = job.run(execution_id=self.execution_id)
                self._exit_state(state_name, "SUCCESS", result)
                return {"dataset": dataset_name, "status": "SUCCESS", "result": result}

            except Exception as exc:
                last_error = str(exc)
                self.logger.error(
                    "TASK_FAILURE | state=%s | attempt=%d | error=%s",
                    state_name, attempt + 1, last_error,
                )
                attempt += 1

        # All retries exhausted
        error_detail = {
            "dataset": dataset_name,
            "status": "FAILED",
            "error": last_error,
            "attempts": attempt,
        }
        self._exit_state(state_name, "FAILED", error=last_error)
        return error_detail

    def state_extract_parallel(
        self,
        validated_input: Dict[str, Any],
        config_path: str,
    ) -> Dict[str, Any]:
        """
        Parallel state: runs all four ETL jobs concurrently.
        Mirrors Step Functions Parallel state semantics.
        """
        self._enter_state("ExtractParallel", StateType.PARALLEL)

        retry_cfg = self.config.get("retries", {})
        max_attempts = retry_cfg.get("max_attempts", 3) - 1  # Step Functions = total attempts
        backoff = retry_cfg.get("backoff_rate", 2)

        tasks = [
            ("clinicians", CliniciansETL),
            ("practices", PracticesETL),
            ("canonical_providers", CanonicalProvidersETL),
            ("detail_tables", DetailTablesETL),
        ]

        self.logger.info(
            "ExtractParallel | Launching %d parallel ETL tasks | execution_id=%s",
            len(tasks), self.execution_id,
        )

        parallel_output = {}
        failed_datasets = []

        with ThreadPoolExecutor(max_workers=4, thread_name_prefix="pecos-etl") as executor:
            futures = {
                executor.submit(
                    self._run_etl_task,
                    name, cls, config_path, max_attempts, backoff,
                ): name
                for name, cls in tasks
            }

            for future in as_completed(futures):
                dataset = futures[future]
                try:
                    result = future.result()
                    parallel_output[dataset] = result
                    status_icon = "✅" if result["status"] == "SUCCESS" else "❌"
                    self.logger.info(
                        "PARALLEL_RESULT | %s %s = %s",
                        status_icon, dataset, result["status"],
                    )
                    if result["status"] == "FAILED":
                        failed_datasets.append(dataset)
                except Exception as exc:
                    parallel_output[dataset] = {
                        "dataset": dataset,
                        "status": "FAILED",
                        "error": str(exc),
                    }
                    failed_datasets.append(dataset)

        self.parallel_results = parallel_output

        all_succeeded = len(failed_datasets) == 0
        status = "SUCCESS" if all_succeeded else "PARTIAL_FAILURE"

        output = {
            "parallel_results": parallel_output,
            "all_succeeded": all_succeeded,
            "failed_datasets": failed_datasets,
            "succeeded_datasets": [d for d in parallel_output if d not in failed_datasets],
        }

        self._exit_state("ExtractParallel", status, output)
        return output

    def state_choice_all_succeeded(
        self,
        parallel_output: Dict[str, Any],
    ) -> Tuple[str, Dict[str, Any]]:
        """
        Choice state: routes to Succeed or Fail based on parallel results.
        Returns (next_state, payload).
        """
        self._enter_state("AllSucceeded", StateType.CHOICE, parallel_output)

        if parallel_output["all_succeeded"]:
            self.logger.info("CHOICE | AllSucceeded=True → NotifySuccess")
            self._exit_state("AllSucceeded", "MATCHED", "NotifySuccess")
            return "NotifySuccess", parallel_output
        else:
            failed = parallel_output["failed_datasets"]
            self.logger.warning(
                "CHOICE | AllSucceeded=False → NotifyFailure | failed=%s", failed
            )
            self._exit_state("AllSucceeded", "MATCHED", "NotifyFailure")
            return "NotifyFailure", parallel_output

    def state_notify_success(self, parallel_output: Dict[str, Any]) -> Dict[str, Any]:
        """Task state: sends success notification via SNS/local."""
        self._enter_state("NotifySuccess", StateType.TASK)

        succeeded = parallel_output.get("succeeded_datasets", [])
        total_records = sum(
            parallel_output["parallel_results"].get(d, {})
            .get("result", {})
            .get("records_written", 0)
            for d in succeeded
        )

        details = {
            "succeeded_datasets": succeeded,
            "total_records_written": total_records,
            "parallel_results": {
                k: {"status": v["status"], "records_written": v.get("result", {}).get("records_written", 0)}
                for k, v in parallel_output["parallel_results"].items()
            },
        }

        self.notifier.notify(
            execution_id=self.execution_id,
            status="SUCCESS",
            details=details,
        )
        self._exit_state("NotifySuccess", "SUCCESS")
        return details

    def state_notify_failure(self, parallel_output: Dict[str, Any]) -> Dict[str, Any]:
        """Task state: sends failure notification via SNS/local."""
        self._enter_state("NotifyFailure", StateType.TASK)

        failed = parallel_output.get("failed_datasets", [])
        details = {
            "failed_datasets": failed,
            "succeeded_datasets": parallel_output.get("succeeded_datasets", []),
            "errors": {
                d: parallel_output["parallel_results"].get(d, {}).get("error")
                for d in failed
            },
        }

        self.notifier.notify(
            execution_id=self.execution_id,
            status="FAILED",
            details=details,
        )
        self._exit_state("NotifyFailure", "FAILED")
        return details

    def state_pipeline_succeed(self, details: Dict[str, Any]) -> Dict[str, Any]:
        """Succeed state: terminal success."""
        self._enter_state("PipelineSucceed", StateType.SUCCEED)
        self.logger.info("🎉 PIPELINE SUCCEEDED | execution_id=%s", self.execution_id)
        self._exit_state("PipelineSucceed", "SUCCESS")
        return {"final_status": "SUCCEEDED", "details": details}

    def state_pipeline_fail(self, details: Dict[str, Any]) -> Dict[str, Any]:
        """Fail state: terminal failure."""
        self._enter_state("PipelineFail", StateType.FAIL)
        self.logger.error("💥 PIPELINE FAILED | execution_id=%s", self.execution_id)
        self._exit_state("PipelineFail", "FAILED")
        return {"final_status": "FAILED", "details": details}

    def get_execution_summary(self) -> Dict[str, Any]:
        """Return a structured execution summary for logging/reporting."""
        return {
            "execution_id": self.execution_id,
            "state_history": self.state_history,
            "parallel_results": self.parallel_results,
        }


# ─────────────────────────────────────────────────────────────
# Main runner
# ─────────────────────────────────────────────────────────────

def run_pipeline(
    input_event: Dict[str, Any],
    config_path: str = "config/pipeline_config.yaml",
    execution_id: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Execute the full PECOS pipeline state machine.

    Args:
        input_event: JSON input (mirrors Step Functions execution input)
        config_path: path to pipeline_config.yaml
        execution_id: optional override; auto-generated if None

    Returns:
        Final execution result dict
    """
    config = load_config(config_path)
    os.makedirs(config["paths"]["log_dir"], exist_ok=True)

    if execution_id is None:
        prefix = config["pipeline"]["execution_id_prefix"]
        execution_id = f"{prefix}-{datetime.now().strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6].upper()}"

    execution = StateMachineExecution(execution_id=execution_id, config=config)
    logger = execution.logger

    logger.info("=" * 70)
    logger.info("PIPELINE_START | execution_id=%s", execution_id)
    logger.info("INPUT: %s", json.dumps(input_event, indent=2))
    logger.info("=" * 70)

    pipeline_start = time.perf_counter()

    # ── State: ValidateInput ───────────────────────────────────
    validated = execution.state_validate_input(input_event)

    # ── State: ExtractParallel ─────────────────────────────────
    parallel_output = execution.state_extract_parallel(validated, config_path)

    # ── State: AllSucceeded? (Choice) ──────────────────────────
    next_state, payload = execution.state_choice_all_succeeded(parallel_output)

    # ── States: Notify + Terminal ──────────────────────────────
    if next_state == "NotifySuccess":
        details = execution.state_notify_success(payload)
        final = execution.state_pipeline_succeed(details)
    else:
        details = execution.state_notify_failure(payload)
        final = execution.state_pipeline_fail(details)

    # ── Execution summary ──────────────────────────────────────
    elapsed = time.perf_counter() - pipeline_start
    summary = execution.get_execution_summary()
    summary["final_status"] = final["final_status"]
    summary["total_elapsed_seconds"] = round(elapsed, 2)

    # Write execution summary to logs
    summary_path = os.path.join(
        config["paths"]["log_dir"],
        f"{execution_id}_summary.json",
    )
    with open(summary_path, "w") as f:
        json.dump(summary, f, indent=2, default=str)

    logger.info("=" * 70)
    logger.info(
        "PIPELINE_END | status=%s | elapsed=%.2fs | summary=%s",
        final["final_status"], elapsed, summary_path,
    )
    logger.info("=" * 70)

    return summary


# ─────────────────────────────────────────────────────────────
# CLI entrypoint
# ─────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="PECOS Pipeline Orchestrator")
    parser.add_argument(
        "--input",
        default="state_machine/sample_input.json",
        help="Path to the execution input JSON file",
    )
    parser.add_argument(
        "--config",
        default="config/pipeline_config.yaml",
    )
    parser.add_argument("--execution-id", default=None)
    args = parser.parse_args()

    with open(args.input) as f:
        event = json.load(f)

    result = run_pipeline(
        input_event=event,
        config_path=args.config,
        execution_id=args.execution_id,
    )

    print("\n" + json.dumps(result, indent=2, default=str))
    sys.exit(0 if result["final_status"] == "SUCCEEDED" else 1)
