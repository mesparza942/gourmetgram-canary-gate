"""Record a paired gate evaluation and its evidence in the existing MLflow server."""

import argparse
import json
import time
from pathlib import Path

from mlflow.entities import Metric, Param, RunTag
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient


EVIDENCE_FILES = (
    "trial.json", "requests.csv", "kubernetes_targets.json", "workload_manifest.json",
    "locust_stats.csv", "locust_failures.csv", "locust_history.json",
)
METRIC_NAMES = ("p95_latency_ms", "failure_rate", "successful_rps", "offered", "successes", "http_responses")


def experiment_id(client, name):
    experiment = client.get_experiment_by_name(name)
    if experiment:
        return experiment.experiment_id
    try:
        return client.create_experiment(name)
    except MlflowException as exc:
        if exc.error_code != "RESOURCE_ALREADY_EXISTS":
            raise
        return client.get_experiment_by_name(name).experiment_id


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--decision", type=Path, required=True)
    parser.add_argument("--experiment", required=True)
    parser.add_argument("--workflow", required=True)
    parser.add_argument("--code-version", required=True)
    parser.add_argument("--run-id-file", type=Path, required=True)
    parser.add_argument("--study-assignment", default="{}")
    args = parser.parse_args()
    trial = json.loads((args.evidence / "trial.json").read_text(encoding="utf-8"))
    decision = json.loads(args.decision.read_text(encoding="utf-8"))
    study = json.loads(args.study_assignment)
    artifacts = [args.evidence / name for name in EVIDENCE_FILES] + [args.decision]
    study_tags = {}
    if study:
        required = {"study_id", "trial_number", "block", "position", "scenario", "seed"}
        if set(study) != required or study["seed"] != trial["workload_seed"]:
            raise ValueError("The study assignment does not match the workload run")
        if study["scenario"] not in {"healthy", "delay", "http503"} or trial["phase"] != "final":
            raise ValueError("Use a valid condition and the final dataset for a study run")
        assignment_file = args.evidence / "study_assignment.json"
        assignment_file.write_text(json.dumps(study, indent=2) + "\n", encoding="utf-8")
        artifacts.extend((assignment_file, args.evidence / "collector_cost.json"))
        study_tags = {f"study.{key}": str(value) for key, value in study.items()}
    if trial["trial_id"] != args.workflow or decision["trial_id"] != args.workflow:
        raise ValueError("The workflow, trial and decision IDs must match")
    if not all(file.is_file() for file in artifacts):
        raise ValueError("The run is missing required evidence")

    client = MlflowClient()
    experiment = experiment_id(client, args.experiment)
    decision_name = decision["decision"]
    run = client.create_run(
        experiment, run_name=args.workflow,
        tags={
            "trial_id": args.workflow, "argo_workflow": f"argo/{args.workflow}",
            "gate.decision": decision_name,
            "gate.reason": "; ".join(decision["reasons"]),
            "gate.mode": "evaluation-only",
            "baseline.kind": "isolated-production-replica",
            **study_tags,
        },
    )
    run_id = run.info.run_id
    settings = {
        "source": trial["source"], "phase": trial["phase"], "collector": trial["collector"]["transport"],
        "policy": decision["policy"]["version"], "workload_sha256": trial["workload_sha256"],
        "target_rps_per_service": trial["target_rps"], "warmup_s": trial["warmup_s"],
        "measurement_s": trial["measurement_s"], "seed": trial["workload_seed"],
        "code_version": args.code_version,
    }
    settings.update({
        f"{environment}.{key}": identity[key]
        for environment, identity in trial["deployments"].items()
        for key in ("model_version", "image_id")
    })
    stamp = int(time.time() * 1000)
    metrics = [
        Metric(f"{environment}.{key}", float(values[key]), stamp, 0)
        for environment, values in decision["metrics"].items()
        for key in METRIC_NAMES if values[key] is not None
    ]
    try:
        client.log_batch(run_id, metrics=metrics, params=[Param(key, str(value)) for key, value in settings.items()])
        for artifact in artifacts:
            client.log_artifact(run_id, str(artifact))
        if {item.path for item in client.list_artifacts(run_id)} != {artifact.name for artifact in artifacts}:
            raise ValueError("MLflow did not list the complete evidence set")
        client.log_batch(run_id, tags=[RunTag("evidence.complete", "true")])
    except Exception:
        client.set_terminated(run_id, "FAILED")
        raise
    client.set_terminated(run_id, "FINISHED")
    args.run_id_file.write_text(run_id, encoding="utf-8")
    print(f"{args.workflow}: {decision_name} recorded in MLflow run {run_id}", flush=True)


if __name__ == "__main__":
    main()
