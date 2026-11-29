"""Capture release identities and restore the isolated Canary after a rejected trial."""

import argparse
import json
import os
import re
import time
from pathlib import Path
from urllib.parse import urlsplit

from argocd_api import APPLICATION, APPLICATION_PATH, PROJECT, request
from collect import check_version
from collect_pair import NAMESPACE, kubernetes_object, verify_target


PRODUCTION_NAMESPACE = "gourmetgram-production"
DEPLOYMENT_PATH = f"/apis/apps/v1/namespaces/{NAMESPACE}/deployments/canary"
REPO = "https://github.com/mesparza942/gourmetgram-canary-gate.git"
CHART = "deploy/charts/gourmetgram-gate-serving"
ARGOCD_AUTH = Path("/var/run/gourmetgram/argocd")
EXPERIMENT = "GourmetGram Canary Gate"
REJECTIONS = {"FAIL", "HOLD"}


def release(service, namespace, port, version, digest):
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
        raise ValueError(f"{service} needs a pinned SHA-256 digest")
    endpoint = urlsplit(f"http://{service}.{namespace}.svc.cluster.local:{port}")
    identity = verify_target(service, digest, namespace)
    check_version(endpoint, version, 5)
    return {**identity, "model_version": version, "digest": digest}


def production(version, digest):
    return release("gourmetgram-app", PRODUCTION_NAMESPACE, 8080, version, digest)


def deployment():
    return kubernetes_object(DEPLOYMENT_PATH)


def canary(version, digest):
    identity = release("canary", NAMESPACE, 8000, version, digest)
    obj = deployment()
    settings = next(c for c in obj["spec"]["template"]["spec"]["containers"] if c["name"] == "gourmetgram-app")
    if not settings["image"].endswith("@" + digest):
        raise ValueError("The isolated Canary Deployment has a different desired release")
    return {
        **identity,
        "deployment_uid": obj["metadata"]["uid"], "generation": obj["metadata"]["generation"],
        "startup_override": bool(settings.get("command") or settings.get("args")),
    }


def write_record(path, data):
    Path(path).write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def capture():
    stable = production(os.environ["BASELINE_VERSION"], os.environ["BASELINE_DIGEST"])
    candidate = canary(os.environ["CANARY_VERSION"], os.environ["CANARY_DIGEST"])
    revision = os.environ["ROLLBACK_REVISION"]
    if not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError("The stable Argo CD revision must be pinned to a full Git commit")
    write_record("/tmp/releases.json", {"production": stable, "candidate": candidate, "revision": revision})
    print(f"Captured Production {stable['model_version']} and isolated Canary {candidate['model_version']}", flush=True)


def release_matches(identity, expected):
    return all(identity[key] == expected[key] for key in ("image_id", "model_version"))


def argocd(path, body=None):
    return request(path, (ARGOCD_AUTH / "ca.crt").read_text(),
                   token=(ARGOCD_AUTH / "token").read_text().strip(), body=body)


def app():
    return argocd(f"{APPLICATION_PATH}?project={PROJECT}")


def operation_for(application, workflow):
    operation = application.get("status", {}).get("operationState", {})
    if any(x.get("name") == "gate-workflow" and x.get("value") == workflow
           for x in operation.get("operation", {}).get("info", [])):
        return operation
    return {}


def restore_release(snapshot, workflow, record):
    stable, candidate = snapshot["production"], snapshot["candidate"]
    record["production_at_action"] = production(stable["model_version"], stable["digest"])
    if not release_matches(record["production_at_action"], stable):
        raise ValueError("The current Production release differs from the captured rollback target")

    application = app()
    spec = application["spec"]
    source = spec["source"]
    image = next((p["value"] for p in source["helm"]["parameters"] if p["name"] == "image"), None)
    if (spec["project"] != PROJECT or spec["destination"]["namespace"] != NAMESPACE
            or spec["destination"]["server"] != "https://kubernetes.default.svc"
            or source["repoURL"] != REPO or source["path"] != CHART
            or image != stable["image_id"].split("://", 1)[-1]
            or application["status"]["sync"]["revision"] != snapshot["revision"]):
        raise ValueError("The pinned Argo CD application does not match the captured Production release")

    operation = operation_for(application, workflow)
    pending = application.get("operation")
    if not operation and pending and not any(
        x.get("name") == "gate-workflow" and x.get("value") == workflow
        for x in pending.get("info", [])
    ):
        raise ValueError("Argo CD already has an unrelated operation in progress")
    if not operation and not pending:
        if canary(candidate["model_version"], candidate["digest"]) != candidate:
            raise ValueError("The active isolated Canary changed after the release snapshot")
        argocd(APPLICATION_PATH + "/sync", {
            "name": APPLICATION, "project": PROJECT, "revision": snapshot["revision"], "prune": False,
            "resources": [{"group": "apps", "kind": "Deployment", "namespace": NAMESPACE, "name": "canary"}],
            "infos": [{"name": "gate-workflow", "value": workflow}, {"name": "gate-decision", "value": record["decision"]}],
        })
        print(f"Requested Argo CD sync of isolated Canary to {snapshot['revision'][:7]}", flush=True)

    deadline = time.monotonic() + 125
    while time.monotonic() < deadline:
        application = app()
        operation = operation_for(application, workflow)
        phase = operation.get("phase")
        if phase in {"Failed", "Error"}:
            raise RuntimeError(operation.get("message", f"Argo CD sync {phase}"))
        if phase == "Succeeded":
            result = operation["syncResult"]
            if result["revision"] != snapshot["revision"]:
                raise ValueError("Argo CD applied a different revision")
            if not any(item.get("kind") == "Deployment" and item.get("name") == "canary"
                       and item.get("namespace") == NAMESPACE and item.get("status") == "Synced"
                       for item in result["resources"]):
                raise ValueError("Argo CD did not report a synced isolated Canary Deployment")
            try:
                current = canary(stable["model_version"], stable["digest"])
            except (ValueError, OSError, KeyError):
                time.sleep(2)
                continue
            if (release_matches(current, stable) and not current["startup_override"]
                    and application["status"]["sync"]["status"] == "Synced"
                    and application["status"]["health"]["status"] == "Healthy"):
                record["canary_after"] = current
                record["production_after"] = production(stable["model_version"], stable["digest"])
                if not release_matches(record["production_after"], stable):
                    raise ValueError("Production changed while the isolated Canary was being restored")
                record["argocd"] = {
                    "application": APPLICATION, "phase": phase, "revision": result["revision"],
                    "started_at": operation["startedAt"], "finished_at": operation["finishedAt"],
                    "sync": "Synced", "health": "Healthy",
                }
                return
        time.sleep(2)
    raise TimeoutError("Argo CD did not verify the restored Canary within 125 seconds")


def tracking_run(client, workflow, run_id, decision, evaluation_status):
    if run_id:
        run = client.get_run(run_id)
        tags = run.data.tags
        if (run.info.run_name != workflow or run.info.status != "FINISHED"
                or tags.get("gate.decision") != decision or tags.get("evidence.complete") != "true"):
            raise ValueError("The stored MLflow evaluation does not match this rejection")
        return run
    if decision != "HOLD" or evaluation_status not in {"Failed", "Error"}:
        raise ValueError("A missing evaluation is only eligible for the HOLD path")

    from log_mlflow import experiment_id
    experiment = experiment_id(client, EXPERIMENT)
    runs = client.search_runs([experiment], f"tags.trial_id = '{workflow}'", max_results=2)
    if len(runs) > 1:
        raise ValueError("More than one MLflow record exists for this trial")
    run = runs[0] if runs else client.create_run(experiment, run_name=workflow, tags={
        "trial_id": workflow, "argo_workflow": f"argo/{workflow}", "gate.decision": "HOLD",
        "evidence.complete": "false",
    })
    path = Path("/tmp/admission_hold.json")
    write_record(path, {
        "trial_id": workflow, "decision": "HOLD",
        "reason": "The evaluator did not finish with verifiable evidence.",
        "evaluation_status": evaluation_status,
    })
    client.log_artifact(run.info.run_id, str(path))
    return run


def restore():
    from mlflow.tracking import MlflowClient
    decision, workflow = os.environ["GATE_DECISION"].strip(), os.environ["GATE_WORKFLOW"]
    run_id = os.environ["MLFLOW_RUN_ID"].strip()
    if decision not in REJECTIONS or not re.fullmatch(r"[a-z0-9.-]+", workflow):
        raise ValueError("Only FAIL or HOLD may restore the isolated Canary")
    snapshot = json.loads(os.environ["RELEASE_SNAPSHOT"])
    client = MlflowClient()
    run = tracking_run(client, workflow, run_id, decision, os.environ["EVALUATION_STATUS"])
    run_id = run.info.run_id
    record = {"trial_id": workflow, "decision": decision, "rollback_status": "unverified",
              "target_release": snapshot["production"], "canary_before": snapshot["candidate"],
              "promotion": "blocked", "namespace": NAMESPACE}
    path = Path("/tmp/rollback.json")
    try:
        if os.environ["MLFLOW_RUN_ID"].strip():
            artifact = client.download_artifacts(run_id, "kubernetes_targets.json")
            measured = json.loads(Path(artifact).read_text())["before"]["canary"]
            if any(measured[k] != snapshot["candidate"][k] for k in ("pod_uid", "image_id", "restart_count")):
                raise ValueError("The gate evaluated a different Canary than the release snapshot")
        restore_release(snapshot, workflow, record)
        record["rollback_status"] = "verified"
    except Exception as exc:
        record["error"] = str(exc)
        raise
    finally:
        write_record(path, record)
        client.log_artifact(run_id, str(path))
        client.set_tag(run_id, "gate.admission_decision", decision)
        client.set_tag(run_id, "canary.rollback_status", record["rollback_status"])
        if not os.environ["MLFLOW_RUN_ID"].strip():
            client.set_terminated(run_id, "FINISHED" if record["rollback_status"] == "verified" else "FAILED")
    Path("/tmp/rollback-run-id").write_text(run_id, encoding="utf-8")
    print(f"{decision}: verified isolated Canary restored to Production {record['canary_after']['model_version']}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("capture", "restore"))
    args = parser.parse_args()
    (capture if args.action == "capture" else restore)()
