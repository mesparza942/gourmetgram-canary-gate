"""Run the preassigned, evaluation-only Food-11 study from Chameleon Node1."""

import argparse
import copy
import csv
import fcntl
import hashlib
import json
import re
import socket
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode, urlsplit
from urllib.request import urlopen

from collect import load_workload


PILOT = "gourmetgram-gate-pilot"
ARGO = "argo"
ASSIGNMENTS = (
    ("healthy", "delay", "http503"),
    ("delay", "http503", "healthy"),
    ("http503", "healthy", "delay"),
    ("healthy", "http503", "delay"),
    ("http503", "delay", "healthy"),
)
EXPECTED_MANIFEST = "a0a7c5192153ab83f7d0aa659406edd61ffb0ca75285d4c3b6d71f3c9279e141"
ANNOTATION = "kubectl.kubernetes.io/last-applied-configuration"
CANARY_WRAPPER = """
import sys
from itertools import count
from time import sleep
from flask import Response, request
from app import app

scenario = sys.argv[1]
predictions = count(1)

@app.after_request
def study_response(response):
    if request.method != "POST" or request.path != "/predict":
        return response
    if scenario == "delay":
        sleep(0.250)
    if scenario == "http503" and next(predictions) % 20 == 0:
        return Response("Injected study error", status=503, mimetype="text/plain")
    return response

print(f"Study Canary scenario: {scenario}", flush=True)
app.run(host="0.0.0.0", port=8000, debug=False)
"""


def kube(namespace, *args, document=None, timeout=30):
    return subprocess.check_output(
        ["kubectl", "-n", namespace, *args], text=True, timeout=timeout,
        input=json.dumps(document) if document is not None else None,
    ).strip()


def get(namespace, kind, name):
    return json.loads(kube(namespace, "get", kind, name, "-o", "json"))


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def write_json(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


def capture(service):
    endpoints = get(PILOT, "endpoints", service)
    addresses = [address for subset in endpoints.get("subsets", []) for address in subset.get("addresses", [])]
    if len(addresses) != 1:
        raise ValueError(f"{service}: expected one ready isolated endpoint")
    ref = addresses[0]["targetRef"]
    pod = get(PILOT, "pod", ref["name"])
    c = next(c for c in pod["status"]["containerStatuses"] if c["name"] == "gourmetgram-app")
    spec = next(c for c in pod["spec"]["containers"] if c["name"] == "gourmetgram-app")
    svc = get(PILOT, "service", service)
    with urlopen(f"http://{svc['spec']['clusterIP']}:{svc['spec']['ports'][0]['port']}/version", timeout=5) as response:
        model = json.load(response)["model_version"]
    if not c["ready"] or ref["uid"] != pod["metadata"]["uid"]:
        raise ValueError(f"{service}: ready endpoint identity changed")
    return {"pod": ref["name"], "pod_uid": ref["uid"], "node": pod["spec"]["nodeName"],
            "image_id": c["imageID"], "model_version": model, "restart_count": c["restartCount"],
            "resources": spec.get("resources", {})}


def deploy_canary(desired):
    print(kube(PILOT, "apply", "-f", "-", document=desired), flush=True)
    kube(PILOT, "rollout", "status", "deployment/canary", "--timeout=90s", timeout=100)
    for _ in range(10):
        try:
            return capture("canary")
        except (ValueError, KeyError, OSError, subprocess.CalledProcessError):
            time.sleep(2)
    return capture("canary")


def code_configmap(repo):
    paths = [repo / name for name in ("collect.py", "collect_locust.py", "gate.py", "requirements-locust.txt")]
    paths.extend(repo / "deploy/argo" / name for name in ("collect_pair.py", "log_mlflow.py"))
    files = {path.name: path.read_text() for path in paths}
    fingerprint = hashlib.sha256(b"".join(path.read_bytes() for path in paths)).hexdigest()[:16]
    config = f"gourmetgram-gate-study-code-{fingerprint}"
    kube(ARGO, "apply", "-f", str(repo / "deploy/argo/evaluate-pair.yaml"))
    kube(ARGO, "apply", "--server-side", "-f", "-", document={
        "apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": config, "namespace": ARGO},
        "immutable": True, "data": files,
    })
    return config


def submit_pair(config, workload_key, stable, assignment):
    digest = stable["image_id"].rsplit("@", 1)[1]
    parameters = {
        "code-configmap": config, "workload-key": workload_key, "phase": "final",
        "baseline-digest": digest, "canary-digest": digest,
        "baseline-version": stable["model_version"], "canary-version": stable["model_version"],
        "workload-seed": str(assignment["seed"]), "study-assignment": json.dumps(assignment, separators=(",", ":")),
    }
    namespace = ARGO
    name = f"gourmetgram-gate-study-{assignment['trial_number']:02d}-{assignment['scenario']}-"
    return kube(ARGO, "create", "-f", "-", "-o", "jsonpath={.metadata.name}", document={
        "apiVersion": "argoproj.io/v1alpha1", "kind": "Workflow",
        "metadata": {"namespace": namespace, "generateName": name, "labels": {
            "gourmetgram-gate-study": assignment["study_id"], "gourmetgram-gate-scenario": assignment["scenario"],
        }},
        "spec": {"workflowTemplateRef": {"name": "gourmetgram-gate-evaluate"},
                 "arguments": {"parameters": [{"name": k, "value": v} for k, v in parameters.items()]}},
    })


def wait_workflow(name):
    deadline = time.monotonic() + 625
    old_phase = None
    while time.monotonic() < deadline:
        workflow = get(ARGO, "workflow", name)
        status = workflow.get("status", {})
        phase = status.get("phase")
        stages = tuple(sorted((n["displayName"], n["phase"]) for n in status.get("nodes", {}).values()
                              if n.get("type") == "Pod"))
        if (phase, stages) != old_phase:
            print(f"STATUS {name} {phase} {stages}", flush=True)
            old_phase = (phase, stages)
        if phase in {"Succeeded", "Failed", "Error"}:
            return workflow
        time.sleep(6)
    raise TimeoutError(f"Workflow {name} was still active after its deadline")


def resolve_mlflow():
    svc = get("gourmetgram-platform", "service", "mlflow")
    return f"http://{svc['spec']['clusterIP']}:{svc['spec']['ports'][0]['port']}/api/2.0/"


def fetch(mlflow, path):
    for attempt in range(3):
        try:
            with urlopen(mlflow + path, timeout=12) as response:
                return response.read()
        except OSError:
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)


def verify_pair(workflow, target, assignment, mlflow, repo):
    name = workflow["metadata"]["name"]
    status = workflow["status"]
    root = next(n for n in status["nodes"].values() if n["name"] == name)
    outputs = {p["name"]: p["value"].strip() for p in root["outputs"]["parameters"]}
    run_id = outputs["mlflow-run-id"]
    query = urlencode({"run_id": run_id})
    run = json.loads(fetch(mlflow, "mlflow/runs/get?" + query))["run"]
    tags = {item["key"]: item["value"] for item in run["data"]["tags"]}
    if (run["info"]["run_name"] != name or run["info"]["status"] != "FINISHED"
            or tags.get("gate.decision") != outputs["decision"] or tags.get("evidence.complete") != "true"
            or any(tags.get(f"study.{key}") != str(value) for key, value in assignment.items())):
        raise ValueError(f"MLflow run {run_id} does not match its workflow and preassigned condition")

    uri = urlsplit(run["info"]["artifact_uri"])
    if uri.scheme != "mlflow-artifacts":
        raise ValueError("Expected the existing MLflow artifact proxy")
    artifacts = json.loads(fetch(mlflow, "mlflow/artifacts/list?" + query))["files"]
    filenames = {"trial.json", "requests.csv", "decision.json", "workload_manifest.json", "kubernetes_targets.json",
                 "locust_stats.csv", "locust_failures.csv", "locust_history.json", "study_assignment.json",
                 "collector_cost.json"}
    if {item["path"] for item in artifacts if not item["is_dir"]} != filenames:
        raise ValueError(f"MLflow run {run_id} is missing study evidence")
    for item in artifacts:
        path = item["path"]
        data = fetch(mlflow, "mlflow-artifacts/artifacts/" + uri.path.strip("/") + "/" + path)
        if len(data) != item["file_size"]:
            raise ValueError(f"MLflow returned a truncated artifact: {path}")
        (target / path).write_bytes(data)
    write_json(target / "mlflow_run.json", run)
    trial = json.loads((target / "trial.json").read_bytes())
    if (trial["workload_seed"] != assignment["seed"] or trial["phase"] != "final"
            or trial["workload_sha256"] != EXPECTED_MANIFEST or trial["collector"]["transport"] != "locust"
            or trial["measurement_s"] != 120 or trial["warmup_s"] != 30 or trial["target_rps"] != 2):
        raise ValueError(f"Run {name} used a different workload or schedule")
    if hashlib.sha256((target / "workload_manifest.json").read_bytes()).hexdigest() != EXPECTED_MANIFEST:
        raise ValueError("MLflow returned a different Food-11 manifest")
    if json.loads((target / "study_assignment.json").read_bytes()) != assignment:
        raise ValueError("The assignment artifact differs from the preassigned condition")

    replay = subprocess.run([sys.executable, str(repo / "gate.py"), str(target / "trial.json"),
                             str(target / "requests.csv")], capture_output=True, text=True, check=False)
    decision = json.loads((target / "decision.json").read_bytes())
    if json.loads(replay.stdout) != decision:
        raise ValueError(f"Replaying the evidence from {name} returned a different decision")
    with (target / "requests.csv").open(newline="") as file:
        rows = list(csv.DictReader(file))
    if Counter(row["environment"] for row in rows) != {"production": 240, "canary": 240}:
        raise ValueError(f"Run {name} did not record all 480 scheduled outcomes")
    return run_id, decision, rows


def recover_pair(args, assignment, stable, mlflow, repo):
    """Recover a saved Argo/MLflow trial whose local checkpoint was interrupted."""
    folder = args.output / f"{assignment['trial_number']:02d}-{assignment['scenario']}"
    candidates = [json.loads(path.read_bytes()) for path in folder.glob("*/argo_workflow.json")]
    finished = [workflow for workflow in candidates if workflow["status"]["phase"] == "Succeeded"]
    if not finished:
        return None
    if len(finished) != 1:
        raise ValueError("More than one completed attempt exists for the next preassigned pair")
    workflow = finished[0]
    name, condition = workflow["metadata"]["name"], assignment["scenario"]
    target = folder / name
    run_id, decision, rows = verify_pair(workflow, target, assignment, mlflow, repo)
    targets = json.loads((target / "kubernetes_targets.json").read_bytes())
    if targets["before"] != targets["after"]:
        raise ValueError("The saved Kubernetes target changed during the recovered run")
    identity = targets["before"]["canary"]
    replicaset_name = identity["pod"].rsplit("-", 1)[0]
    replicaset = get(PILOT, "replicaset", replicaset_name)
    config = replicaset["spec"]["template"]["spec"]["containers"][0]
    if (config.get("command") != ["python", "-u", "-c", CANARY_WRAPPER, condition]
            or config["image"] != stable["image_id"].split("://", 1)[-1]):
        raise ValueError("The retained ReplicaSet does not match the recorded Canary condition")
    canary = {key: identity[key] for key in ("pod", "pod_uid", "node", "image_id", "restart_count")}
    canary.update(model_version=stable["model_version"], resources=config.get("resources", {}))
    result = {
        **assignment, "workflow": name, "mlflow_run": run_id, "attempts": len(candidates),
        "decision": decision["decision"], "reasons": decision["reasons"],
        "canary_http503": sum(row["http_status"] == "503" for row in rows if row["environment"] == "canary"),
        "baseline": stable, "canary": canary, "kubernetes_node_usage_before": "Sample unavailable after runner interruption",
        "condition_banner_verified": True, "condition_evidence": f"Kubernetes ReplicaSet {replicaset_name}",
        "finished_at": workflow["status"]["finishedAt"], "evidence_folder": str(target.relative_to(args.output)),
    }
    write_json(target / "result.json", result)
    print(f"RECOVERED {assignment['trial_number']}/15 {condition}: {decision['decision']} ({run_id})", flush=True)
    return result


def run_study(args):
    if socket.gethostname().split(".", 1)[0] != "node1":
        raise ValueError("Run the study on the Chameleon Node1 host")
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{2,55}[a-z0-9]", args.study_id):
        raise ValueError("Use a Kubernetes label-safe study ID")
    repo = Path(__file__).resolve().parents[2]
    manifest = args.workload_root / "final_food11.json"
    digest, images, _ = load_workload(manifest, args.workload_root / "Food-11", "final", 5306)
    classes = Counter(img["category_id"] for img in json.loads(manifest.read_bytes())["images"])
    if digest != EXPECTED_MANIFEST or len(images) != 220 or classes != {n: 20 for n in range(11)}:
        raise ValueError("The final Food-11 workload must be 220 verified images, 20 per class")
    stable = capture("baseline")
    original = capture("canary")
    if any(stable[k] != original[k] for k in ("image_id", "model_version", "node", "resources")):
        raise ValueError("The baseline and isolated Canary must start on the same image, placement and resources")
    app = get("argocd", "application", "gourmetgram-gate-canary")
    if (app["spec"]["destination"]["namespace"] != PILOT or app["spec"].get("syncPolicy", {}).get("automated")
            or app["status"]["sync"]["status"] != "Synced"):
        raise ValueError("The isolated Canary needs a synced, manually managed Argo CD application")
    deployment = get(PILOT, "deployment", "canary")
    desired = json.loads(deployment["metadata"]["annotations"][ANNOTATION])
    container = desired["spec"]["template"]["spec"]["containers"][0]
    if (desired["metadata"]["namespace"] != PILOT or desired["metadata"]["name"] != "canary"
            or container.get("command") or container["image"] != stable["image_id"].split("://", 1)[-1]):
        raise ValueError("Unexpected starting Canary manifest")
    jobs = json.loads(kube(ARGO, "get", "workflows", "-o", "json"))["items"]
    if any(x["metadata"]["name"].startswith("gourmetgram-gate-")
           and x.get("status", {}).get("phase") not in {"Succeeded", "Failed", "Error"} for x in jobs):
        raise ValueError("An existing workflow is using the isolated study deployments")

    plan = [
        {"study_id": args.study_id, "trial_number": i * 3 + j, "block": i + 1, "position": j,
         "scenario": condition, "seed": 5306 + i}
        for i, conditions in enumerate(ASSIGNMENTS)
        for j, condition in enumerate(conditions, start=1)
    ]
    mlflow = resolve_mlflow()
    if args.resume:
        protocol = json.loads((args.output / "protocol.json").read_bytes())
        if protocol["planned_pairs"] != plan or protocol["manifest_sha256"] != digest or protocol["baseline"] != stable:
            raise ValueError("The study plan or baseline changed since the previous attempt")
        completed = json.loads((args.output / "progress.json").read_bytes())["completed"]
        if [result["trial_number"] for result in completed] != list(range(1, len(completed) + 1)):
            raise ValueError("The existing study checkpoint is out of order")
        while len(completed) < len(plan):
            recovered = recover_pair(args, plan[len(completed)], stable, mlflow, repo)
            if recovered is None:
                break
            completed.append(recovered)
            write_json(args.output / "progress.json", {"completed": completed, "planned": len(plan)})
        resume_file = args.output / "resumptions.json"
        resumptions = json.loads(resume_file.read_bytes()) if resume_file.is_file() else []
        resumptions.append({"resumed_at": utc_now(), "verified_pairs_at_resume": len(completed)})
        write_json(resume_file, resumptions)
    else:
        args.output.mkdir(parents=True, exist_ok=False)
        completed = []
        write_json(args.output / "protocol.json", {
            "started_at": utc_now(), "manifest_sha256": digest, "images": len(images), "class_counts": dict(classes),
            "rate_per_service": 2, "warmup_seconds": 30, "measurement_seconds": 120, "planned_pairs": plan,
            "baseline": stable, "phase": "final", "canary_delay_ms": 250, "canary_http_error_every": 20,
        })
        write_json(args.output / "progress.json", {"completed": completed, "planned": len(plan)})
    config = code_configmap(repo)
    try:
        for assignment in plan[len(completed):]:
            number, condition = assignment["trial_number"], assignment["scenario"]
            staged = copy.deepcopy(desired)
            staged["spec"]["template"]["spec"]["containers"][0]["command"] = [
                "python", "-u", "-c", CANARY_WRAPPER, condition,
            ]
            candidate = deploy_canary(staged)
            if (capture("baseline") != stable
                    or any(candidate[k] != stable[k] for k in ("image_id", "model_version", "node", "resources"))):
                raise ValueError(f"Trial {number} would compare different images, resources or placement")
            verified_condition = f"Study Canary scenario: {condition}" in kube(PILOT, "logs", candidate["pod"], "--tail=40")
            if not verified_condition:
                raise ValueError(f"Trial {number} did not start with the expected Canary condition")
            try:
                node_context = kube("default", "top", "nodes")
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                node_context = "Metrics Server sample unavailable"
            for attempt in (1, 2):
                name = submit_pair(config, args.workload_key, stable, assignment)
                print(f"START {number}/15 {condition} {name} (attempt {attempt})", flush=True)
                workflow = wait_workflow(name)
                target = args.output / f"{number:02d}-{condition}" / name
                target.mkdir(parents=True)
                write_json(target / "argo_workflow.json", workflow)
                if workflow["status"]["phase"] == "Succeeded":
                    break
                if attempt == 2:
                    raise RuntimeError(f"Trial {number} had two infrastructure failures")
            run_id, decision, rows = verify_pair(workflow, target, assignment, mlflow, repo)
            current_logs = kube(PILOT, "logs", candidate["pod"], "--tail=450")
            errors = sum(row["http_status"] == "503" for row in rows if row["environment"] == "canary")
            if capture("canary") != candidate or capture("baseline") != stable:
                raise ValueError(f"Trial {number} Canary condition or node identity changed")
            plain_logs = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", current_logs)
            observed_in_pod_log = bool(re.search(r'POST /predict HTTP/1\.1["\s]+503\b', plain_logs))
            result = {
                **assignment, "workflow": name, "mlflow_run": run_id, "attempts": attempt,
                "decision": decision["decision"], "reasons": decision["reasons"], "canary_http503": errors,
                "baseline": stable, "canary": candidate, "kubernetes_node_usage_before": node_context,
                "condition_banner_verified": verified_condition, "http503_reported_by_pod": observed_in_pod_log,
                "finished_at": utc_now(), "evidence_folder": str(target.relative_to(args.output)),
            }
            write_json(target / "result.json", result)
            completed.append(result)
            write_json(args.output / "progress.json", {"completed": completed, "planned": len(plan)})
            print(f"DONE {number}/15 {condition}: {decision['decision']} ({run_id})", flush=True)
    finally:
        restored = deploy_canary(desired)
        if restored["image_id"] != stable["image_id"] or restored["model_version"] != stable["model_version"]:
            raise RuntimeError("The working Canary did not return to its stable release")
        write_json(args.output / "completion.json", {
            "planned": len(plan), "completed": len(completed), "canary_restored": restored, "finished_at": utc_now(),
        })
        print(f"COMPLETE {len(completed)}/15; isolated Canary restored to {restored['model_version']}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workload-root", type=Path, required=True)
    parser.add_argument("--workload-key", required=True)
    parser.add_argument("--study-id", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--resume", action="store_true", help="continue a stopped study from its saved checkpoint")
    args = parser.parse_args()
    with (Path.home() / ".gourmetgram-gate-study.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run_study(args)


if __name__ == "__main__":
    main()
