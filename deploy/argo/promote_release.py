"""Authorize one evaluated candidate and verify release on the isolated replica."""

import argparse
import json
import os
import re
import time
from pathlib import Path
from urllib.request import Request, urlopen

from mlflow.tracking import MlflowClient

from argocd_api import request
from release_action import CHART, REPO, canary, operation_for, production, release, tracking_run, write_record


DESTINATION = "gourmetgram-gate-release"
APP_PATH = "/api/v1/applications/" + DESTINATION
CREDENTIAL = Path("/var/run/gourmetgram/release-argocd")
MODEL_NAME = "GourmetGramFood11Model"
MODEL_ALIAS = "gate-release"
REGISTRY = "registry.kube-system.svc.cluster.local:5000/gourmetgram-app"
MANIFEST_TYPES = "application/vnd.docker.distribution.manifest.v2+json, application/vnd.oci.image.manifest.v1+json"


def artifact(client, run_id, name):
    return json.loads(Path(client.download_artifacts(run_id, name)).read_text())


def registry_digest(tag):
    url = f"http://{REGISTRY.rsplit('/', 1)[0]}/v2/gourmetgram-app/manifests/{tag}"
    with urlopen(Request(url, headers={"Accept": MANIFEST_TYPES}, method="HEAD"), timeout=6) as response:
        return response.headers["Docker-Content-Digest"]


def approved_candidate(client, run_id, workflow, snapshot):
    tracking_run(client, workflow, run_id, "PASS", "Succeeded")
    candidate = snapshot["candidate"]
    before = canary(candidate["model_version"], candidate["digest"])
    if before != candidate or before["startup_override"]:
        raise ValueError("The isolated Canary no longer matches the clean release that was captured")
    identities = artifact(client, run_id, "kubernetes_targets.json")
    measured = identities["before"]["canary"]
    if identities["before"] != identities["after"] or any(
        measured[key] != candidate[key] for key in ("pod_uid", "image_id", "restart_count")
    ):
        raise ValueError("The MLflow evidence describes a different candidate")
    decision = artifact(client, run_id, "decision.json")
    if (decision["decision"] != "PASS" or decision["trial_id"] != workflow
            or decision["deployments"]["canary"]["model_version"] != candidate["model_version"]
            or decision["deployments"]["canary"]["image_id"] != candidate["image_id"]):
        raise ValueError("The saved gate decision does not approve the exact candidate")
    match = re.fullmatch(r"1\.0\.([1-9][0-9]*)", candidate["model_version"])
    if not match:
        raise ValueError("The candidate version does not follow GourmetGram's original 1.0.N version convention")
    model_version = match[1]
    if registry_digest(f"canary-{candidate['model_version']}") != candidate["digest"]:
        raise ValueError("The existing Canary registry tag differs from the evaluated image digest")
    if client.get_model_version(MODEL_NAME, model_version).status != "READY":
        raise ValueError("The approved candidate does not have a ready MLflow model version")
    return model_version


def argo(path, *, method=None, body=None):
    return request(path, (CREDENTIAL / "ca.crt").read_text(),
                   token=(CREDENTIAL / "token").read_text().strip(), method=method, body=body)


def release_application():
    app = argo(f"{APP_PATH}?project={DESTINATION}")
    spec = app["spec"]
    source = spec["source"]
    if (spec["project"] != DESTINATION or spec["destination"]["namespace"] != DESTINATION
            or spec["destination"]["server"] != "https://kubernetes.default.svc"
            or source["repoURL"] != REPO or source["path"] != CHART
            or not re.fullmatch(r"[0-9a-f]{40}", source["targetRevision"])
            or spec.get("syncPolicy", {}).get("automated")):
        raise ValueError("The promotion application is not the pinned, isolated Argo CD destination")
    params = source["helm"]["parameters"]
    if [item["value"] for item in params if item["name"] == "role"] != ["baseline"]:
        raise ValueError("The isolated release application does not manage the baseline replica")
    return app


def sync_replica(snapshot, workflow, record):
    stable, candidate = snapshot["production"], snapshot["candidate"]
    actual_production = production(stable["model_version"], stable["digest"])
    record["production_before"] = actual_production
    if actual_production != stable:
        raise ValueError("Live Production changed after the evaluation began")
    tag = f"{MODEL_ALIAS}-{candidate['model_version']}"
    if registry_digest(tag) != candidate["digest"]:
        raise ValueError("The retagged image digest differs from the approved candidate")
    record["registry_tag"] = f"{REGISTRY}:{tag}"

    app = release_application()
    revision = app["spec"]["source"]["targetRevision"]
    operation = operation_for(app, workflow)
    pending = app.get("operation")
    if pending and not any(item["name"] == "gate-workflow" and item["value"] == workflow
                           for item in pending.get("info", [])):
        raise ValueError("An unrelated Argo CD operation is in progress")
    params = app["spec"]["source"]["helm"]["parameters"]
    index = next(i for i, item in enumerate(params) if item["name"] == "image")
    current = params[index]["value"]
    pinned = f"{REGISTRY}@{candidate['digest']}"
    if not operation and not pending:
        stable_image = f"{REGISTRY}@{stable['digest']}"
        allowed_images = {stable_image, pinned}
        if current not in allowed_images:
            raise ValueError("The isolated release destination is running an unexpected image")
        if current != pinned:
            record["replica_before"] = release("baseline", DESTINATION, 8000, stable["model_version"], stable["digest"])
            path = f"/spec/source/helm/parameters/{index}/value"
            patch = [{"op": "test", "path": path, "value": current},
                     {"op": "replace", "path": path, "value": pinned}]
            argo(APP_PATH, method="PATCH", body={"name": DESTINATION, "project": DESTINATION,
                                               "patchType": "json", "patch": json.dumps(patch)})
        argo(APP_PATH + "/sync", body={
            "name": DESTINATION, "project": DESTINATION, "revision": revision, "prune": False,
            "resources": [{"group": "apps", "kind": "Deployment", "namespace": DESTINATION, "name": "baseline"}],
            "infos": [{"name": "gate-workflow", "value": workflow}, {"name": "gate-decision", "value": "PASS"}],
        })
        print(f"Requested isolated Argo CD deployment of {candidate['model_version']} by digest", flush=True)

    deadline = time.monotonic() + 115
    while time.monotonic() < deadline:
        app = release_application()
        operation = operation_for(app, workflow)
        phase = operation.get("phase")
        if phase in {"Error", "Failed"}:
            raise RuntimeError(operation.get("message", f"Argo CD sync {phase}"))
        if phase == "Succeeded":
            result = operation["syncResult"]
            if result["revision"] != revision or not any(
                item["kind"] == "Deployment" and item["name"] == "baseline"
                and item["namespace"] == DESTINATION and item["status"] == "Synced"
                for item in result["resources"]
            ):
                raise ValueError("Argo CD did not sync the expected isolated Deployment")
            try:
                deployed = release("baseline", DESTINATION, 8000, candidate["model_version"], candidate["digest"])
            except (ValueError, OSError, KeyError):
                time.sleep(2)
                continue
            if app["status"]["sync"]["status"] == "Synced" and app["status"]["health"]["status"] == "Healthy":
                record["replica_after"] = deployed
                record["production_after"] = production(stable["model_version"], stable["digest"])
                if record["production_after"] != actual_production:
                    raise ValueError("Live Production changed while the isolated replica was being promoted")
                record["argocd"] = {"application": DESTINATION, "phase": phase, "revision": revision,
                                     "sync": "Synced", "health": "Healthy"}
                return
        time.sleep(2)
    raise TimeoutError("Could not verify the isolated Argo CD rollout")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("approve", "deploy", "confirm"))
    args = parser.parse_args()
    workflow, run_id = os.environ["GATE_WORKFLOW"], os.environ["MLFLOW_RUN_ID"].strip()
    snapshot = json.loads(os.environ["RELEASE_SNAPSHOT"])
    candidate = snapshot["candidate"]
    client = MlflowClient()
    if args.action == "approve":
        version = approved_candidate(client, run_id, workflow, snapshot)
        Path("/tmp/approved-model").write_text(version, encoding="utf-8")
        print(f"PASS verified in MLflow for candidate model {candidate['model_version']}", flush=True)
        return

    if args.action == "deploy":
        record = {"trial_id": workflow, "decision": "PASS", "promotion_status": "unverified",
                  "candidate": candidate, "namespace": DESTINATION}
        path = Path("/tmp/promotion-deployment.json")
        try:
            approved_candidate(client, run_id, workflow, snapshot)
            sync_replica(snapshot, workflow, record)
            record["promotion_status"] = "deployment_verified"
        except Exception as exc:
            record["error"] = str(exc)
            raise
        finally:
            write_record(path, record)
            client.log_artifact(run_id, str(path))
            client.set_tag(run_id, "promotion.status", record["promotion_status"])
        return

    record = artifact(client, run_id, "promotion-deployment.json")
    model = client.get_model_version_by_alias(MODEL_NAME, MODEL_ALIAS)
    if (record["trial_id"] != workflow or record["promotion_status"] != "deployment_verified"
            or model.version != candidate["model_version"].split(".")[-1]):
        raise ValueError("The isolated MLflow alias does not match the deployed candidate")
    record["mlflow_model"] = {"name": MODEL_NAME, "alias": MODEL_ALIAS, "version": model.version}
    record["promotion_status"] = "verified"
    path = Path("/tmp/promotion.json")
    write_record(path, record)
    client.log_artifact(run_id, str(path))
    client.set_tag(run_id, "gate.admission_decision", "PASS")
    client.set_tag(run_id, "promotion.status", "verified")
    print(f"Verified isolated release {candidate['model_version']} and model alias {MODEL_ALIAS}", flush=True)


if __name__ == "__main__":
    main()
