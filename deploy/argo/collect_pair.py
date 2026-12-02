"""Run the in-cluster Locust pair and record the Kubernetes targets it reached."""

import argparse
import json
import re
import resource
import shutil
import ssl
import subprocess
import sys
import time
from pathlib import Path
from urllib.request import Request, urlopen

from gate import ENVIRONMENTS


NAMESPACE = "gourmetgram-gate-pilot"
SERVICE_ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")
SERVICE_NAMES = dict(zip(ENVIRONMENTS, ("baseline", "canary")))


def kubernetes_object(path):
    context = ssl.create_default_context(cafile=str(SERVICE_ACCOUNT / "ca.crt"))
    request = Request(
        "https://kubernetes.default.svc" + path,
        headers={"Authorization": "Bearer " + (SERVICE_ACCOUNT / "token").read_text().strip()},
    )
    with urlopen(request, context=context, timeout=5) as response:
        return json.load(response)


def verify_target(service, expected_digest, namespace=NAMESPACE):
    namespace_path = f"/api/v1/namespaces/{namespace}"
    endpoints = kubernetes_object(f"{namespace_path}/endpoints/{service}")
    addresses = [address for subset in endpoints.get("subsets", []) for address in subset.get("addresses", [])]
    if len(addresses) != 1:
        raise ValueError(f"{service} must have exactly one ready endpoint")
    address = addresses[0]
    ref = address["targetRef"]
    if ref["kind"] != "Pod" or ref["namespace"] != namespace:
        raise ValueError(f"{service} does not target a pod in {namespace}")
    pod = kubernetes_object(f"{namespace_path}/pods/{ref['name']}")
    container = next(
        (item for item in pod["status"].get("containerStatuses", []) if item["name"] == "gourmetgram-app"),
        {},
    )
    image_id = container.get("imageID", "")
    if (
        pod["metadata"]["uid"] != ref["uid"] or pod["status"].get("podIP") != address["ip"]
        or pod["metadata"].get("deletionTimestamp") or pod["metadata"]["labels"].get("app") != service
        or not container.get("ready") or not image_id.endswith("@" + expected_digest)
    ):
        raise ValueError(f"{service} does not match the expected ready GourmetGram image")
    return {
        "namespace": namespace,
        "service": service,
        "pod": ref["name"],
        "pod_uid": ref["uid"],
        "node": pod["spec"]["nodeName"],
        "image_id": image_id,
        "restart_count": container["restartCount"],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workload", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--phase", choices=("pilot", "final"), required=True)
    parser.add_argument("--rate", type=int, required=True)
    parser.add_argument("--seconds", type=int, required=True)
    parser.add_argument("--warmup", type=int, required=True)
    parser.add_argument("--seed", type=int, default=5306)
    for service in SERVICE_NAMES.values():
        parser.add_argument(f"--{service}-digest", required=True)
        parser.add_argument(f"--{service}-version", required=True)
    args = parser.parse_args()
    manifest = args.workload / ("food11-pilot.json" if args.phase == "pilot" else "final_food11.json")
    identities, targets, expected = {}, {}, {}
    for environment, service in SERVICE_NAMES.items():
        digest = getattr(args, f"{service}_digest")
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
            parser.error(f"{service} needs a pinned SHA-256 image digest")
        expected[environment] = digest
        identity = identities[environment] = verify_target(service, digest)
        targets[environment] = {
            "url": f"http://{service}.{NAMESPACE}.svc.cluster.local:8000",
            "model_version": getattr(args, f"{service}_version"),
            "image_id": identity["image_id"],
        }
        print(f"{service}: {identity['pod']} on {identity['node']} ({identity['image_id']})", flush=True)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    target_file = args.output.parent / "targets.json"
    target_file.write_text(json.dumps(targets), encoding="utf-8")
    started = time.monotonic()
    subprocess.run([
        sys.executable, str(Path(__file__).with_name("collect_locust.py")),
        str(target_file), str(manifest), str(args.workload / "Food-11"), str(args.output),
        "--source", "chameleon", "--phase", args.phase, "--rate", str(args.rate),
        "--seconds", str(args.seconds), "--warmup", str(args.warmup), "--seed", str(args.seed),
    ], check=True)
    cost = resource.getrusage(resource.RUSAGE_CHILDREN)
    (args.output / "collector_cost.json").write_text(json.dumps({
        "scope": "Locust subprocess, including input validation, warm-up and measurement",
        "elapsed_s": time.monotonic() - started,
        "cpu_seconds": cost.ru_utime + cost.ru_stime,
        "peak_rss_kib_linux": cost.ru_maxrss,
    }, indent=2) + "\n", encoding="utf-8")

    shutil.copyfile(manifest, args.output / "workload_manifest.json")
    trial_path = args.output / "trial.json"
    trial = json.loads(trial_path.read_text(encoding="utf-8"))
    final_identities = {}
    for environment, service in SERVICE_NAMES.items():
        try:
            identity = verify_target(service, expected[environment])
        except (OSError, ValueError, KeyError) as exc:
            identity = {"error": str(exc)}
        final_identities[environment] = identity
        trial["version_checks"][environment] &= identity == identities[environment]
    trial_path.write_text(json.dumps(trial, indent=2) + "\n", encoding="utf-8")
    (args.output / "kubernetes_targets.json").write_text(
        json.dumps({"before": identities, "after": final_identities}, indent=2) + "\n", encoding="utf-8",
    )


if __name__ == "__main__":
    main()
