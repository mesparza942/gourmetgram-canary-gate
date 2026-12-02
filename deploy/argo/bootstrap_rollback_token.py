"""Provision an expiring, application-scoped Argo CD sync token from Node1."""

import argparse
import base64
import json
import subprocess
import time
from uuid import uuid4

from argocd_api import PROJECT, request


def kubectl(*args, input=None):
    return subprocess.check_output(["kubectl", *args], text=True, input=input, timeout=25)


def secret(name, key):
    data = json.loads(kubectl("-n", "argocd", "get", "secret", name, "-o", "json"))["data"]
    return base64.b64decode(data[key]).decode()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--promotion", action="store_true", help="grant access to the isolated promotion replica")
    args = parser.parse_args()
    project, application, role, secret_name = (
        ("gourmetgram-gate-release", "gourmetgram-gate-release", "promote-replica", "gourmetgram-gate-release-argocd")
        if args.promotion else (PROJECT, "gourmetgram-gate-canary", "restore-canary", "gourmetgram-gate-argocd")
    )
    certificate = secret("argocd-secret", "tls.crt")
    ip = kubectl("-n", "argocd", "get", "svc", "argocd-server", "-o", "jsonpath={.spec.clusterIP}").strip()
    credentials = {"username": "admin", "password": secret("argocd-initial-admin-secret", "password")}
    admin = request("/api/v1/session", certificate, body=credentials, dial_host=ip)["token"]
    token_id = str(uuid4())
    token = request(
        f"/api/v1/projects/{project}/roles/{role}/token", certificate, token=admin, dial_host=ip,
        body={"project": project, "role": role, "expiresIn": 172800, "id": token_id},
    )["token"]
    for attempt in range(10):
        try:
            app = request(f"/api/v1/applications/{application}", certificate, token=token, dial_host=ip)
            assert app["spec"]["project"] == project
            break
        except RuntimeError:
            if attempt == 9:
                raise
            time.sleep(2)
    try:
        request("/api/v1/applications/gourmetgram-production", certificate, token=token, dial_host=ip)
    except RuntimeError as exc:
        if "HTTP 403" not in str(exc) and "HTTP 404" not in str(exc):
            raise
    else:
        raise RuntimeError("The new token can also access the live Production application")
    manifest = {
        "apiVersion": "v1", "kind": "Secret",
        "metadata": {"namespace": "argo", "name": secret_name,
                     "annotations": {"gourmetgram-gate/token-id": token_id}},
        "type": "Opaque",
        "data": {key: base64.b64encode(value.encode()).decode()
                 for key, value in {"token": token, "ca.crt": certificate}.items()},
    }
    # Standard output only contains the Kubernetes resource name.
    print(kubectl("apply", "--server-side", "--field-manager=gourmetgram-gate-bootstrap", "-f", "-",
                  input=json.dumps(manifest)).strip())


if __name__ == "__main__":
    main()
