"""Argo CD JSON requests with the cluster's certificate and a scoped token."""

import http.client
import json
import ssl


ARGOCD_HOST = "argocd-server.argocd.svc.cluster.local"
PROJECT = "gourmetgram-gate-pilot"
APPLICATION = "gourmetgram-gate-canary"
APPLICATION_PATH = "/api/v1/applications/" + APPLICATION


def request(path, certificate, *, token=None, body=None, method=None, dial_host=ARGOCD_HOST):
    context = ssl.create_default_context(cadata=certificate)
    # Connect to the service IP during setup on Node1 and verify its DNS name in TLS.
    connection = http.client.HTTPSConnection(ARGOCD_HOST, timeout=12, context=context)
    if dial_host != ARGOCD_HOST:
        create_connection = connection._create_connection
        connection._create_connection = lambda address, *args, **kwargs: create_connection(
            (dial_host, address[1]), *args, **kwargs,
        )
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    try:
        connection.request(
            method or ("GET" if body is None else "POST"), path,
            body=None if body is None else json.dumps(body).encode(), headers=headers,
        )
        with connection.getresponse() as response:
            raw = response.read()
            if not 200 <= response.status < 300:
                detail = ""
                if path.startswith("/api/v1/projects/"):
                    detail = ": " + json.loads(raw).get("message", "")
                raise RuntimeError(f"Argo CD API {path.split('?')[0]} returned HTTP {response.status}{detail}")
            return json.loads(raw)
    finally:
        connection.close()
