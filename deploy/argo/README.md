# Run one Chameleon pair in Argo Workflows

The `gourmetgram-gate-evaluate` template runs the matched Locust workload against the isolated `baseline` and `canary` services in `gourmetgram-gate-pilot`. It requires the existing Argo artifact repository and the GourmetGram MLflow service. The evaluation account reads the Pods and the two service endpoints in the test namespace. It can report Argo task results in the `argo` namespace.

1. Stage a compressed tar archive under `gourmetgram-gate/workloads/` in the existing Argo artifact bucket. Include the `Food-11` image directory and the manifest at the archive root. Name the manifest `food11-pilot.json` for the pilot or `final_food11.json` for the held-out study. The collector verifies each image against its manifest.
2. From a terminal configured for the Chameleon cluster, install the template and submit the pair. Supply the actual model versions and pinned image digests for the two test services.

   ```sh
   kubectl apply -f deploy/argo/evaluation-access.yaml -f deploy/argo/evaluate-pair.yaml
   bash deploy/argo/submit-pair.sh "$WORKLOAD_KEY" "$BASELINE_DIGEST" "$CANARY_DIGEST" \
     "$BASELINE_VERSION" "$CANARY_VERSION" pilot
   ```

3. Open the workflow in Argo. `locust-pair` captures measurements and verifies the serving Pod identities before and after collection. `gate-decision` applies the policy. `mlflow-evidence` logs the decision, metrics and eight evidence files under the matching workflow name in the **GourmetGram Canary Gate** experiment. Use the workflow’s `mlflow-run-id` output to find that run.

The default trial warms up both services for 30 seconds and measures for 120 seconds at two image uploads per second per service. This template runs in evaluation-only mode.


## Restore an isolated Canary after rejection

`gourmetgram-gate-admit` uses the same Locust evaluation and adds a release check and an Argo CD restore step. It reads the version and resolved image digest of the actual Production endpoint before evaluation. The isolated Canary remains tied to the captured release while the decision is made.

From Node1, apply the isolated Argo CD project before updating the serving applications. The bootstrap script uses the cluster's existing Argo CD admin credential in memory to create a 48-hour token that can sync the isolated Canary application. The restore pod mounts that scoped token and the Argo CD certificate. New tokens can be issued with the same script when needed.

```sh
kubectl apply -f deploy/argocd/rollback-project.yaml -f deploy/argocd/serving-apps.yaml
kubectl apply -f deploy/argo/evaluation-access.yaml -f deploy/argo/admission-access.yaml
kubectl apply -f deploy/argo/evaluate-pair.yaml -f deploy/argo/admit-pair.yaml
python3 deploy/argo/bootstrap_rollback_token.py
```

Set `GATE_ROLLBACK_REVISION` to the full Argo CD Git revision whose Canary image matches Production. Then use the same `submit-pair.sh` command with the actual restored version and digest as the baseline and the staged isolated candidate as Canary. To test HOLD in the Argo UI, set the measurement window to five seconds, warm-up to zero, and the request rate to two per second per service.

FAIL and HOLD block promotion and request a sync of the isolated Canary Deployment. A failed evaluator that produces no verifiable result is recorded as HOLD. The restore step confirms the applied Git revision and verifies that the isolated Canary serves the same model version and image digest as Production. It attaches `rollback.json` to the matching MLflow run. A saved PASS enters the isolated promotion path.


## Promote an approved candidate to the isolated release replica

Apply the replica definition and provision its Argo CD credential from Node1:

```sh
kubectl apply -f deploy/argocd/promotion-replica.yaml
python3 deploy/argo/bootstrap_rollback_token.py --promotion
```

In Argo CD, sync `gourmetgram-gate-release` once to initialize its baseline Deployment and Service. The application runs in its own namespace with the existing serving chart. Its 48-hour credential is limited to reading, updating, and syncing that application.

The admission workflow checks the finished PASS record in MLflow and rechecks the evaluated Canary identity. It calls the original `promote-model` image retagging step for the isolated `gate-release` tag. Argo CD deploys the approved digest to the replica and the workflow verifies its model version and image identity. The existing model-alias step sets `gate-release` in MLflow once the rollout is verified. The evaluation run retains `promotion-deployment.json` and `promotion.json` to connect the decision, Argo CD sync, running image, and alias.


## Run the held-out Food-11 study

Prepare the final Food-11 archive as described above. On Chameleon Node1, with the two isolated serving applications synced, run the study from the repository root:

```sh
PYTHONPATH="$PWD" python3 deploy/argo/run_study.py \
  --workload-root "$WORKLOAD_ROOT" --workload-key "$WORKLOAD_KEY" \
  --study-id "$STUDY_ID" --output "$STUDY_OUTPUT"
```

Use the verified held-out workload containing 220 images and a new output directory. The runner preassigns 15 sequential trials across five blocks and checks that the baseline pod, image and resources stay stable. It stages each Canary condition, submits an evaluation-only workflow, verifies the MLflow artifacts, replays the gate decision, and saves the results locally on Node1. It restores Canary to its original deployment after the trials. The workflow records the condition and Locust subprocess cost alongside the usual evaluation artifacts. The gate receives the paired request records and trial settings. To resume a stopped study, run the same command with `--resume` and the same output folder. The runner checks the saved assignments and keeps completed pairs.
