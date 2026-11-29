# Chameleon implementation plan

Add a runtime evaluation gate after GourmetGram reaches Canary and before Production promotion. The [local pilot](PILOT.md) and the standalone Chameleon trials established the workload and tested the gate. The integrated rerun will exercise the existing deployment pipeline and record the evidence in MLflow.

## 1. Deploy the isolated test services

Use the Chameleon cluster provisioned by Terraform and configured by Ansible. Argo CD uses Helm to deploy the test baseline and Canary on Kubernetes with images from the existing registry. Argo Events handles event triggers in the original stack, and Argo Workflows runs the release pipeline. The new evaluation step starts when the Canary is ready. The Gateway routes user traffic, while the evaluation targets the two internal services directly. [Original GourmetGram architecture](https://teaching-on-testbeds.github.io/mlops-chi/)

## 2. Run and log one pair end to end

Argo Workflows verifies both model versions and resolved image digests, runs the workload, and calls the validator. Python schedules the same Food-11 image at each planned time for both services. Locust sends the uploads and records their outcomes and response times. The workflow checks that the actual start times and offered rates match before it uses the measurements. The existing `gate.py` evaluates the paired records. [Locust as a Python library](https://docs.locust.io/en/stable/use-as-lib.html)

Create one MLflow evaluation run per pair and use the same trial ID in Argo and MLflow. Log the deployment identities, workload settings, metrics, decision, and reasons. Attach the Locust statistics, `requests.csv`, `trial.json`, `decision.json`, and the workload manifest. PostgreSQL backs MLflow’s tracking metadata, and MinIO stores its artifacts. Verify that the files open from the run and that a reviewer can replay the decision.

## 3. Rerun the study through the integrated workflow

After the first pair is traceable across the tools, rerun 15 pairs with the 220 held-out Food-11 images. Run five healthy pairs, five with a 250 ms Canary delay, and five with HTTP 503 on every twentieth Canary prediction. Use two requests per second per service, 30 seconds of warm-up, and 120 seconds of measurement. That schedules 7,200 measured requests. Run these pairs in evaluation-only mode so the baseline stays fixed across conditions. [Case study and analysis](CASE_STUDY.md)

## 4. Verify promotion and Canary rollback

Exercise all three decisions on isolated deployments. Capture Production’s exact model version and image digest as the rollback target. Verify that the active Canary still matches the evaluated release before the workflow acts.

| Decision | Workflow action |
|---|---|
| PASS | After the evidence is saved in MLflow, the existing `promote-model` workflow advances the verified candidate. Argo CD applies the approved deployment. |
| FAIL | Block promotion and use Argo CD to restore Canary to the release serving in Production. |
| HOLD | Block promotion and restore Canary to the same Production release because the evidence is insufficient. |

Add one short HOLD trial with Locust. Send 10 image uploads to each service over five seconds, for 20 measured requests. The gate requires at least 200 completed HTTP responses per service, so the expected outcome is HOLD. Route a timeout or missing evidence to HOLD as well. Use a distinct Canary candidate for the rollback checks, verify its `/version` and running image digest after the sync, and record the rollback result in MLflow under the original trial ID. [Argo workflow conditions](https://argo-workflows.readthedocs.io/en/latest/walk-through/conditionals/) · [Original promotion workflow](https://teaching-on-testbeds.github.io/mlops-chi/#promotion-to-production)

For the presentation, capture the actual Kubernetes deployment, Argo CD sync, Argo workflow, Locust results, and matching MLflow run. Use an approved run and a blocked run to show what happens to Canary.
