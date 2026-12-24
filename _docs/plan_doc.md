Ingest platform: GitOps, Dagster and CI/CD plans
Prepared 13 December 2026 for the k3s homelab ingest engine (namespace ingest).

## Overview and order of work

Current state: the image builds locally, is imported by hand onto the k3s nodes, and runs as a 
one-off Job in the ingest namespace with a hand-applied Secret (default_mongodb). Everything 
below replaces a manual step with a repeatable one.

The three pieces depend on each other, so the order matters:


|Phase     | Work | Why it sits here  |
|----------|------|-------------------|
|0         | Decide git host, registry and secrets tool (see the last section) | Everything else assumes these
|1         | CI builds and pushes versioned images                             | Argo and Dagster both need immutable tags in a registry
|2         | Move the ingest manifests under Argo                              | Gives Dagster a place to be deployed from
|3         | Deploy Dagster via Argo, migrate sources one by one               | Replaces the CronJobs
|4         | Retire CronJobs and tidy up                                       | Only after parity is proven

Rule of thumb: nothing moves to the next phase until the previous one has run cleanly through a few days of real schedules.


## Plan 1: Bring the ingest platform under ArgoCD

### Goal
Every object in the ingest namespace (and later Dagster) is declared in git, reconciled 
by Argo, and visible in the same UI as the rest of the homelab. No more hand-applied manifests, 
and no secrets in git.

### Target repo layout

Assuming your existing gitops repo uses an app-of-apps or ApplicationSet pattern, add the ingest 
app in the same style. Illustrative layout:

```
gitops-repo/
  apps/
    ingest.yaml              # Argo Application (or ApplicationSet entry)
  ingest/
    base/
      namespace.yaml
      sealed-secret.yaml
      # (Mongo is already managed elsewhere in the repo)
      cronjobs/              # one CronJob per source
      kustomization.yaml
    overlays/
      prod/kustomization.yaml   # image tags, schedules, resource tweaks
```

Match whatever convention your repo already uses. The point is one directory Argo can point at, 
with image tags in one place.

### Steps
1. Images with real tags (depends on Plan 3, phase 1). Manifests must reference immutable tags, for example ghcr.io/<you>/ingest:<git-sha>. Never latest, and no node-imported tarballs: Argo will happily schedule a pod onto a node that lacks the image. Until CI exists, a throwaway local registry on the cluster is the stopgap.
2. Secrets without committing them. Sealed Secrets looks to be running already, so use it (confirm the controller is healthy first). For reference, the alternatives are:
  - Sealed Secrets: a controller in the cluster, with encrypted SealedSecret objects that are safe to 
    commit. Lowest overhead, and my recommended default.
  - SOPS (with age) plus KSOPS or an Argo plugin: more flexible, more setup.
  - External Secrets Operator pointing at a secret store such as Vaultwarden: heavier, only worth 
    it if you want one source of truth for everything.
Move ingest-secrets over first, keeping the key names the code expects (default_mongodb, plus any API keys). Back up the sealing key, because losing it means re-sealing every secret.
3. Mongo. Mongo is already managed by Argo, so there is nothing to adopt. What this plan still needs from it:
  - Confirm the Mongo service DNS name and namespace, which go into the default_mongodb value 
    in the sealed secret.
  - Create a dedicated Mongo user for ingest with access to its own database only, rather than 
    reusing an admin credential.
  - Check the pod has an explicit --wiredTigerCacheSizeGB, a hard memory limit, data on local 
    disk (not the SMB mount), and a restic backup CronJob to the NAS following the same 
    pattern as your Vaultwarden backup.
  - Create the TTL and unique indexes through a declarative step (an Argo PostSync hook Job 
    running idempotent createIndex calls), not by hand in a shell.
4. CronJobs as manifests. One CronJob per source, same container image, with the config path, environment and stage passed as args. Keep concurrencyPolicy: Forbid, activeDeadlineSeconds, memory limits and ttlSecondsAfterFinished. Do not commit test Jobs. Jobs created with kubectl create job --from=cronjob/... are not Argo-managed, which is what you want.
5. The Argo Application.

```YAML
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata:
  name: ingest
  namespace: argocd
spec:
  project: default
  source:
    repoURL: https://github.com/<you>/<gitops-repo>.git
    targetRevision: main
    path: ingest/overlays/prod
  destination:
    server: https://kubernetes.default.svc
    namespace: ingest
  syncPolicy:
    automated:
      prune: true
      selfHeal: true
    syncOptions:
      - CreateNamespace=true
      - ServerSideApply=true
```

Use sync waves so ordering is deterministic: namespace and sealed secret (wave 0), Mongo (wave 1), CronJobs (wave 2), and the index-creation hook as PostSync.
6. Cutover. Delete the hand-made Secret and Jobs only after Argo has created its own, and one manual Job from the Argo-managed CronJob has succeeded. Turn prune on last.

### Validation
  - Argo shows Healthy and Synced, and a deliberate kubectl edit of a CronJob is reverted by self-heal.
  - Delete the Secret in a test and confirm Sealed Secrets recreates it.
  - A manual Job from the CronJob writes rows to Mongo, and the TTL and unique indexes exist.
  - Restore test: a restic restore of Mongo into a scratch namespace.

### Rollback
Git revert and sync. Take a Mongo backup before enabling prune, and keep the old hand-applied manifests in a branch for a week.

Risks
  - Enabling prune before the hand-applied Secret and Jobs have been replaced by 
    Argo-managed ones. Turn prune on last.
  - selfHeal can fight anything that changes CronJobs by hand (such as suspend toggles). 
    Use ignoreDifferences for spec.suspend if you pause jobs manually.
  - Losing the Sealed Secrets key.

## Plan 2: Migrate orchestration to Dagster on k3s

### Goal

Dagster runs inside k3s, deployed by Argo, orchestrating the existing ingest code as assets 
(raw landing, then transform) with schedules, retries, partitions and a UI. CronJobs are 
retired source by source.

### Capacity decision first

Dagster at rest (webserver, daemon, user-code server) is roughly 1 to 1.5 GB, plus a 
short-lived pod per run. Your Airflow migration is a competing scheduler, so pick one: 
running both wastes RAM you do not have. If Dagster wins, pause the Airflow migration. 
Put Dagster's long-lived pods on the node with the most free memory using a nodeSelector.

### Architecture
  - Chart: the official dagster/dagster Helm chart, deployed by Argo as a multi-source 
    Application (chart from the Dagster Helm repo, values file from your gitops repo).
  - Metadata storage: Postgres. Skip the bundled Bitnami subchart (same deprecated-image 
    problem) and use the LAN Postgres you already run outside k3s: a new dagster database 
    and user, with the password in a Sealed Secret named dagster-postgresql-secret.
  - Code location: your ingest image becomes a gRPC code-location server (a user-code 
    deployment). Dagster launches each run as a Kubernetes Job using that same image.
  - Run launcher: K8sRunLauncher, with run pods getting the same env secret (ingest-secrets) 
    so default_mongodb resolves.
  - UI access: Tailscale ingress only. The open-source webserver has no built-in auth, 
    so it must never be exposed beyond the tailnet.

### Values sketch (verify key names against the chart version you pin)

```YAML
postgresql:
  enabled: false
  postgresqlHost: <lan-postgres-ip>
  postgresqlUsername: dagster
  postgresqlDatabase: dagster
  postgresqlPort: 5432
global:
  postgresqlSecretName: dagster-postgresql-secret
dagsterWebserver:
  resources:
    requests: {cpu: 100m, memory: 256Mi}
    limits: {memory: 512Mi}
dagsterDaemon:
  resources:
    requests: {cpu: 100m, memory: 256Mi}
    limits: {memory: 512Mi}
runLauncher:
  type: K8sRunLauncher
dagster-user-deployments:
  enabled: true
  deployments:
    - name: ingest
      image:
        repository: ghcr.io/<you>/ingest
        tag: <git-sha>
        pullPolicy: IfNotPresent
      dagsterApiGrpcArgs: ['-m', 'ingest.definitions']
      port: 3030
      envSecrets:
        - name: ingest-secrets
      resources:
        requests: {cpu: 50m, memory: 192Mi}
        limits: {memory: 512Mi}
```

### Code changes
1.  Make main.py importable. Move the body into a function such as run(config, environment, stage, dryrun) 
    and keep argparse as a thin wrapper. Dagster calls the function, and the CLI still works for debugging.
2.  Resources. A MongoResource that reads the connection from the environment variable your config 
    convention already uses (default_mongodb), so connections are built in one place.
3.  Assets. Per source, a raw asset (fetch and upsert into the TTL'd collection) and a clean asset 
    (transform from the buffer). Replaying after a bad transform becomes re-materializing the clean asset.
4.  Partitions. Daily or hourly partitions for sources with date-based APIs, which gives you UI backfills 
    for free.
5.  Schedules and retries. Cron schedules replacing the CronJob schedules, a RetryPolicy with delay on 
    raw assets, and max_concurrent_runs kept low (2 is sensible for your nodes) so runs queue instead 
    of OOM-killing the node.
6.  Checks. Asset checks for row counts and freshness. These are your alerting hook.

```PYTHON
from dagster import asset, RetryPolicy, ConfigurableResource

class MongoResource(ConfigurableResource):
    env_var: str = 'default_mongodb'

@asset(retry_policy=RetryPolicy(max_retries=2, delay=30), group_name='example')
def example_raw(mongo: MongoResource):
    run(config='config/example.yaml', environment='prod', stage='extract', dryrun=False)
```

### Migration phases
- Deploy empty. Argo deploys Dagster with no sources. Confirm the UI over Tailscale, that the 
  daemon is healthy, that metadata is landing in Postgres, and that memory use is where you expected.
- One source via the existing image. Wrap one source as an asset that simply invokes the existing 
  entrypoint. Run it alongside its CronJob for a few cycles and compare row counts and cursors in Mongo.
- Native assets. Split raw and clean, add partitions and checks, and drop the wrapper for that source.
- Repeat per source. Suspend each source's CronJob (spec.suspend: true in git, not by hand) once 
  its Dagster schedule has proven stable.
- Retire. Delete the CronJobs, and remove Airflow if it is no longer needed.

### Operations
- Run pod hygiene: set a TTL on run Jobs so finished pods do not pile up, enable run monitoring so 
  hung runs are failed, and cap run history retention.
- Backups: back up the Dagster Postgres database with the same restic pattern. The metadata is cheap 
  to lose, but the schedule and run history are nice to keep.
- Logs: compute logs go to the pod logs by default. If you run a log stack they appear there, 
  otherwise configure compute log storage on the NAS.

Risks
- Memory on the node. Watch it for a week, and if it is tight move the daemon and webserver to 
  the other node or trim Mongo's cache.
- Chart version drift and changed value keys. Pin the chart version and read release notes before 
  bumping.
- The code-location image and the run-pod image are the same, so a bad image breaks both 
  scheduling and runs. Keep the previous tag one revert away.
- Schedules that start enabled after deploy. Set their default status to stopped until you are ready.

## Plan 3: CI and deployment strategy for the ingest engine

### Goal

A merge to main produces a tested, scanned, versioned image and a deployment change in git, 
and Argo rolls it out. Rolling back is a git revert. No hand-built tarballs.

### Decisions

Where CI runs. Three options:

- GitHub Actions with GHCR (recommended start): no CI infrastructure to run, images pushed to GitHub's 
  registry, and k3s pulls over the internet. Use a public repo or a pull secret for a private one.
- Local registry plus a self-hosted runner: everything stays on the LAN and pulls are fast, but you 
  run and secure a runner and a registry on nodes with little RAM to spare.
- Self-hosted git forge with in-cluster CI (Gitea or Forgejo with Woodpecker): the most 
  homelab-native, and the most to maintain.

This plan assumes GitHub. The stages translate to the others.

Where manifests live. Keep the gitops repo separate from the application repo. CI in the app repo pushes a small commit (an image tag bump) to the gitops repo using a deploy key or fine-grained token scoped to that repo only.
Tagging. Immutable tags only: the short git SHA on every build, plus a semver tag for releases you cut deliberately. Manifests reference the SHA tag.
Pipeline stages

1.  Lint and types: ruff, and mypy on the connector interfaces if you want it.
2.  Unit tests: pytest with recorded HTTP responses (respx or vcrpy) for each connector, plus pydantic schema tests so API drift fails in CI rather than in production.
3.  Integration test: a Mongo service container, with the engine run in dry-run and then real mode against a throwaway database, asserting document counts and indexes.
4.  Build: buildx for the platform your nodes use (add arm64 only if you have arm nodes), with layer caching.
5.  Scan: Trivy on the image, failing on critical findings that have fixes.
6.  Push: to the registry with the SHA tag.
7.  Deploy: bump the tag in the gitops repo (kustomize edit set image or yq), commit to a branch, and either auto-merge or open a PR you merge yourself. Argo syncs.

```YAML
name: ci
on:
  push:
    branches: [main]
  pull_request:
jobs:
  test:
    runs-on: ubuntu-latest
    services:
      mongo:
        image: mongo:7
        ports: ['27017:27017']
    steps:
      - uses: actions/checkout@v4
      - uses: astral-sh/setup-uv@v5
      - run: uv sync --frozen
      - run: uv run ruff check .
      - run: uv run pytest -q
        env:
          default_mongodb: mongodb://localhost:27017/ci
  image:
    needs: test
    if: github.ref == 'refs/heads/main'
    runs-on: ubuntu-latest
    permissions:
      contents: read
      packages: write
    steps:
      - uses: actions/checkout@v4
      - uses: docker/setup-buildx-action@v3
      - uses: docker/login-action@v3
        with:
          registry: ghcr.io
          username: ${{ github.actor }}
          password: ${{ secrets.GITHUB_TOKEN }}
      - uses: docker/build-push-action@v6
        with:
          context: .
          push: true
          platforms: linux/amd64
          tags: ghcr.io/${{ github.repository_owner }}/ingest:${{ github.sha }}
          cache-from: type=gha
          cache-to: type=gha,mode=max
```

Adapt the install step if the project uses pip rather than uv. The deploy stage (the tag-bump commit to the gitops repo) becomes the next job in this file once the image job works.

### Environments and promotion
Start with one environment (prod). The existing -e argument and the -d dry-run flag already give you a 
safe path: CI runs dry-run against a throwaway Mongo, and a new image can be rolled out with the 
dry-run flag set in the manifest first, then flipped in a second commit. Add a separate ingest-dev 
namespace and Mongo database only if you find yourself wanting one.


### Dagster specifics
The user-code deployment and the run pods share the image, so one tag bump rolls the code location. 
Dagster picks up new code when the user-code pod restarts, and in-flight runs finish on the old image. 
Because the tag lives in the Dagster Helm values file in git, the same CI job edits that file.

### Secrets in CI
CI holds only the registry token and the gitops deploy key. Application secrets (default_mongodb, API keys) 
never pass through CI; they exist as Sealed Secrets in the cluster.

### Rollback and retention
Rollback is a revert of the tag bump commit. Keep the last ten or so image tags in the registry (a retention rule or a scheduled cleanup) so a revert always has something to pull.

### Optional extras
Renovate or Dependabot for dependency and base-image updates, Argo CD Notifications for sync failures, and a nightly scheduled CI run that exercises the connector tests against the live APIs to catch upstream breaking changes early.


### Decisions needed before starting
1.  Git host and registry: GitHub is confirmed, so GHCR is the natural registry.
2.  Secrets tool: Sealed Secrets appears to be in place already. Confirm the controller is running (kubectl get pods -n kube-system | grep sealed) and that its sealing key is backed up.
3.  How Mongo is deployed today: already managed by Argo, so there is no adoption step; note its service DNS name for the connection secret.
4.  Airflow versus Dagster: confirm that Dagster replaces Airflow, so the migration can be paused.
5.  Existing gitops conventions: app-of-apps or ApplicationSet, Kustomize or Helm, so the new directories match.