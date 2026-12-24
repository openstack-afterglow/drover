# Application templates

Application templates are versioned manifests shipped with Drover; they are not the administrator-managed `/v1/cluster-templates` defaults. The worker runs Helm 3.20.2 from the worker image (checked SHA-256 for Linux amd64 and arm64). No additional Drover controller runs in the cluster. The GitHub Actions Runner Controller (ARC) is installed as part of the application itself.

## API

All routes use the normal Keystone project context. Catalogue discovery uses project authentication, status uses cluster read policy, and install/retry/remove use the existing cluster scale policy. An installation is unique per `(cluster_id, template_id)`. Foreign project clusters return 404. Standalone mutation requests require an `ACTIVE` cluster.

| Method and path | Request body | Response |
|---|---|---|
| `GET /v1/application-templates` | None | `200` array of manifests |
| `GET /v1/application-templates/{template_id}` | None | `200` manifest, `404` unknown template |
| `POST /v1/clusters/{cluster_id}/applications/{template_id}` | `{"inputs": {…}}` | `202` installation status |
| `GET /v1/clusters/{cluster_id}/applications/{template_id}` | None | `200` installation status, `404` absent |
| `POST /v1/clusters/{cluster_id}/applications/{template_id}/retry` | None | `202` installation status |
| `DELETE /v1/clusters/{cluster_id}/applications/{template_id}?delete_data=false` | None; see [Removal](#removal) | `202` installation status |

A manifest exposes `id`, `version`, `title_key`, `description_key`, `minimum`, `k3s`, `input_schema`, ordered `charts`, `health`, and `removal_order`, plus optional `cleanup` and `health_timeout_seconds`. Installation status exposes `id`, `cluster_id`, `template_id`, `template_version`, `state`, `action` (`install` or `remove`), `step`, nullable `error_code`, `operation_id`, `created_at`, `updated_at`, and nullable `finished_at`. Inputs are not echoed. `operation_id` links to the existing operation and event routes. A repeated install with the same normalized inputs returns the existing installation; different inputs conflict until removal. Repeated retry/removal while that action is pending does not queue another action. Removal refuses a running install; retry a failed action or remove a failed install. `422` means invalid input, `409` means incompatible state or different inputs.

`POST /v1/clusters/async` additionally accepts `"application_template": {"id": "github-actions", "inputs": {…}}`. The existing creation SSE and `Idempotency-Key` behavior are unchanged for requests without it; use the application status route after creation is admitted. The job is queued alongside creation but does not access the guest before the cluster is `ACTIVE`. If creation fails, the application cannot install. It can be retried once the cluster is `ACTIVE` again.

## GitHub Actions

Template `github-actions` v1.0.0 installs the official `gha-runner-scale-set-controller` and `gha-runner-scale-set` artifacts, both 0.15.1, from `oci://ghcr.io/actions/actions-runner-controller-charts`. The exact OCI manifest digests are in [the shipped manifest](../drover/templates/applications/github-actions.json). Helm pulls by digest and installs the downloaded chart only after checking its identity and exact version. Chart pins do not pin the container image digests independently.

| Input | Type and constraints |
|---|---|
| `organization_url` | `https://github.com/<organization>`; not a repository URL |
| `runner_group` | GitHub organization runner group; letters, digits, spaces, periods, hyphens and underscores; starts with a letter or digit |
| `scale_set_name` | Lowercase DNS label, at most 45 characters; use it as `runs-on` in workflows |
| `min_runners` | Integer 0–100; defaults to 0 and must not exceed `max_runners` |
| `max_runners` | Required integer 1–100 |
| `container_mode` | `none` (ordinary runner), or `dind` (privileged Docker-in-Docker) |
| `github_app_id`, `github_app_installation_id` | Digit strings, write-only |
| `github_app_private_key` | GitHub App PEM string, write-only |

The worker requires a healthy guest API and at least one Ready, schedulable server with 2 vCPUs and 2 GiB of reported memory. Dedicated agents are optional. `dind` is not a security boundary: a privileged runner can undermine guest/network isolation. Use it only on dedicated clusters for trusted repositories and workflows. Select a restricted GitHub runner group and scope the GitHub App to the organization. Do not use this setup for untrusted public pull requests.

Installation state: `PENDING → INSTALLING → VERIFYING → READY`, or `FAILED` with a safe error code. Removal moves through `REMOVING → REMOVED`, or `FAILED` on error. The worker inspects live releases after reclaiming a lease; it skips a deployed release, repairs a failed one, and clears a pending release before reinstalling. Readiness requires the current controller Deployment to be available, the four ARC CRDs established, and a Ready, running ARC listener in the controller namespace. It does not prove that a GitHub workflow can complete. Removal uninstalls the runner chart before the controller so ARC can process finalizers, then removes its dedicated namespaces and clears the saved inputs. Shared CRDs are retained. Existing namespaces not marked as owned by the installation are not adopted. Do not put other workloads in the dedicated namespaces.

### Egress and secrets

K3s's **embedded network-policy controller** enforces the NetworkPolicies. The templates require it to remain enabled (the Drover K3s default). Runner egress permits CoreDNS (UDP/TCP 53) and public IPv4/IPv6, excluding private, loopback, link-local, carrier-grade NAT, and other nonpublic ranges. Configure additional cloud public CIDRs under `[drover] application_egress_deny_cidrs = [...]` in `drover.toml` or the JSON-list environment setting `DROVER_APPLICATION_EGRESS_DENY_CIDRS`. Kolla sets it with `drover_application_egress_deny_cidrs`. Policy is installed before ARC workloads. In the controller namespace only, the Kubernetes API Service and target IP/port pairs are explicitly allowed in addition to DNS and public egress so the controller and listener can reach the API. The runner namespace does not receive that exception. The policy is an egress safeguard, not tenant isolation from cluster administrators, host networking or the local node. Kubernetes policies are additive; a guest administrator can change or weaken them. New configuration is applied on a subsequent install/reconciliation attempt, not continuously.

All installation inputs are encrypted in SQL using the existing Drover encryption key; request fingerprints are keyed. The worker sends the App inputs only in the Kubernetes Secret API request, never as Helm values or process arguments. Helm receives only the name of the Secret. Drover's Secret proxy does not serve the reserved ARC namespaces, including ARC-generated listener Secrets. Kubernetes administrators can still access guest Secrets, and guest etcd/SQLite encryption and audit policy are separate operational controls. The worker does not log Helm output or Kubernetes response bodies. Kubeconfig and values are passed via 0600 unnamed temporary files; normal exit and cancellation also clean the private Helm home and cache directory.

## Argo CD, Ray, Slurm and Kubeflow Trainer

All four are v1.0.0, use only the inputs below (each has a default) and create `ClusterIP` Services without an Ingress. Reach a UI with `kubectl port-forward` as a cluster administrator.

| Template | Charts | Inputs (default) | Minimum enforced before install | Cluster needs |
|---|---|---|---|---|
| `argo-cd` | `argo-cd` 10.20.14 (Argo CD v3.6.7), OCI | `server_replicas` 1–2 (1) | 1 server, 2 vCPU, 3584 MiB | No PVC, extra node or GPU |
| `ray` | `kuberay-operator` and `ray-cluster` 1.8.0 (Ray 2.52.0), HTTPS archives | `worker_replicas` 1–2 (1), `worker_memory` `1Gi`/`2Gi` (`1Gi`) | 1 server, 4 vCPU, 7168 MiB | No PVC or extra node; CPU only |
| `slurm` | `slurm-operator-crds`, `slurm-operator` and `slurm` 1.3.0 (Slurm 26.05), OCI | `worker_replicas` 1–2 (1), `worker_cpu` 1–2 (1), `worker_memory` `1Gi`/`2Gi`/`4Gi` (`1Gi`) | 1 server and 1 agent, each 4 vCPU, 7168 MiB | **Default StorageClass** for a 10 GiB `ReadWriteOnce` volume; **one node per Slurm worker**; CPU only |
| `kubeflow-trainer` | `kubeflow-trainer` 2.4.0 with JobSet 0.13.0, OCI | None | 1 server, 4 vCPU, 7168 MiB | Kubernetes 1.31+; no PVC; GPUs only if your training jobs request them |

The minimums leave room for a small workload and are not measured limits. With two 2 GiB Ray workers, a single 8 GB node has almost no memory left; use a larger one. Two Slurm workers need two schedulable nodes with room for each worker. Memory minimums are what the node reports, which is less than the flavor size: 3584 and 7168 MiB correspond to 4 and 8 GB flavors. The check counts node capacity, not free capacity, so other workloads can still leave Pods pending; the installation then fails with `application_health_timeout`. K3s provides the `local-path` default StorageClass unless it was disabled. A `local-path` volume stays on one node and is lost with it. None of the templates installs GPU drivers or a device plugin.

**READY** means, for the current generation of each object:

- `argo-cd`: all Deployments available, application-controller StatefulSet rolled out, three CRDs established, and the controller reports a status on a temporary `Application` named `drover-health-check`. That object names a project that does not exist, so it deploys nothing; it is deleted after the check. Access to your Git repositories is not tested.
- `ray`: operator available, four CRDs established, `RayCluster` provisioned with a Ready head Pod and all workers Ready.
- `slurm`: operator and webhook available, controller answers a Slurm ping, controller and login Pods ready, and every worker registered in Slurm as idle or allocated.
- `kubeflow-trainer`: Trainer and JobSet controllers available, five CRDs established, and the validating webhook answers a server-side dry run that stores nothing.

`ray` and `slurm` wait up to 15 minutes for the final check because their images are large; the others wait 3 minutes.

### Using them

- **Argo CD**: the generated `admin` password is never returned by Drover or written to its logs. A cluster administrator reads it from the cluster, then changes it and deletes the Secret:

  ```bash
  kubectl -n drover-argo-cd get secret argocd-initial-admin-secret -o jsonpath='{.data.password}' | base64 -d
  ```

  Dex and notifications are off. Create `Application` objects in `drover-argo-cd`.
- **Ray**: the dashboard and client ports have no login. Anyone who can reach them inside the cluster can run code, so do not expose them. The operator only watches `drover-ray`.
- **Slurm**: accounting is off, so `sacct` has no history. No SSH key is installed; use `kubectl -n drover-slurm exec deploy/slurm-login-main -it -- bash`. There is no shared home directory. The state volume is deleted only by a removal with `delete_data=true`.
- **Trainer**: this is not the full Kubeflow platform, and no training runtime is included. Create a `ClusterTrainingRuntime` or `TrainingRuntime` before a `TrainJob`.

These templates install no egress NetworkPolicy: workloads can reach the cluster and its networks like any other Pod. Drover's Secret proxy does not serve their namespaces.

### Removal

Before deleting anything, the worker checks for data:

- **User data stops a plain removal** with `application_data_present`; nothing has been deleted at that point. This covers any PersistentVolumeClaim in the dedicated namespace and custom resources that Helm, Drover or a controller did not create, such as an Argo CD `Application`, a `RayJob` or a `TrainJob`. Slurm always has its state volume, so its removal always needs confirmation.
- **To delete the data as well**, call `DELETE …/applications/{template_id}?delete_data=true`. A retry of that removal keeps the confirmation. To keep the application instead, repeat the original install request; it verifies the installation and returns to `READY`.
- Custom resources of the same kinds in other namespaces, and any `ClusterTrainingRuntime`, always stop the removal with `application_external_custom_resources`. Delete them and retry.

Not detected: other objects you put in the dedicated namespace (Deployments, ConfigMaps, Secrets, including Argo CD repository Secrets), changes to the installed `RayCluster` or Slurm resources, and work inside a running cluster such as queued Slurm jobs or Ray tasks. They are deleted with the namespace.

Custom resources are deleted first and their controllers finish the finalizers; only then are the charts and the dedicated namespace removed. Drover never edits finalizers. If a finalizer does not complete, removal fails with `application_removal_timeout` and can be retried. With `delete_data=true`, an Argo CD `Application` that has the `resources-finalizer.argocd.argoproj.io` finalizer also deletes the workloads it deployed; remove that finalizer first to keep them.

The Argo CD, Ray, Trainer and JobSet CRDs stay in the cluster. The Slurm CRDs are removed. `delete_data` does not change `github-actions` removal.

### Local evidence

On 2026-12-25 the worker code, in the Linux worker image, installed each template to `READY` and removed it again on a disposable single-node k3s v1.34.3 (arm64). Removal without `delete_data` was refused, with the application still running, for an Argo CD `Application`, a `RayJob` and the Slurm state volume; `delete_data=true` then removed them. The node had 4 GB, so the minimum-size check was bypassed for all but Argo CD, and Slurm ran without a separate agent. One of two Ray installs failed there because the overloaded Kubernetes API timed out; the other passed.

In an earlier run on 2026-12-24, before the removal and Argo CD health checks were extended, Argo CD, Ray and Slurm resumed after the worker was killed during a Helm upgrade, and a Ray task, `srun hostname` and a TrainJob completed.

Not verified: amd64, more than one node, non-default inputs beyond `helm template`, GPUs, the HTTP API against a live cluster, and an OpenStack cluster. Slurm operator 1.3 is tested upstream on Kubernetes 1.35–1.37 only.

## Extending the catalogue

Add a declarative manifest under `drover/templates/applications`: specify minimum capacity, K3s settings, a closed JSON Schema, explicit safe input bindings and chart order, version and OCI digest, health probes and removal order. Use a new template version if its behavior changes, retaining older definitions if they must remain retryable. Optional sections are `after` on a probe (check it right after that chart), `cleanup` (custom resources to delete before a chart is uninstalled; `guard` refuses instead of deleting, `builtin` names objects the application creates itself) and `health_timeout_seconds` (60–900).

Prefer an OCI chart pinned by manifest digest. If a project only publishes a Helm repository, use the direct `https://….tgz` URL with the chart `name` and the archive's SHA-256 as `digest`. The worker follows HTTPS redirects only, limits the archive to 32 MiB, and passes it to Helm only after the checksum matches; otherwise it fails with `chart_checksum_mismatch` or `chart_download_failed`.

Add code for any new allowed guest preparation or health probe types; tenant-provided repositories, values, commands and probes are not accepted. Migration `006_application_installations` adds the installation table and extends the operation-kind constraint. Apply it with `uv run drover-migrate --apply` before starting the new binaries; this image/API does not target a mixed-version deployment.
