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
| `DELETE /v1/clusters/{cluster_id}/applications/{template_id}` | None | `202` installation status |

A manifest exposes `id`, `version`, `title_key`, `description_key`, `minimum`, `k3s`, `input_schema`, ordered `charts`, `health`, and `removal_order`. Installation status exposes `id`, `cluster_id`, `template_id`, `template_version`, `state`, `action` (`install` or `remove`), `step`, nullable `error_code`, `operation_id`, `created_at`, `updated_at`, and nullable `finished_at`. Inputs are not echoed. `operation_id` links to the existing operation and event routes. A repeated install with the same normalized inputs returns the existing installation; different inputs conflict until removal. Repeated retry/removal while that action is pending does not queue another action. Removal refuses a running install; retry a failed action or remove a failed install. `422` means invalid input, `409` means incompatible state or different inputs.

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

## Extending the catalogue

Add a declarative manifest under `drover/templates/applications`: specify minimum capacity, K3s settings, a closed JSON Schema, explicit safe input bindings and chart order, version and OCI digest, health probes and removal order. Use a new template version if its behavior changes, retaining older definitions if they must remain retryable. Add code for any new allowed guest preparation or health probe types; tenant-provided repositories, values, commands and probes are not accepted. Migration `006_application_installations` adds the installation table and extends the operation-kind constraint. Apply it with `uv run drover-migrate --apply` before starting the new binaries; this image/API does not target a mixed-version deployment.
