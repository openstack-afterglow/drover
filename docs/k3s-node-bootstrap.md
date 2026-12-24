# K3s node bootstrap and VM image preparation

## Ubuntu package maintenance

Ubuntu primary/HA servers and agents now skip APT entirely when `curl` and `jq` are already on `PATH`. Ubuntu servers using `barbican_kms` also require `podman` and `file` before attempting to start the KMS socket. The other in-tree plugins do not add guest APT prerequisites. The separate GPU runtime setup still checks the preinstalled NVIDIA driver/runtime and manages its own packages when needed. Fedora CoreOS (FCOS) still uses its image-provided tools and Ignition, not APT.

Previously, cloud-init used `package_update: true` and a `packages` list, **not** `package_upgrade: true`. That refreshed APT indexes and requested installation of all listed packages, even when present. APT could upgrade those packages or their dependencies, including security fixes when those were the candidates. The new fast path no longer gets those incidental upgrades. **Patch the Ubuntu base images before making them selectable**: apply current Ubuntu security updates (including for these tools and their dependencies), keep images on a supported release, and rebuild/replace them as fixes land. Keep the image's normal security update policy for running VMs (for example, unattended security updates) enabled and independently verified. Bootstrap does not disable that policy or replace it. Do not rely on bootstrap APT for a security baseline.

If commands are missing, bootstrap requests only those command packages (APT can still resolve dependencies). It makes at most two attempts, with a 45 s refresh timeout, a 90 s install timeout, and a 2 s pause before retrying. If required commands are still missing, the Ubuntu server stops and sends a [failure report](#server-failure-reports), which works even without curl or jq; the missing names are only in the guest's cloud-init log. Agents have no callback identity; they log the missing names and fail their existing systemd join attempt.

## Optional verified K3s cache (Ubuntu and FCOS)

1. Start from a patched, supported generic cloud image. In an image build environment, pick the **exact K3s release tag** that will be requested, such as `vX.Y.Z+k3sN`, and the image architecture. From that release's official `https://github.com/k3s-io/k3s/releases/download/<tag>/` directory, download the assets below and its corresponding `sha256sum-<arch>.txt` over HTTPS. Verify both assets against their exact entries with `sha256sum -c` before including them in the image.

   | Guest architecture | Binary asset | Image archive asset |
   | --- | --- | --- |
   | x86_64 | `k3s` | `k3s-airgap-images-amd64.tar.zst` |
   | aarch64 | `k3s-arm64` | `k3s-airgap-images-arm64.tar.zst` |

2. Place the two assets, with their original basenames, in `/opt/k3s-cache/<tag>/` owned by root and not writable by other users. For example, the archive for an amd64 image goes at `/opt/k3s-cache/<tag>/k3s-airgap-images-amd64.tar.zst`. They are inert files: do **not** preinstall the binary to the runtime binary directory, pre-stage archives in `/var/lib/rancher/k3s/agent/images/`, run the installer, or start K3s in the build image.
3. Generalize the image using the distro's supported cloud-image cleanup process. Do not bake a populated machine ID (including any separate D-Bus machine ID), SSH host or user keys, kubeconfigs, tokens, cloud credentials, K3s PKI, or a Kubernetes datastore. Leave `/etc/rancher/k3s` and `/var/lib/rancher/k3s` without cluster state. Clear cached cloud-init instance data and preserve fresh first-boot cloud-init/Ignition behavior, including regeneration of per-instance identity and keys. Apply the procedure to any distinct server and agent images.

On first boot Drover selects the pair for the requested tag and guest architecture, fetches the release's upstream checksum list, and verifies **both** files before staging either. The checked binary goes in the installer's binary directory and the archive goes in the K3s agent images directory; the usual upstream installer still configures and starts the service. Missing files, an unsupported cache architecture/tag, an unavailable checksum list, or a mismatching checksum leave the cache unused. The normal installer then downloads/verifies the binary as before (or reuses an already installed binary only if it verifies), and K3s pulls its images normally. This is a download cache, not offline bootstrap: guests still need the installer, upstream checksums, and any images not in the archive. No cache is required.

## Waiting for the primary network

`pin-primary-network.sh` polls the metadata service every second for up to 180 s in total, trying every physical NIC in each round, and continues at the first valid answer. It then waits for the primary NIC's IPv4 address for the rest of that budget, but at least 60 s. The step therefore ends after about 3 minutes, or about 4 if metadata only answers at the end. The checks on the network ID, link, MAC, interface and address are unchanged. A guest without any metadata service now reaches the single-IPv4 fallback after 180 s instead of about 30 s.

Agents use the same script. Their join unit allows 35 minutes per attempt and restarts 120 s after a failure, so a failed pin is retried about every 5 minutes, and a stored pin is reused.

## Server failure reports

Every server step below that fails runs `/opt/k3s/report-bootstrap-failure.sh STEP`. Drover encodes the request bodies as JSON when it renders the user data, because Fedora CoreOS has no Python and an Ubuntu preflight failure can leave no curl. The script sends the body on standard input with curl, or with Python when curl is missing, so the token is not in process arguments or logs. The error is one of these fixed texts; details stay in the guest logs.

| Step | Error sent to Drover | OS |
|---|---|---|
| `required_commands` | required bootstrap commands unavailable after APT retry | Ubuntu |
| `network_pin` | primary network pin missing (server VM network not ready or not identifiable) | both |
| `kms_socket` | KMS socket not ready after 120s | Ubuntu |
| `k3s_install` | k3s installation failed | both |
| `kubeconfig` | kubeconfig not found after 10min | both |
| `apiserver` | kube-apiserver not ready after 10min | both |
| `restart_loop` | k3s restart loop detected | both |
| `node_token` | k3s node-token not found after 5min | both |

With curl, each attempt has a 5 s connect and a 15 s total limit. The script retries for about 5 minutes with pauses growing from 2 s to 30 s, but only when the request cannot have been processed: no connection was made, or the answer was 408, 425, 429 or 503. It stops at any other answer, and also when a sent request gets no answer. This is deliberate. [`k3s_callback`](../drover/api/callback.py) consumes the one-time token before it handles the report, and for an unknown token [`fail_waiting_callback_operations`](../drover/services/operations.py) fails **every** operation that waits for a callback, in all projects. Repeating a processed report would fail other users' cluster creations. If the only answer is lost, the cluster still waits for the 30 minute timeout.

On Fedora CoreOS the K3s install is limited to 15 minutes, as before, but the limit now belongs to the install script so that a hung install is reported. The unit limit is 26 minutes to leave room for the network wait and the report. After an answered report, `/opt/k3s/bootstrap-failure-reported` stops the install unit from running again on reboot. Ubuntu has no limit on the install itself: an installer that hangs, instead of failing, is only caught by the 30 minute timeout.

## Callback and readiness scope

Primary and HA server callbacks check for kubeconfig and authenticated `/livez` once per second between attempts, with a 600 s budget each, and poll for the node token with a 300 s budget. If the node token is still missing then, the server reports that failure, because the API rejects a success callback without it. Callback authentication and agent join polling are unchanged.

`ACTIVE` does **not** promise that the requested agents have joined. [`provision_agents`](../drover/services/provisioner.py) marks it after recording the Nova VM results, even on partial agent creation failure; the zero-agent path marks it immediately. [`jobs._complete`](../drover/services/jobs.py) can then mark the create operation `SUCCEEDED` without querying Kubernetes Nodes. [`reconciliation._observe_agent_join`](../drover/services/reconciliation.py) observes join readiness asynchronously; it is not a gate for the original transition. A future readiness gate should persist expected agent identities and a deadline, then use an idempotent, retryable worker stage to match those identities to Kubernetes Nodes with `Ready=True` before finalizing. It should distinguish delayed/unobservable results from explicit provisioning failure, expose timeout/partial failure, and respect cancellation and deletion; it should not hold the server callback or recreate VMs on retries. This change does not alter readiness semantics.
