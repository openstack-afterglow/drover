"""Reconcile an admitted application using the guest API and the Helm CLI."""

import asyncio
import base64
import ipaddress
import json
import time
from decimal import Decimal

import httpx

from drover.config import get_settings
from drover.crypto import decrypt_application_inputs
from drover.db import get_session_factory
from drover.models.orm import ApplicationInstallation, K3sCluster
from drover.services import execution_safety, kube, store
from drover.services.application_catalogue import catalogue
from drover.services.application_helm import Helm, HelmError
from drover.services.application_installations import set_progress

OWNER = "drover.openstack.org/application"
_DEFAULT_DENY = (
    "0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16", "172.16.0.0/12",
    "192.168.0.0/16", "198.18.0.0/15", "224.0.0.0/4", "240.0.0.0/4",
    "2001:db8::/32", "2002::/16",
)


class ApplicationError(RuntimeError):
    """Only constant codes may pass through this exception."""


def _network_policy(namespace, extra_deny, api_peers=()):
    denied = [ipaddress.ip_network(cidr, strict=False) for cidr in (*_DEFAULT_DENY, *extra_deny)]
    egress = [{
        "to": [{
            "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}},
            "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}},
        }],
        "ports": [{"protocol": protocol, "port": 53} for protocol in ("UDP", "TCP")],
    }]
    for cidr in ("0.0.0.0/0", "2000::/3"):
        block = ipaddress.ip_network(cidr)
        if not any(block.subnet_of(net) for net in denied if net.version == block.version):
            exceptions = [net for net in denied if net.version == block.version and net.subnet_of(block)]
            egress.append({"to": [{"ipBlock": {"cidr": cidr, "except": [str(n) for n in ipaddress.collapse_addresses(exceptions)]}}]})
    for address, port in sorted(set(api_peers)):
        ip = ipaddress.ip_address(address)
        egress.append({
            "to": [{"ipBlock": {"cidr": f"{ip}/{ip.max_prefixlen}"}}],
            "ports": [{"protocol": "TCP", "port": port}],
        })
    return {
        "apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
        "metadata": {"name": "drover-application-egress", "namespace": namespace},
        "spec": {"podSelector": {}, "policyTypes": ["Egress"], "egress": egress},
    }


def _condition(resource, name, *, current=False):
    status = resource.get("status", {})
    generation = resource["metadata"].get("generation") if current else None
    return any(c["type"] == name and c["status"] == "True" and (
        generation is None or c.get("observedGeneration", status.get("observedGeneration")) == generation
    ) for c in status.get("conditions", ()))


def _ready_pod(pod):
    return (not pod["metadata"].get("deletionTimestamp") and pod.get("status", {}).get("phase") == "Running"
            and _condition(pod, "Ready"))


def _namespaced(path, namespace):
    base, resource = path.rsplit("/", 1)
    return f"{base}/namespaces/{namespace}/{resource}" if namespace else path


def _memory_mib(quantity):
    for suffix, multiplier in {"Ki": 1 / 1024, "Mi": 1, "Gi": 1024, "Ti": 1024**2}.items():
        if quantity.endswith(suffix):
            return Decimal(quantity[:-2]) * Decimal(multiplier)
    return Decimal(quantity) / 1024**2


# How long one Kubernetes request may wait for an API server that does not answer.
API_OUTAGE_SECONDS = 300


class Guest:
    def __init__(self, client, url):
        self.client = client
        self.url = url.rstrip("/")

    async def request(self, method, path, *, accepted=(200,), **kwargs):
        # Every request here may be sent again: reads, server-side apply, dry runs, a namespace create that
        # accepts 409, and deletes bound to a UID. A small control plane can stop answering for minutes while
        # it pulls large images, which must not use up the job's attempts.
        deadline = time.monotonic() + API_OUTAGE_SECONDS
        while True:
            try:
                response = await self.client.request(method, self.url + path, **kwargs)
            except httpx.TransportError:
                response = None
            if response is not None and response.status_code in accepted:
                return response
            if response is not None and response.status_code not in (429, 502, 503, 504):
                raise ApplicationError("kubernetes_request_failed")
            if time.monotonic() >= deadline:
                raise ApplicationError("cluster_api_unreachable" if response is None else "kubernetes_request_failed")
            await execution_safety.ownership_checkpoint()
            await asyncio.sleep(5)

    async def get(self, path, *, missing=False, **kwargs):
        response = await self.request("GET", path, accepted=(200, 404) if missing else (200,), **kwargs)
        return None if response.status_code == 404 else response.json()

    async def namespace(self, name, owner, *, create):
        path = f"/api/v1/namespaces/{name}"
        ns = await self.get(path, missing=True)
        if ns is None and create:
            await self.request("POST", "/api/v1/namespaces", accepted=(201, 409), json={
                "apiVersion": "v1", "kind": "Namespace", "metadata": {"name": name, "labels": {OWNER: owner}},
            })
            ns = await self.get(path)
        if ns is not None and ns["metadata"].get("labels", {}).get(OWNER) != owner:
            raise ApplicationError("namespace_conflict")
        if ns is not None and ns["metadata"].get("deletionTimestamp") and create:
            raise ApplicationError("namespace_terminating")
        return ns

    async def apply(self, path, resource):
        # No client-side last-applied annotation (which would duplicate Secret data).
        await self.request("PATCH", path, accepted=(200, 201), params={"fieldManager": "drover-applications"},
                           content=json.dumps(resource), headers={"Content-Type": "application/apply-patch+yaml"})

    async def delete(self, path, uid, *, foreground=False):
        options = {"preconditions": {"uid": uid}}
        if foreground:
            options["propagationPolicy"] = "Foreground"
        await self.request("DELETE", path, accepted=(200, 202, 404), json=options)

    async def verify_size(self, minimum):
        await self.request("GET", "/readyz")
        nodes = (await self.get("/api/v1/nodes"))["items"]
        counts = {"server": 0, "agent": 0}
        for node in nodes:
            if node["spec"].get("unschedulable") or not _condition(node, "Ready"):
                continue
            labels = node["metadata"]["labels"]
            role = "server" if any(f"node-role.kubernetes.io/{key}" in labels for key in ("control-plane", "master")) else "agent"
            capacity = node["status"]["capacity"]
            cpu = capacity["cpu"]
            cores = Decimal(cpu[:-1]) / 1000 if cpu.endswith("m") else Decimal(cpu)
            if cores >= minimum[role + "_cpu"] and _memory_mib(capacity["memory"]) >= minimum[role + "_memory_mib"]:
                counts[role] += 1
        if any(counts[role] < minimum[role + "s"] for role in counts):
            raise ApplicationError("application_minimum_capacity")

    async def api_peers(self):
        service = await self.get("/api/v1/namespaces/default/services/kubernetes")
        endpoints = await self.get("/api/v1/namespaces/default/endpoints/kubernetes")
        spec = service["spec"]
        peers = [(ip, p["port"]) for ip in (spec.get("clusterIPs") or [spec["clusterIP"]]) for p in spec["ports"]]
        # kube-router can evaluate egress after DNAT; include the real endpoint IPs and ports.
        targets = [(a["ip"], p["port"]) for subset in endpoints.get("subsets", [])
                   for a in subset.get("addresses", []) for p in subset.get("ports", [])]
        if not targets:
            raise ApplicationError("kubernetes_api_endpoints_missing")
        return peers + targets

    async def check(self, probe):
        kind = probe["type"]
        if kind == "deployment":
            item = await self.get(f"/apis/apps/v1/namespaces/{probe['namespace']}/deployments/{probe['name']}", missing=True)
            return bool(item and _condition(item, "Available") and
                        item["status"].get("observedGeneration", 0) >= item["metadata"]["generation"])
        if kind == "statefulset":
            item = await self.get(f"/apis/apps/v1/namespaces/{probe['namespace']}/statefulsets/{probe['name']}", missing=True)
            if not item or item["metadata"].get("deletionTimestamp"):
                return False
            status = item.get("status", {})
            return (status.get("observedGeneration") == item["metadata"]["generation"]
                    and status.get("readyReplicas", 0) >= item["spec"].get("replicas", 1) > 0
                    and status.get("currentRevision") == status.get("updateRevision"))
        if kind == "crd":
            item = await self.get(f"/apis/apiextensions.k8s.io/v1/customresourcedefinitions/{probe['name']}", missing=True)
            return bool(item and _condition(item, "Established"))
        if kind == "listener":
            return any(map(_ready_pod, await self.pods(probe["namespace"], probe["selector"])))
        if kind in {"condition", "ray_cluster", "slurm_nodes"}:
            path = _namespaced(probe["path"], probe.get("namespace"))
            item = await self.get(f"{path}/{probe['name']}", missing=True)
            if not item or item["metadata"].get("deletionTimestamp"):
                return False
            if kind == "condition":
                return _condition(item, probe["condition"], current=True)
            status = item.get("status", {})
            if status.get("observedGeneration") != item["metadata"]["generation"]:
                return False
            if kind == "slurm_nodes":
                desired = item["spec"].get("replicas", 1)
                return (desired > 0 and min(status.get("readyReplicas", 0), status.get("updatedReplicas", 0),
                           status.get("slurmIdle", 0) + status.get("slurmAllocated", 0)) >= desired)
            # Provisioned is sticky in KubeRay; require live head and worker readiness as well.
            desired = sum(group.get("replicas", 1) for group in item["spec"].get("workerGroupSpecs", []))
            if not (_condition(item, "RayClusterProvisioned") and _condition(item, "HeadPodReady")
                    and status.get("availableWorkerReplicas", 0) >= desired):
                return False
            pods = await self.pods(probe["namespace"], f"ray.io/cluster={probe['name']}")
            uid = item["metadata"]["uid"]
            roles = [p["metadata"].get("labels", {}).get("ray.io/node-type") for p in pods if _ready_pod(p)
                     and any(ref["uid"] == uid for ref in p["metadata"].get("ownerReferences", []))]
            return roles.count("head") == 1 and roles.count("worker") >= desired
        if kind == "argocd_reconcile":
            # An Application naming a missing project makes the controller report a status without any
            # repository access or deployment. The object is removed as soon as the controller answers.
            path = f"/apis/argoproj.io/v1alpha1/namespaces/{probe['namespace']}/applications/drover-health-check"
            await self.apply(path, {
                "apiVersion": "argoproj.io/v1alpha1", "kind": "Application",
                "metadata": {"name": "drover-health-check", "namespace": probe["namespace"], "labels": {OWNER: "health-check"}},
                "spec": {
                    "project": "drover-health-check-missing",
                    "source": {"repoURL": "https://example.invalid/none.git", "path": "."},
                    "destination": {"server": "https://kubernetes.default.svc", "namespace": probe["namespace"]},
                },
            })
            item = await self.get(path, missing=True)
            if not item or not any(c["type"] == "InvalidSpecError" for c in item.get("status", {}).get("conditions", ())):
                return False
            await self.delete(path, item["metadata"]["uid"])
            return True
        if kind == "admission":
            # A fail-closed server-side dry run exercises the API server -> webhook TLS path.
            path = _namespaced(probe["path"], probe.get("namespace"))
            response = await self.request("POST", path, accepted=(201, 400, 403, 404, 422, 500, 503),
                                          params={"dryRun": "All"}, json=probe["object"])
            if webhook := probe.get("denied_by"):
                # A schema error or a failed webhook call is not evidence of reachability.
                return response.status_code in (400, 403, 422) and response.json().get("message", "").startswith(
                    f'admission webhook "{webhook}" denied the request: '
                )
            return response.status_code == 201
        raise ApplicationError("unsupported_application_probe")

    async def pods(self, namespace, selector):
        return (await self.get(f"/api/v1/namespaces/{namespace}/pods", params={"labelSelector": selector}))["items"]

    async def check_removal(self, template, *, delete_data):
        """Refuse before anything is deleted: foreign resources always, user data unless confirmed."""
        namespaces = {chart["namespace"] for chart in template["charts"]}
        data = False
        for rule in template["cleanup"]:
            for item in (await self.get(rule["path"], missing=True) or {"items": []})["items"]:
                meta = item["metadata"]
                if meta.get("namespace") not in namespaces:
                    raise ApplicationError("application_external_custom_resources")
                # Not user data: Helm's and Drover's own objects, controller children and built-in defaults.
                data = data or not (
                    meta.get("deletionTimestamp") or meta.get("ownerReferences") or OWNER in meta.get("labels", {})
                    or "meta.helm.sh/release-name" in meta.get("annotations", {})
                    or meta["name"] in rule.get("builtin", ())
                )
        for namespace in sorted(namespaces):
            claims = await self.get(f"/api/v1/namespaces/{namespace}/persistentvolumeclaims")
            data = data or bool(claims["items"])
        if data and not delete_data:
            raise ApplicationError("application_data_present")

    async def clear_resources(self, rule, *, timeout=180):
        path = rule["path"]  # list across namespaces so foreign CRs cannot be silently orphaned
        namespace = rule.get("namespace")
        try:
            async with asyncio.timeout(timeout):
                requested = set()
                while True:
                    items = await self.get(path, missing=True)
                    if not items or not items["items"]:
                        return
                    for item in items["items"]:
                        meta = item["metadata"]
                        if meta.get("namespace") != namespace or rule.get("guard"):
                            raise ApplicationError("application_external_custom_resources")
                    for item in items["items"]:
                        meta = item["metadata"]
                        if meta["uid"] not in requested and not meta.get("deletionTimestamp"):
                            await self.delete(f"{_namespaced(path, namespace)}/{meta['name']}", meta["uid"], foreground=True)
                            requested.add(meta["uid"])
                    await asyncio.sleep(3)
        except TimeoutError:
            raise ApplicationError("application_removal_timeout") from None

    async def verify(self, probes, timeout=180):
        try:
            async with asyncio.timeout(timeout):
                while True:
                    await execution_safety.ownership_checkpoint()
                    if all([await self.check(probe) for probe in probes]):
                        return
                    await asyncio.sleep(3)
        except TimeoutError:
            raise ApplicationError("application_health_timeout") from None


async def _prepare_github_actions(row, template, guest, inputs):
    """Apply egress policies and the App Secret; removes write-only values from inputs."""
    controller, runners = template["charts"]
    extra = get_settings().drover_application_egress_deny_cidrs
    policies = [
        _network_policy(runners["namespace"], extra),
        _network_policy(controller["namespace"], extra, await guest.api_peers()),
    ]
    for policy in policies:
        namespace = policy["metadata"]["namespace"]
        await guest.namespace(namespace, row.id, create=True)
        path = f"/apis/networking.k8s.io/v1/namespaces/{namespace}/networkpolicies/{policy['metadata']['name']}"
        await guest.apply(path, policy)
    name = runners["defaults"]["githubConfigSecret"]
    namespace = runners["namespace"]
    # Mapped write-only inputs are rejected by the catalogue loader. Only this request receives them.
    await guest.apply(f"/api/v1/namespaces/{namespace}/secrets/{name}", {
        "apiVersion": "v1", "kind": "Secret", "metadata": {"name": name, "namespace": namespace},
        "type": "Opaque", "data": {k: base64.b64encode(inputs.pop(k).encode()).decode() for k in tuple(inputs)
                                   if template["input_schema"]["properties"][k].get("writeOnly")},
    })


async def _install(row, template, guest, helm, progress):
    await progress("INSTALLING", "preflight")
    await guest.verify_size(template["minimum"])
    inputs = json.loads(decrypt_application_inputs(row.sealed_inputs))
    charts = template["charts"]
    await progress("INSTALLING", "prepare_guest")
    arc = template["id"] == "github-actions"
    if arc:
        await _prepare_github_actions(row, template, guest, inputs)
    else:
        for namespace in dict.fromkeys(chart["namespace"] for chart in charts):
            await guest.namespace(namespace, row.id, create=True)
    checks = template["health"]
    if arc:
        selector = ",actions.github.com/scale-set-name=" + inputs["scale_set_name"]
        checks = [p | {"selector": p["selector"] + selector} if p["type"] == "listener" else p for p in checks]
    for chart in charts:
        await progress("INSTALLING", chart["id"])
        await helm.ensure(chart, inputs)
        # The ARC runner chart needs the CRDs that the controller chart installs.
        after = [p for p in checks if p["type"] == "crd"] if arc and chart is charts[0] else [
            p for p in checks if p.get("after") == chart["id"]]
        if after:
            await guest.verify(after)
    await progress("VERIFYING", "health_checks")
    await guest.verify(checks, template.get("health_timeout_seconds", 180))


async def _remove(row, template, guest, helm, progress, *, delete_data=False):
    charts = {chart["id"]: chart for chart in template["charts"]}
    namespaces = {chart["namespace"]: await guest.namespace(chart["namespace"], row.id, create=False)
                  for chart in charts.values()}
    if template.get("cleanup"):
        await progress("REMOVING", "check_user_data")
        await guest.check_removal(template, delete_data=delete_data)
    for chart_id in template["removal_order"]:
        chart = charts[chart_id]
        if namespaces[chart["namespace"]] is not None:
            await progress("REMOVING", chart_id)
            for rule in template.get("cleanup", []):
                if rule["before"] == chart_id:
                    if "namespace" in rule and namespaces[rule["namespace"]] is None:
                        rule = rule | {"guard": True}
                    await guest.clear_resources(rule)
            await helm.remove(chart)
    await progress("REMOVING", "remove_namespaces")
    for name, resource in namespaces.items():
        if resource is not None:
            await guest.delete(f"/api/v1/namespaces/{name}", resource["metadata"]["uid"])
    try:
        async with asyncio.timeout(180):
            while any([await guest.namespace(name, row.id, create=False) for name in namespaces]):
                await asyncio.sleep(3)
    except TimeoutError:
        raise ApplicationError("application_removal_timeout") from None


async def execute(cluster_id, project_id, row_id, operation_id, *, delete_data=False):
    try:
        factory = get_session_factory()
        async with factory() as session:
            cluster = await session.get(K3sCluster, cluster_id)
            row = await session.get(ApplicationInstallation, row_id)
        if cluster is None or cluster.project_id != project_id or cluster.deleted_at is not None or cluster.status != "ACTIVE":
            raise ApplicationError("cluster_not_active")
        if row is None or row.cluster_id != cluster_id or row.operation_id != operation_id:
            raise ApplicationError("application_job_mismatch")
        template = catalogue().get(row.template_id)
        if not template or template["version"] != row.template_version:
            raise ApplicationError("application_version_unavailable")
        config = await store.get_kubeconfig(project_id, cluster_id)
        if not config:
            raise ApplicationError("kubeconfig_unavailable")
        cert, key, endpoint = kube._parse_kubeconfig(config)
        ssl = kube._verified_server_context(config, cert, key, endpoint)

        async def progress(state, step):
            await set_progress(row_id, operation_id, state, step)

        async with httpx.AsyncClient(verify=ssl, timeout=15.0, trust_env=False) as client:
            execution_safety.protect_httpx_client(client)
            with Helm(config) as helm:
                guest = Guest(client, endpoint)
                if row.action == "remove":
                    await _remove(row, template, guest, helm, progress, delete_data=delete_data)
                else:
                    await _install(row, template, guest, helm, progress)
    except (ApplicationError, execution_safety.OwnershipLost):
        raise
    except HelmError as exc:
        raise ApplicationError(str(exc)) from None
    except Exception:
        # Never forward Kubernetes bodies, subprocess output, paths, or decryption diagnostics.
        raise ApplicationError("application_execution_failed") from None
