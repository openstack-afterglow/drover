"""Reconcile an admitted application using the guest API and the Helm CLI."""

import asyncio
import base64
import ipaddress
import json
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


def _condition(resource, name):
    return any(c["type"] == name and c["status"] == "True" for c in resource.get("status", {}).get("conditions", ()))


def _memory_mib(quantity):
    for suffix, multiplier in {"Ki": 1 / 1024, "Mi": 1, "Gi": 1024, "Ti": 1024**2}.items():
        if quantity.endswith(suffix):
            return Decimal(quantity[:-2]) * Decimal(multiplier)
    return Decimal(quantity) / 1024**2


class Guest:
    def __init__(self, client, url):
        self.client = client
        self.url = url.rstrip("/")

    async def request(self, method, path, *, accepted=(200,), **kwargs):
        response = await self.client.request(method, self.url + path, **kwargs)
        if response.status_code not in accepted:
            raise ApplicationError("kubernetes_request_failed")
        return response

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

    async def delete(self, path, uid=None):
        await self.request("DELETE", path, accepted=(200, 202, 404), **(
            {"json": {"preconditions": {"uid": uid}}} if uid else {}
        ))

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
        if kind == "crd":
            item = await self.get(f"/apis/apiextensions.k8s.io/v1/customresourcedefinitions/{probe['name']}", missing=True)
            return bool(item and _condition(item, "Established"))
        if kind == "listener":
            items = await self.get(f"/api/v1/namespaces/{probe['namespace']}/pods", params={"labelSelector": probe["selector"]})
            return any(not p["metadata"].get("deletionTimestamp") and p["status"].get("phase") == "Running"
                       and _condition(p, "Ready") for p in items["items"])
        raise ApplicationError("unsupported_application_probe")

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


async def _install(row, template, guest, helm, progress):
    await progress("INSTALLING", "preflight")
    await guest.verify_size(template["minimum"])
    inputs = json.loads(decrypt_application_inputs(row.sealed_inputs))
    charts = template["charts"]
    if template["id"] != "github-actions":
        raise ApplicationError("unsupported_application_template")
    controller, runners = charts
    extra = get_settings().drover_application_egress_deny_cidrs
    policies = [
        _network_policy(runners["namespace"], extra),
        _network_policy(controller["namespace"], extra, await guest.api_peers()),
    ]
    await progress("INSTALLING", "prepare_guest")
    for policy in policies:
        namespace = policy["metadata"]["namespace"]
        await guest.namespace(namespace, row.id, create=True)
        path = f"/apis/networking.k8s.io/v1/namespaces/{namespace}/networkpolicies/{policy['metadata']['name']}"
        await guest.apply(path, policy)
    name = runners["defaults"]["githubConfigSecret"]
    namespace = runners["namespace"]
    # Mapped write-only inputs are rejected by the catalogue loader. Only this request receives them.
    secret = {"apiVersion": "v1", "kind": "Secret", "metadata": {"name": name, "namespace": namespace},
              "type": "Opaque", "data": {k: base64.b64encode(inputs.pop(k).encode()).decode() for k in tuple(inputs)
                                              if template["input_schema"]["properties"][k].get("writeOnly")}}
    await guest.apply(f"/api/v1/namespaces/{namespace}/secrets/{name}", secret)
    del secret
    checks = template["health"]
    for chart in charts:
        await progress("INSTALLING", chart["id"])
        await helm.ensure(chart, inputs)
        if chart is controller:
            await guest.verify([p for p in checks if p["type"] == "crd"])
    await progress("VERIFYING", "health_checks")
    listener_selector = ",actions.github.com/scale-set-name=" + inputs["scale_set_name"]
    await guest.verify([p | {"selector": p["selector"] + listener_selector} if p["type"] == "listener" else p
                        for p in checks])


async def _remove(row, template, guest, helm, progress):
    charts = {chart["id"]: chart for chart in template["charts"]}
    namespaces = {chart["namespace"]: await guest.namespace(chart["namespace"], row.id, create=False)
                  for chart in charts.values()}
    for chart_id in template["removal_order"]:
        chart = charts[chart_id]
        if namespaces[chart["namespace"]] is not None:
            await progress("REMOVING", chart_id)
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


async def execute(cluster_id, project_id, row_id, operation_id):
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
                run = _remove if row.action == "remove" else _install
                await run(row, template, Guest(client, endpoint), helm, progress)
    except (ApplicationError, execution_safety.OwnershipLost):
        raise
    except HelmError as exc:
        raise ApplicationError(str(exc)) from None
    except Exception:
        # Never forward Kubernetes bodies, subprocess output, paths, or decryption diagnostics.
        raise ApplicationError("application_execution_failed") from None
