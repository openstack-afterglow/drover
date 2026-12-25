"""Argo CD, Ray, Slurm and Trainer templates: values, archive pins, health and removal order."""

import hashlib
import json
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from drover.services import application_catalogue as catalog
from drover.services import application_helm as helm_module
from drover.services import application_installations as installs
from drover.services import application_worker as worker

NEW = ("argo-cd", "kubeflow-trainer", "ray", "slurm")
CATALOGUE = catalog.catalogue()


def chart(template_id, chart_id):
    return next(c for c in CATALOGUE[template_id]["charts"] if c["id"] == chart_id)


def leaves(value, path=()):
    if isinstance(value, dict):
        for key, item in value.items():
            yield from leaves(item, (*path, key))
    else:
        yield path, value


def guest_for(handler):
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return worker.Guest(client, "https://guest")


# Catalogue and values


def test_catalogue_contains_the_templates_and_keeps_github_actions_first_and_unchanged():
    assert list(CATALOGUE) == ["github-actions", *NEW]
    assert CATALOGUE["github-actions"]["version"] == "1.0.0"
    assert [c["version"] for c in CATALOGUE["github-actions"]["charts"]] == ["0.15.1", "0.15.1"]


@pytest.mark.parametrize("template_id", NEW)
def test_new_templates_have_safe_defaults(template_id):
    template = CATALOGUE[template_id]
    inputs = catalog.validate_inputs(template, {})  # every input has a default
    for item in template["charts"]:
        for path, value in leaves(helm_module.chart_values(item, inputs)):
            assert value not in ("LoadBalancer", "NodePort"), path
            assert not (path[-2:] == ("ingress", "enabled") and value), path
        assert item["namespace"] in catalog.reserved_namespaces()  # hidden from Drover's Secret proxy
    with pytest.raises(ValueError, match="^invalid_application_inputs$"):
        catalog.validate_inputs(template, {"values": {}})


@pytest.mark.parametrize("template_id,wrong", [
    ("argo-cd", {"server_replicas": 3}), ("argo-cd", {"server_replicas": 0}),
    ("ray", {"worker_replicas": 3}), ("ray", {"worker_memory": "64Gi"}),
    ("slurm", {"worker_replicas": 0}), ("slurm", {"worker_cpu": 3}), ("slurm", {"worker_memory": "1"}),
])
def test_inputs_are_bounded(template_id, wrong):
    with pytest.raises(ValueError, match="^invalid_application_inputs$"):
        catalog.validate_inputs(CATALOGUE[template_id], wrong)


def test_values_rendering_maps_worker_sizes_to_requests_and_limits():
    ray = helm_module.chart_values(chart("ray", "ray-cluster"), catalog.validate_inputs(
        CATALOGUE["ray"], {"worker_replicas": 2, "worker_memory": "2Gi"}))
    assert ray["worker"]["replicas"] == 2
    assert ray["worker"]["resources"] == {"requests": {"cpu": 1, "memory": "2Gi"}, "limits": {"cpu": 1, "memory": "2Gi"}}
    slurm = helm_module.chart_values(chart("slurm", "slurm"), catalog.validate_inputs(
        CATALOGUE["slurm"], {"worker_replicas": 2, "worker_cpu": 2, "worker_memory": "4Gi"}))
    nodes = slurm["nodesets"]["cpu"]
    size = {"cpu": 2, "memory": "4Gi"}
    assert nodes["replicas"] == 2 and nodes["slurmd"]["resources"] == {"requests": size, "limits": size}
    assert slurm["accounting"] == {"enabled": False}
    argo = helm_module.chart_values(chart("argo-cd", "argo-cd"), {"server_replicas": 2})
    assert argo["server"]["replicas"] == 2
    # The shared catalogue must not be mutated by rendering.
    assert "replicas" not in chart("argo-cd", "argo-cd")["defaults"]["server"]


@pytest.mark.parametrize("change", [
    {"source": "http://example.org/ray-cluster.tgz"},
    {"source": "https://user@example.org/ray-cluster.tgz"},
    {"source": "https://example.org/ray-cluster"},
    {"digest": "sha256:abc"}, {"digest": ""}, {"version": "latest"}, {"name": "../escape"},
])
def test_https_archives_require_https_and_sha256(change):
    manifest = deepcopy(CATALOGUE["ray"])
    manifest["charts"][1] |= change
    with pytest.raises(ValueError, match="SHA-256"):
        catalog.validate_manifest(manifest)


@pytest.mark.parametrize("section,change", [
    ("health", {"type": "exec"}), ("health", {"namespace": "kube-system"}), ("health", {"after": "missing"}),
    ("cleanup", {"path": "/api/v1/secrets"}), ("cleanup", {"before": "missing"}), ("cleanup", {"namespace": "default"}),
])
def test_manifest_rejects_unknown_probes_and_cleanup(section, change):
    manifest = deepcopy(CATALOGUE["ray"])
    manifest[section][0] |= change
    with pytest.raises(ValueError, match="Invalid"):
        catalog.validate_manifest(manifest)


def test_manifest_rejects_unbounded_health_timeout():
    with pytest.raises(ValueError, match="timeout"):
        catalog.validate_manifest(CATALOGUE["ray"] | {"health_timeout_seconds": 3600})


def test_new_failure_codes_are_reported_to_the_user():
    assert {"chart_checksum_mismatch", "chart_download_failed"} | installs.REFUSED_REMOVAL <= installs.SAFE_ERRORS


# HTTPS archives


@pytest.fixture
def serve(monkeypatch):
    real = httpx.AsyncClient

    def start(handler):
        monkeypatch.setattr(helm_module.httpx, "AsyncClient",
                            lambda **kw: real(transport=httpx.MockTransport(handler), **kw))
    return start


async def test_archive_checksum_is_verified(serve, tmp_path):
    serve(lambda request: httpx.Response(200, content=b"chart"))
    good = "sha256:" + hashlib.sha256(b"chart").hexdigest()
    await helm_module.download_chart("https://charts.example/a.tgz", good, tmp_path / "good")
    assert (tmp_path / "good").read_bytes() == b"chart"
    with pytest.raises(helm_module.HelmError, match="^chart_checksum_mismatch$"):
        await helm_module.download_chart("https://charts.example/a.tgz", "sha256:" + "0" * 64, tmp_path / "bad")


async def test_archive_follows_https_redirects_only(serve, tmp_path):
    target = {"url": "https://cdn.example/a.tgz"}
    asked = []

    def handler(request):
        asked.append(str(request.url))
        if request.url.host == "charts.example":
            return httpx.Response(302, headers={"location": target["url"]})
        return httpx.Response(200, content=b"chart")

    serve(handler)
    digest = "sha256:" + hashlib.sha256(b"chart").hexdigest()
    await helm_module.download_chart("https://charts.example/a.tgz", digest, tmp_path / "a")
    target["url"] = "http://cdn.example/a.tgz"
    with pytest.raises(helm_module.HelmError, match="^chart_download_failed$"):
        await helm_module.download_chart("https://charts.example/a.tgz", digest, tmp_path / "b")
    assert asked[-1] == "https://charts.example/a.tgz"  # the plain HTTP target was never contacted


async def test_checksum_mismatch_stops_before_helm_reads_the_chart(serve):
    serve(lambda request: httpx.Response(200, content=b"tampered"))
    with helm_module.Helm("config") as helm:
        helm.release = AsyncMock(return_value=None)
        helm.run = AsyncMock()
        with pytest.raises(helm_module.HelmError, match="^chart_checksum_mismatch$"):
            await helm.ensure(chart("ray", "ray-cluster"), catalog.validate_inputs(CATALOGUE["ray"], {}))
        helm.run.assert_not_awaited()


async def test_resume_skips_deployed_archive_release_without_download(serve):
    def refuse(request):
        raise AssertionError("no download expected")

    serve(refuse)
    with helm_module.Helm("config") as helm:
        helm.release = AsyncMock(return_value={"chart": "ray-cluster-1.8.0", "status": "deployed"})
        helm.run = AsyncMock()
        await helm.ensure(chart("ray", "ray-cluster"), {})
        helm.run.assert_not_awaited()


# Health


def ray_objects():
    cluster = {
        "metadata": {"name": "ray-cluster", "uid": "u", "generation": 2},
        "spec": {"workerGroupSpecs": [{"replicas": 1}]},
        "status": {"observedGeneration": 2, "availableWorkerReplicas": 1, "conditions": [
            {"type": "RayClusterProvisioned", "status": "True"}, {"type": "HeadPodReady", "status": "True"}]},
    }
    pods = [{
        "metadata": {"labels": {"ray.io/node-type": role}, "ownerReferences": [{"uid": "u"}]},
        "status": {"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}]},
    } for role in ("head", "worker")]
    return cluster, pods


def stale(c, p):
    c["metadata"]["generation"] = 3


def deleting(c, p):
    c["metadata"]["deletionTimestamp"] = "now"


def no_worker(c, p):
    p.pop()


def foreign_worker(c, p):
    p[1]["metadata"]["ownerReferences"] = [{"uid": "older-cluster"}]


def head_not_ready(c, p):
    p[0]["status"]["conditions"][0]["status"] = "False"


@pytest.mark.parametrize("break_it", [None, stale, deleting, no_worker, foreign_worker, head_not_ready])
async def test_ray_needs_current_generation_and_live_head_and_workers(break_it):
    cluster, pods = ray_objects()
    if break_it:
        break_it(cluster, pods)
    guest = guest_for(lambda r: httpx.Response(200, json={"items": pods} if r.url.path.endswith("/pods") else cluster))
    probe = CATALOGUE["ray"]["health"][-1]
    assert probe["type"] == "ray_cluster"
    assert await guest.check(probe) is (break_it is None)


@pytest.mark.parametrize("change,ready", [
    ({}, True), ({"slurmIdle": 0, "slurmAllocated": 1}, True), ({"slurmIdle": 0}, False),
    ({"readyReplicas": 0}, False), ({"observedGeneration": 1}, False),
])
async def test_slurm_requires_registered_nodes(change, ready):
    status = {"observedGeneration": 2, "readyReplicas": 1, "updatedReplicas": 1, "slurmIdle": 1}
    item = {"metadata": {"generation": 2}, "spec": {"replicas": 1}, "status": status | change}
    probe = next(p for p in CATALOGUE["slurm"]["health"] if p["type"] == "slurm_nodes")
    assert await guest_for(lambda r: httpx.Response(200, json=item)).check(probe) is ready


@pytest.mark.parametrize("observed,ready", [(2, True), (1, False)])
async def test_slurm_controller_condition_uses_current_generation(observed, ready):
    item = {"metadata": {"generation": 2}, "status": {"conditions": [
        {"type": "SlurmReachable", "status": "True", "observedGeneration": observed}]}}
    probe = next(p for p in CATALOGUE["slurm"]["health"] if p["type"] == "condition")
    assert await guest_for(lambda r: httpx.Response(200, json=item)).check(probe) is ready


@pytest.mark.parametrize("change,ready", [({}, True), ({"observedGeneration": 1}, False), ({"readyReplicas": 0}, False),
                                          ({"currentRevision": "old"}, False)])
async def test_statefulset_rollout(change, ready):
    status = {"observedGeneration": 2, "readyReplicas": 1, "currentRevision": "new", "updateRevision": "new"} | change
    item = {"metadata": {"generation": 2}, "spec": {"replicas": 1}, "status": status}
    probe = {"type": "statefulset", "namespace": "n", "name": "x"}
    assert await guest_for(lambda r: httpx.Response(200, json=item)).check(probe) is ready


@pytest.mark.parametrize("status,message,ready", [
    (403, 'admission webhook "validator.trainjob.trainer.kubeflow.org" denied the request: x', True),
    (500, 'failed calling webhook "validator.trainjob.trainer.kubeflow.org": connection refused', False),
    (403, "forbidden", False), (404, "not found", False), (201, "", False),
])
async def test_trainer_webhook_must_answer(status, message, ready):
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(status, json={"message": message})

    probe = next(p for p in CATALOGUE["kubeflow-trainer"]["health"] if p["type"] == "admission")
    assert await guest_for(handler).check(probe) is ready
    assert seen[0].url.params["dryRun"] == "All"


def test_argo_cd_checks_every_component_and_a_real_reconciliation():
    health = CATALOGUE["argo-cd"]["health"]
    assert {p["name"] for p in health if p["type"] in ("deployment", "statefulset")} == {
        "argocd-server", "argocd-repo-server", "argocd-redis", "argocd-applicationset-controller",
        "argocd-application-controller"}
    assert health[-1]["type"] == "argocd_reconcile"


@pytest.mark.parametrize("status,ready", [
    ({}, False), ({"conditions": [{"type": "InvalidSpecError"}]}, True), ({"conditions": [{"type": "Other"}]}, False),
])
async def test_argo_cd_controller_must_answer_and_the_probe_object_is_removed(status, ready):
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(200, json={"metadata": {"uid": "probe"}, "status": status})

    assert await guest_for(handler).check(CATALOGUE["argo-cd"]["health"][-1]) is ready
    assert [r.method for r in seen] == ["PATCH", "GET"] + ["DELETE"] * ready
    created = json.loads(seen[0].content)
    assert "finalizers" not in created["metadata"] and "syncPolicy" not in created["spec"]  # never deploys anything


# Order


def recorder(calls, fail_at=None):
    async def ensure(item, inputs):
        calls.append(("ensure", item["id"]))
        if item["id"] == fail_at:
            raise worker.HelmError("helm_command_failed")

    async def remove(item):
        calls.append(("uninstall", item["id"]))

    async def verify(probes, timeout=180):
        calls.append(("verify", {p["type"] for p in probes}, timeout))

    async def check_removal(template, *, delete_data):
        calls.append(("check_removal", delete_data))

    async def clear(rule):
        calls.append(("clear", rule["path"].rsplit("/", 1)[-1], bool(rule.get("guard"))))

    async def apply(path, resource):
        calls.append(("apply", path.split("/namespaces/")[-1]))

    namespaces = {}

    async def namespace(name, owner, *, create):
        if create:
            namespaces[name] = {"metadata": {"uid": name}}
        return namespaces.get(name)

    async def delete(path, uid):
        calls.append(("delete", path))
        namespaces.pop(uid)

    guest = SimpleNamespace(verify_size=AsyncMock(), api_peers=AsyncMock(return_value=[("10.43.0.1", 443)]),
                            namespace=namespace, apply=apply, verify=verify, clear_resources=clear, check_removal=check_removal, delete=delete)
    return guest, SimpleNamespace(ensure=ensure, remove=remove)


def row_for(template, inputs, monkeypatch):
    monkeypatch.setattr(worker, "decrypt_application_inputs", lambda sealed: sealed)
    return SimpleNamespace(id="owner", sealed_inputs=json.dumps(catalog.validate_inputs(template, inputs)))


@pytest.mark.parametrize("template_id", NEW)
async def test_install_order_and_removal_deletes_custom_resources_before_operators(template_id, monkeypatch):
    template = CATALOGUE[template_id]
    calls = []
    guest, helm = recorder(calls)
    row = row_for(template, {}, monkeypatch)
    await worker._install(row, template, guest, helm, AsyncMock())
    assert [c[1] for c in calls if c[0] == "ensure"] == [c["id"] for c in template["charts"]]
    assert calls[-1][0] == "verify" and calls[-1][2] == template.get("health_timeout_seconds", 180)
    if template_id in ("ray", "slurm"):
        operator = next(c for c in template["charts"] if c["id"].endswith("operator"))["id"]
        after = calls[calls.index(("ensure", operator)) + 1]
        assert after[0] == "verify" and "deployment" in after[1]  # operator is ready before its CRs exist

    calls.clear()
    await worker._remove(row, template, guest, helm, AsyncMock())
    assert calls[0] == ("check_removal", False)
    assert [c[1] for c in calls if c[0] == "uninstall"] == template["removal_order"]
    # Every resource type is cleared before the first chart that owns its operator or CRD is uninstalled.
    operator = {"argo-cd": "argo-cd", "ray": "kuberay-operator", "slurm": "slurm-operator"}.get(template_id, template_id)
    cleared = {c[1] for c in calls[:calls.index(("uninstall", operator))] if c[0] == "clear"}
    assert cleared == {c["path"].rsplit("/", 1)[-1] for c in template["cleanup"]}
    assert calls[-1][0] == "delete"


async def test_resume_after_a_crash_repeats_the_same_steps(monkeypatch):
    template = CATALOGUE["ray"]
    calls = []
    guest, helm = recorder(calls, fail_at="ray-cluster")
    row = row_for(template, {}, monkeypatch)
    with pytest.raises(worker.HelmError):
        await worker._install(row, template, guest, helm, AsyncMock())
    interrupted = list(calls)
    calls.clear()
    _, helm = recorder(calls)
    await worker._install(row, template, guest, helm, AsyncMock())
    assert calls[:len(interrupted)] == interrupted and calls[-1][0] == "verify"


async def test_github_actions_preparation_order_is_unchanged(monkeypatch):
    template = CATALOGUE["github-actions"]
    calls = []
    guest, helm = recorder(calls)
    row = row_for(template, {
        "organization_url": "https://github.com/example", "runner_group": "Example", "scale_set_name": "demo",
        "max_runners": 1, "container_mode": "none", "github_app_id": "1", "github_app_installation_id": "2",
        "github_app_private_key": "not-a-key",
    }, monkeypatch)
    await worker._install(row, template, guest, helm, AsyncMock())
    secret = template["charts"][1]["defaults"]["githubConfigSecret"]
    assert calls == [
        ("apply", "drover-arc-runners/networkpolicies/drover-application-egress"),
        ("apply", "drover-arc-system/networkpolicies/drover-application-egress"),
        ("apply", f"drover-arc-runners/secrets/{secret}"),
        ("ensure", "arc-controller"), ("verify", {"crd"}, 180), ("ensure", "arc-runners"),
        ("verify", {"deployment", "crd", "listener"}, 180),
    ]
    calls.clear()
    await worker._remove(row, template, guest, helm, AsyncMock())
    assert calls[:2] == [("uninstall", "arc-runners"), ("uninstall", "arc-controller")]


# Custom resource removal


async def test_clear_resources_waits_for_finalizers_and_never_patches(monkeypatch):
    monkeypatch.setattr(worker.asyncio, "sleep", AsyncMock())
    item = {"metadata": {"name": "a", "namespace": "ns", "uid": "u1", "finalizers": ["x"]}}
    lists = [[item], [item | {"metadata": item["metadata"] | {"deletionTimestamp": "now"}}], []]
    requests = []

    def handler(request):
        requests.append(request)
        return httpx.Response(200, json={"items": lists.pop(0)} if request.method == "GET" else {})

    await guest_for(handler).clear_resources({"path": "/apis/ray.io/v1/rayclusters", "namespace": "ns"})
    assert [r.method for r in requests] == ["GET", "DELETE", "GET", "GET"]
    body = json.loads(requests[1].content)
    assert body == {"preconditions": {"uid": "u1"}, "propagationPolicy": "Foreground"}


@pytest.mark.parametrize("rule", [
    {"path": "/apis/ray.io/v1/rayclusters", "namespace": "ns"},
    {"path": "/apis/ray.io/v1/rayclusters", "namespace": "other", "guard": True},
])
async def test_custom_resources_outside_the_installation_block_removal(rule):
    methods = []

    def handler(request):
        methods.append(request.method)
        return httpx.Response(200, json={"items": [{"metadata": {"name": "a", "namespace": "other", "uid": "u"}}]})

    with pytest.raises(worker.ApplicationError, match="^application_external_custom_resources$"):
        await guest_for(handler).clear_resources(rule)
    assert methods == ["GET"]


# User data


def data_guest(resources, claims=()):
    requests = []

    def handler(request):
        requests.append(request.method)
        if request.url.path.endswith("/persistentvolumeclaims"):
            return httpx.Response(200, json={"items": list(claims)})
        items = resources.get(request.url.path.rsplit("/", 1)[-1])
        return httpx.Response(200, json={"items": items}) if items is not None else httpx.Response(404, json={})
    return guest_for(handler), requests


def resource(namespace, name="mine", **meta):
    return {"metadata": {"name": name, "namespace": namespace, "uid": "u"} | meta}


@pytest.mark.parametrize("template_id,kind", [
    ("argo-cd", "applications"), ("argo-cd", "appprojects"), ("ray", "rayjobs"), ("ray", "rayclusters"),
    ("slurm", "nodesets"), ("kubeflow-trainer", "trainjobs"), ("kubeflow-trainer", "trainingruntimes"),
])
async def test_removal_keeps_user_resources_unless_deletion_is_confirmed(template_id, kind):
    template = CATALOGUE[template_id]
    guest, requests = data_guest({kind: [resource(template["charts"][0]["namespace"])]})
    with pytest.raises(worker.ApplicationError, match="^application_data_present$"):
        await guest.check_removal(template, delete_data=False)
    await guest.check_removal(template, delete_data=True)
    assert set(requests) == {"GET"}


async def test_slurm_state_volume_counts_as_user_data():
    guest, _ = data_guest({}, claims=[{}])
    with pytest.raises(worker.ApplicationError, match="^application_data_present$"):
        await guest.check_removal(CATALOGUE["slurm"], delete_data=False)
    await guest.check_removal(CATALOGUE["slurm"], delete_data=True)


async def test_objects_the_installation_created_are_not_user_data():
    ns = "drover-argo-cd"
    guest, _ = data_guest({
        "applications": [resource(ns, "drover-health-check", labels={worker.OWNER: "health-check"}),
                         resource(ns, ownerReferences=[{}]), resource(ns, deletionTimestamp="now"),
                         resource(ns, annotations={"meta.helm.sh/release-name": "argo-cd"})],
        "appprojects": [resource(ns, "default")],
    })
    await guest.check_removal(CATALOGUE["argo-cd"], delete_data=False)


@pytest.mark.parametrize("template_id,kind,namespace", [
    ("ray", "rayclusters", "other"), ("kubeflow-trainer", "clustertrainingruntimes", None),
])
async def test_foreign_resources_refuse_removal_before_anything_is_deleted(template_id, kind, namespace):
    guest, requests = data_guest({kind: [resource(namespace)]})
    with pytest.raises(worker.ApplicationError, match="^application_external_custom_resources$"):
        await guest.check_removal(CATALOGUE[template_id], delete_data=True)
    assert set(requests) == {"GET"}


async def test_refused_removal_uninstalls_nothing(monkeypatch):
    calls = []
    guest, helm = recorder(calls)
    template = CATALOGUE["slurm"]
    row = row_for(template, {}, monkeypatch)
    await worker._install(row, template, guest, helm, AsyncMock())
    calls.clear()
    guest.check_removal = AsyncMock(side_effect=worker.ApplicationError("application_data_present"))
    with pytest.raises(worker.ApplicationError):
        await worker._remove(row, template, guest, helm, AsyncMock())
    assert calls == []


# An API server that stops answering


async def test_requests_wait_for_an_api_server_that_stops_answering(monkeypatch):
    monkeypatch.setattr(worker.asyncio, "sleep", AsyncMock())
    replies = [httpx.ConnectTimeout("down"), httpx.ReadError("reset"), httpx.Response(503), httpx.Response(200, json={"ok": 1})]

    def handler(request):
        reply = replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply

    assert await guest_for(handler).get("/readyz") == {"ok": 1}
    assert replies == []


@pytest.mark.parametrize("failure, code", [
    (httpx.ConnectTimeout("down"), "cluster_api_unreachable"), (httpx.Response(503), "kubernetes_request_failed"),
])
async def test_an_outage_longer_than_the_limit_is_reported(monkeypatch, failure, code):
    clock = iter(range(0, 10_000, 100))
    monkeypatch.setattr(worker.asyncio, "sleep", AsyncMock())
    monkeypatch.setattr(worker, "time", SimpleNamespace(monotonic=lambda: next(clock)))

    def handler(request):
        if isinstance(failure, Exception):
            raise failure
        return failure

    with pytest.raises(worker.ApplicationError, match=code):
        await guest_for(handler).get("/readyz")
    assert code in installs.SAFE_ERRORS


async def test_a_refused_request_is_not_repeated():
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(403)

    with pytest.raises(worker.ApplicationError, match="kubernetes_request_failed"):
        await guest_for(handler).get("/api/v1/nodes")
    assert len(calls) == 1
