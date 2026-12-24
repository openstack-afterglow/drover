"""Application release reconciliation, API isolation and secret boundaries."""

import base64
import hashlib
import ipaddress
import json
import sys
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from drover.api import applications, clusters
from drover.crypto import decrypt_application_inputs
from drover.db import Base
from drover.main import app
from drover.models.orm import ApplicationInstallation, DroverJob, DroverOperation, DroverOperationEvent, K3sCluster
from drover.models.schemas import CreateK3sClusterRequest
from drover.scripts.migrate import load_manifest
from drover.services import application_catalogue as catalog
from drover.services import application_installations as installs
from drover.services import application_worker as worker
from drover.services import jobs
from drover.services.application_helm import Helm

TEMPLATE = catalog.catalogue()["github-actions"]
INPUTS = {
    "organization_url": "https://github.com/example",
    "runner_group": "Example Group",
    "scale_set_name": "demo-runners",
    "max_runners": 2,
    "container_mode": "none",
    "github_app_id": "987654321234567",
    "github_app_installation_id": "987654321876543",
    "github_app_private_key": "synthetic-key-input-not-a-key",
}
SECRET_VALUES = tuple(v for k, v in INPUTS.items() if k.startswith("github_app_"))
PATH = "/v1/clusters/one/applications/github-actions"


@pytest.mark.parametrize("field,value", [("digest", ""), ("digest", "sha256:abc"), ("version", "~0.15.1"), ("version", "latest")])
def test_catalogue_rejects_unpinned_chart(field, value):
    manifest = deepcopy(TEMPLATE)
    manifest["charts"][0][field] = value
    with pytest.raises(ValueError, match="exact OCI version and digest"):
        catalog.validate_manifest(manifest)


def test_closed_schema_rejects_secret_mappings_and_arbitrary_inputs():
    manifest = deepcopy(TEMPLATE)
    manifest["charts"][1]["input_mapping"]["github_app_private_key"] = "secret"
    with pytest.raises(ValueError, match="write-only"):
        catalog.validate_manifest(manifest)
    for wrong in (
        {"helm_values": {}}, {"max_runners": True}, {"min_runners": 3}, {"runner_group": "Default\nfoo: bar"},
        {"runner_group": "true"}, {"scale_set_name": "0x123"}, {"organization_url": "https://github.com/o/r"},
    ):
        with pytest.raises(ValueError, match="^invalid_application_inputs$"):
            catalog.validate_inputs(TEMPLATE, INPUTS | wrong)
    assert catalog.validate_inputs(TEMPLATE, INPUTS)["min_runners"] == 0


def test_legacy_create_request_hash_stays_byte_compatible():
    old = {"name": "demo", "agent_count": 1, "agent_flavor_id": None, "network_id": None, "key_name": None,
           "os_type": "ubuntu", "allowed_cidrs": None, "template_id": None, "master_count": 1, "stampede_enabled": True}
    expected = hashlib.sha256(json.dumps(old, sort_keys=True).encode()).hexdigest()
    assert clusters.compute_request_hash(CreateK3sClusterRequest(**old)) == expected
    a = {"id": "github-actions", "inputs": INPUTS}
    req = CreateK3sClusterRequest(**old, application_template=a)
    changed = CreateK3sClusterRequest(**old, application_template=a | {"inputs": INPUTS | {"github_app_id": "111"}})
    assert clusters.compute_request_hash(req) != clusters.compute_request_hash(changed)


def test_migration_has_a_manifest_entry():
    assert load_manifest()[-1].logical_id == "006_application_installations"


def test_network_policy_blocks_private_public_cloud_ranges_and_runner_api():
    policy = worker._network_policy("runners", ["192.0.2.0/24", "2001:4860::/32"])
    rules = policy["spec"]["egress"]
    assert policy["spec"]["podSelector"] == {}
    assert policy["spec"]["policyTypes"] == ["Egress"]
    assert rules[0]["to"][0]["podSelector"] == {"matchLabels": {"k8s-app": "kube-dns"}}
    assert rules[0]["ports"] == [{"port": 53, "protocol": protocol} for protocol in ["UDP", "TCP"]]
    blocks = [x["ipBlock"] for rule in rules[1:] for x in rule["to"]]

    def allowed(address):
        ip = ipaddress.ip_address(address)
        return any(ip in ipaddress.ip_network(b["cidr"]) and
                   all(ip not in ipaddress.ip_network(x) for x in b["except"]) for b in blocks)

    assert all(allowed(ip) for ip in ("8.8.8.8", "2606:4700::1"))
    assert not any(allowed(ip) for ip in ("10.1.2.3", "172.20.0.3", "192.168.0.1", "169.254.169.254",
                                         "100.65.1.2", "192.0.2.2", "2001:4860::1", "fd00::1", "fe80::1"))
    system = worker._network_policy("system", [], [("10.43.0.1", 443), ("10.0.1.10", 6443)])
    assert system["spec"]["egress"][-1] == {
        "to": [{"ipBlock": {"cidr": "10.43.0.1/32"}}], "ports": [{"port": 443, "protocol": "TCP"}],
    }


@pytest.fixture
async def db(monkeypatch):
    engine = create_async_engine("sqlite+aiosqlite://")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    for module in (applications, installs, jobs, worker):
        monkeypatch.setattr(module, "get_session_factory", lambda: factory)
    async with factory() as session, session.begin():
        session.add_all([K3sCluster(id="one", project_id="project", name="test", status="ACTIVE"),
                         K3sCluster(id="other", project_id="other-project", name="test", status="ACTIVE")])
    try:
        yield factory
    finally:
        await engine.dispose()


@pytest.fixture
async def api():
    from drover import auth

    ctx = {"project_id": "project", "roles": ["member"], "user_id": "test-user"}
    original = app.dependency_overrides.copy()
    app.dependency_overrides[auth.get_os_conn] = lambda: SimpleNamespace(_afterglow_project_id=ctx["project_id"])
    # Override both context entry points without a Keystone request.
    from inspect import signature

    dep = signature(applications.install_application).parameters["context"].default.dependency
    app.dependency_overrides[dep] = lambda: ctx
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            yield client, ctx
    finally:
        app.dependency_overrides.clear()
        app.dependency_overrides.update(original)


async def test_api_project_and_role_isolation_and_no_secret_echo(db, api, caplog):
    client, context = api
    response = await client.get("/v1/application-templates")
    assert response.status_code == 200 and response.json()[0]["input_schema"]["properties"]["github_app_id"]["writeOnly"]
    other = PATH.replace("/one/", "/other/")
    assert (await client.get(other)).status_code == 404
    assert (await client.post(other, json={"inputs": INPUTS})).status_code == 404
    context["roles"] = ["reader"]
    assert (await client.post(PATH, json={"inputs": INPUTS})).status_code == 403
    assert (await client.delete(PATH)).status_code == 403
    context["roles"] = ["member"]
    for path, invalid in [(PATH, {"inputs": SECRET_VALUES[2]}), ("/v1/clusters/async", {"application_template": SECRET_VALUES[2]})]:
        bad = await client.post(path, json=invalid)
        assert bad.status_code == 422 and SECRET_VALUES[2] not in bad.text
    invalid = await client.post(PATH, json={"inputs": INPUTS | {"unknown": SECRET_VALUES[2]}})
    assert invalid.status_code == 422 and SECRET_VALUES[2] not in invalid.text

    admitted = await client.post(PATH, json={"inputs": INPUTS})
    assert admitted.status_code == 202, admitted.text
    assert admitted.json()["state"] == "PENDING"
    assert (await client.post(PATH, json={"inputs": INPUTS})).json() == admitted.json()
    assert (await client.post(PATH, json={"inputs": INPUTS | {"max_runners": 3}})).status_code == 409
    assert (await client.delete(PATH)).status_code == 409
    assert (await client.get(PATH)).json() == admitted.json()
    async with db() as session:
        row = await session.scalar(select(ApplicationInstallation))
        job = await session.scalar(select(DroverJob))
        events = (await session.scalars(select(DroverOperationEvent))).all()
        assert json.loads(decrypt_application_inputs(row.sealed_inputs))["github_app_private_key"] == SECRET_VALUES[2]
        for value in SECRET_VALUES:
            assert all(value not in channel for channel in (row.sealed_inputs, row.input_hash, str(job.payload_json),
                       str([e.payload_json for e in events]), admitted.text, caplog.text))


async def test_provisioning_gate_lease_reclaim_progress_and_remove(db, api, monkeypatch):
    client, _ = api
    async with db() as session, session.begin():
        cluster = await session.get(K3sCluster, "one")
        cluster.status = "PROVISIONING"
        row = await installs.admit_install(session, "one", "project", TEMPLATE, catalog.validate_inputs(TEMPLATE, INPUTS))
        row_id = row.id
    assert await jobs._claim_one() is None
    async with db() as session, session.begin():
        (await session.get(K3sCluster, "one")).status = "ACTIVE"
    first = await jobs._claim_one()
    assert first[1] == 1
    # Simulate a worker exit after durable progress with a mutation marker set.
    async with db() as session, session.begin():
        job = await session.get(DroverJob, first[0])
        job.payload_json = job.payload_json | {jobs._EXECUTION_START: {"attempt": 1}}
        job.claimed_at = datetime.now(UTC) - timedelta(seconds=jobs._LEASE_SECONDS + 30)
        (await session.get(ApplicationInstallation, row_id)).state = "INSTALLING"
    reclaimed = await jobs._claim_one()
    assert reclaimed[:2] == (first[0], 2) and jobs._EXECUTION_START not in reclaimed[-1]
    assert not await jobs._complete(first[0], attempt=1)
    op_id = reclaimed[-1]["_operation_id"]
    await installs.set_progress(row_id, op_id, "VERIFYING", "health_checks")
    assert (await client.get(PATH)).json()["state"] == "VERIFYING"
    assert await jobs._complete(first[0], attempt=2)
    assert (await client.get(PATH)).json()["state"] == "READY"

    response = await client.delete(PATH)
    assert response.json()["state"] == "REMOVING"
    assert (await client.delete(PATH)).json()["operation_id"] == response.json()["operation_id"]
    claimed = await jobs._claim_one()
    assert await jobs._retry_or_fail(claimed[0], attempt=1, error="helm_command_failed", terminal=True)
    assert (await client.get(PATH)).json()["error_code"] == "helm_command_failed"
    retry = await client.post(PATH + "/retry")
    assert retry.json()["state"] == "REMOVING"
    claimed = await jobs._claim_one()
    await installs.set_progress(row_id, claimed[-1]["_operation_id"], "REMOVING", "remove_namespaces")
    assert await jobs._complete(claimed[0], attempt=1)
    assert (await client.get(PATH)).json()["state"] == "REMOVED"
    async with db() as session:
        assert (await session.get(K3sCluster, "one")).status == "ACTIVE"
        assert (await session.get(ApplicationInstallation, row_id)).sealed_inputs is None
        assert (await session.get(DroverOperation, retry.json()["operation_id"])).status == "SUCCEEDED"


async def test_data_deletion_must_be_explicit_and_survives_retry(db, api, monkeypatch):
    client, _ = api
    path, body = "/v1/clusters/one/applications/argo-cd", {"inputs": {}}
    executed = AsyncMock()
    monkeypatch.setattr(worker, "execute", executed)

    async def run(error=None):
        job = await jobs._claim_one()
        await jobs._dispatch_job(installs.JOB_KIND, job[-1], "one", "project", job[-1]["_operation_id"])
        if error:
            assert await jobs._retry_or_fail(job[0], attempt=1, error=error, terminal=True)
        return executed.await_args.kwargs["delete_data"]

    assert (await client.post(path, json=body)).status_code == 202
    assert await run("application_health_timeout") is False
    assert (await client.delete(path)).status_code == 202
    assert await run("application_data_present") is False
    refused = (await client.get(path)).json()
    assert (refused["state"], refused["error_code"]) == ("FAILED", "application_data_present")

    # The same install request returns a refused removal to the installed state.
    assert (await client.post(path, json={"inputs": {"server_replicas": 2}})).status_code == 409
    assert (await client.post(path, json=body)).json()["action"] == "install"
    await run("application_health_timeout")

    assert (await client.delete(path, params={"delete_data": "true"})).status_code == 202
    assert await run("application_removal_timeout") is True
    assert (await client.post(path, json=body)).status_code == 409
    assert (await client.post(path + "/retry")).json()["action"] == "remove"
    assert await run() is True


@pytest.fixture
def fake_helm(tmp_path):
    binary = tmp_path / "fake-helm"
    audit = tmp_path / "audit"
    script = r'''
import json, os, stat, sys
from pathlib import Path
args = sys.argv[1:]
config = Path(args[args.index('--kubeconfig') + 1]); assert stat.S_IMODE(config.stat().st_mode) == 0o600
home = Path(os.environ['HOME']); assert stat.S_IMODE(home.stat().st_mode) == 0o700
assert all(Path(os.environ[k]).is_relative_to(home) for k in ('HELM_CACHE_HOME','HELM_CONFIG_HOME','HELM_DATA_HOME'))
audit = Path(sys.argv[0]).with_name('audit')
state = Path(sys.argv[0]).with_name('release')
with audit.open('a') as f: f.write(json.dumps(args) + '\n')
current = json.loads(state.read_text()) if state.exists() else []
if args[0] == 'list':
    print(json.dumps(current))
elif args[0] == 'pull':
    name, digest = args[1].rsplit('/', 1)[-1].split('@'); assert digest.startswith('sha256:')
    chart = Path(args[args.index('--untardir')+1]) / name
    chart.mkdir(); (chart / 'Chart.yaml').write_text('name: '+name+'\nversion: 0.15.1\n')
elif args[0] == 'upgrade':
    path = Path(args[args.index('--values') + 1]); assert stat.S_IMODE(path.stat().st_mode) == 0o600
    Path(sys.argv[0]).with_name('values-seen').write_text(path.read_text())
    state.write_text(json.dumps([{'name':args[2],'chart':Path(args[3]).name+'-0.15.1','status':'deployed'}]))
elif args[0] == 'uninstall':
    state.unlink(missing_ok=True)
'''
    binary.write_text(f"#!{sys.executable}\n" + script)
    binary.chmod(0o700)
    return binary, audit


async def test_fake_helm_resume_args_modes_and_cleanup(fake_helm, caplog):
    binary, audit = fake_helm
    chart = TEMPLATE["charts"][1]
    kube = "test-only kubeconfig material"
    with Helm(kube, str(binary)) as helm:
        root = helm.root
        await helm.ensure(chart, catalog.validate_inputs(TEMPLATE, INPUTS))
    assert not root.exists()
    with Helm(kube, str(binary)) as helm:
        await helm.ensure(chart, catalog.validate_inputs(TEMPLATE, INPUTS))
        await helm.remove(chart)
    commands = [json.loads(s) for s in audit.read_text().splitlines()]
    assert [c[0] for c in commands].count("upgrade") == 1
    assert [c[0] for c in commands].count("uninstall") == 1
    assert chart["digest"] in audit.read_text()
    values = binary.with_name("values-seen").read_text()
    assert "githubConfigSecret: arc-app-auth" in values
    for content in (audit.read_text(), values, caplog.text):
        assert all(s not in content for s in (*SECRET_VALUES, kube))


async def test_worker_sends_inputs_only_to_secret_api_and_verifies_listener():
    from drover.crypto import encrypt_application_inputs

    row = SimpleNamespace(id="id", sealed_inputs=encrypt_application_inputs(json.dumps(catalog.validate_inputs(TEMPLATE, INPUTS))))
    guest = SimpleNamespace(verify_size=AsyncMock(), api_peers=AsyncMock(return_value=[("10.43.0.1", 443)]),
                            namespace=AsyncMock(), apply=AsyncMock(), verify=AsyncMock(side_effect=[None, worker.ApplicationError("application_health_timeout")]))
    helm = SimpleNamespace(ensure=AsyncMock())
    progress = AsyncMock()
    with pytest.raises(worker.ApplicationError, match="application_health_timeout"):
        await worker._install(row, TEMPLATE, guest, helm, progress)
    assert progress.await_args.args == ("VERIFYING", "health_checks")
    assert [probe["type"] for probe in guest.verify.await_args.args[0]] == ["deployment", "crd", "crd", "crd", "crd", "listener"]
    secret_path, secret = guest.apply.await_args.args
    assert secret_path.endswith("/secrets/arc-app-auth")
    for key, value in secret["data"].items():
        assert base64.b64decode(value).decode() == INPUTS[key]
    for call in helm.ensure.await_args_list:
        assert not any(key.startswith("github_app_") for key in call.args[1])
        assert not any(v in repr(call) for v in SECRET_VALUES)
