"""ERROR recovery after reconciliation failures, on the real queue, API, reconciler and SQL models."""

from __future__ import annotations

import sys
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
import requests
from keystoneauth1 import exceptions as ks_exc
from openstack import exceptions as os_exc
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from drover import auth, db
from drover.api import authorization
from drover.main import app
from drover.models.orm import Base, DroverClusterCredential, DroverJob, DroverOperation, K3sCluster
from drover.services import cluster_authority, delegation, execution, jobs, operations, reconciliation, store
from drover.services.errors import is_transient_provider_failure

pytestmark = pytest.mark.asyncio
START = datetime(2026, 12, 1, tzinfo=UTC)
PATH = "/v1/clusters/one/authorization"
RAW_500 = "HttpException: 500: Server Error for url: http://nova.internal/v2.1/servers/server-1, req-secret-detail"
REVOKED = "Keystone no longer honors the cluster application credential"


def http_error(status: int, message: str = RAW_500):
    return os_exc.HttpException(message, http_status=status)


@pytest.fixture
async def factory(monkeypatch, tmp_path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path}/drover.db")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    made = async_sessionmaker(engine, expire_on_commit=False)
    for name, module in list(sys.modules.items()):
        if name.startswith("drover") and hasattr(module, "get_session_factory"):
            monkeypatch.setattr(module, "get_session_factory", lambda: made)
    assert db.get_session_factory() is made
    monkeypatch.setattr(store, "is_db_available", lambda: True)
    monkeypatch.setattr(store, "get_kubeconfig", AsyncMock(return_value="config"))
    monkeypatch.setattr(reconciliation, "_observe_agent_join", AsyncMock(return_value=([], [], {})))
    monkeypatch.setattr(reconciliation, "scan_orphan_resources", lambda *_: [])
    yield made
    await engine.dispose()


async def seed(factory, status="ACTIVE", reason=None, history=(("create", "SUCCEEDED", None),)):
    """Create cluster ``one`` and its operations, oldest first, as (kind, status, error)."""
    async with factory() as session, session.begin():
        session.add(K3sCluster(id="one", project_id="project", name="one", status=status, status_reason=reason,
                               server_vm_id="server-1"))
        await session.flush()
        for index, (kind, op_status, error) in enumerate(history):
            session.add(DroverOperation(id=f"op-{index}", project_id="project", cluster_id="one", kind=kind,
                                        status=op_status, error=error, created_at=START + timedelta(minutes=index)))


async def cluster_row(factory):
    async with factory() as session:
        row = await session.get(K3sCluster, "one")
        return row.status, row.status_reason


def provider(monkeypatch, *, error=None, server=True):
    """Bind reconciliation to a provider that raises, or that has (or lost) the primary server."""
    found = SimpleNamespace(id="server-1", name="one", project_id="project", status="ACTIVE", tags=[],
                            metadata={"drover.cluster_id": "one", "drover.managed": "true"})

    def fetch(_conn, service, _type, _id, metadata=None):
        if service != "nova":
            return SimpleNamespace(id=_id, project_id="project")
        return reconciliation._fetch_nova_server(_conn, _id)

    conn = MagicMock()
    conn.compute.find_server.side_effect = error
    conn.compute.find_server.return_value = found if server else None
    monkeypatch.setattr(reconciliation, "fetch_recorded_resource", fetch)
    monkeypatch.setattr(execution, "open_connection", AsyncMock(return_value=conn))
    monkeypatch.setattr("drover.services.keystone.close_connection", AsyncMock())


async def run_job(factory, kind="reconcile", *, enqueue=True):
    """Run one job through every attempt and return its operation."""
    if enqueue:
        await jobs.enqueue_job("one", "project", kind, {})
    while await jobs.process_one_job():
        pass
    async with factory() as session:
        job = (await session.scalars(
            select(DroverJob).where(DroverJob.kind == kind).order_by(DroverJob.created_at.desc()).limit(1)
        )).one()
        assert job.status in {"completed", "failed"}
        return await session.get(DroverOperation, job.operation_id)


@pytest.fixture
async def api(monkeypatch):
    context = {"project_id": "project", "roles": ["member"], "user_id": "operator", "username": "operator"}

    async def issue(conn, _ctx, *, project_id, cluster_id, generation, purposes):
        return [cluster_authority.IssuedCredential(p, f"new-{p}-{generation}", "operator", ["r"], ["member"], "s" * 24)
                for p in purposes]

    issued = AsyncMock(side_effect=issue)
    monkeypatch.setattr(authorization, "issue_credentials", issued)
    monkeypatch.setattr(cluster_authority, "discard_issued", AsyncMock())
    monkeypatch.setattr(delegation, "revalidate_principal_sync", MagicMock())
    monkeypatch.setattr(cluster_authority, "_verify_staged_credential_sync", MagicMock())
    monkeypatch.setattr("drover.crypto.encrypt_app_credential_secret", lambda value: f"sealed:{value}")
    monkeypatch.setattr("drover.crypto.decrypt_app_credential_secret", lambda value: value.removeprefix("sealed:"))
    before = app.dependency_overrides.copy()
    app.dependency_overrides[auth.get_os_conn] = lambda: SimpleNamespace(_afterglow_project_id=context["project_id"])
    app.dependency_overrides[auth.get_token_info] = lambda: context
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            yield SimpleNamespace(client=client, context=context, issued=issued)
    finally:
        app.dependency_overrides.clear()
        app.dependency_overrides.update(before)


async def can_reauthorize(api) -> bool:
    response = await api.client.get(PATH)
    assert response.status_code == 200, response.text
    return response.json()["can_reauthorize"]


def caused_by(outer, inner):
    outer.__cause__ = inner
    return outer


@pytest.mark.parametrize("exc,expected", [
    (http_error(500), True),
    (http_error(503), True),
    (http_error(408), True),
    (ks_exc.ServiceUnavailable(), True),
    (ks_exc.ConnectFailure(), True),
    (ks_exc.ConnectTimeout(), True),
    (os_exc.ResourceTimeout("late"), True),
    (requests.exceptions.ReadTimeout(), True),
    (TimeoutError(), True),
    (ConnectionResetError(), True),
    (execution.ExecutionAuthorityUnavailable("Keystone is unavailable"), True),
    (caused_by(RuntimeError("wrapped"), ks_exc.ConnectFailure()), True),
    (http_error(400), False),
    (http_error(403), False),
    (caused_by(http_error(409), TimeoutError()), False),
    (ks_exc.Unauthorized(), False),
    (execution.AuthorityRevoked(REVOKED), False),
    (RuntimeError("500 Internal Server Error"), False),
    (KeyError("status"), False),
])
async def test_transient_classification_uses_types_and_status_not_text(exc, expected):
    assert is_transient_provider_failure(exc) is expected


@pytest.mark.parametrize("error", [http_error(500), http_error(503, "req-404 upstream not found"),
                                   ks_exc.ConnectFailure("Name not found"), TimeoutError("late")])
async def test_temporary_failure_keeps_active_and_stays_visible_on_the_operation(factory, monkeypatch, error):
    await seed(factory)
    provider(monkeypatch, error=error)
    operation = await run_job(factory)
    assert await cluster_row(factory) == ("ACTIVE", None)
    assert operation.status == "FAILED" and operation.error == str(error)
    async with factory() as session:
        events = await operations.get_operation_events(session, operation.id)
        assert [e.phase for e in events if "fail" in e.phase] == ["job_attempt_failed"] * 2 + ["job_failed"]


async def test_other_reconcile_failure_uses_a_safe_reason_and_recovers(factory, monkeypatch, api):
    await seed(factory)
    provider(monkeypatch, error=http_error(400, "Bad request for http://nova.internal req-secret-detail"))
    operation = await run_job(factory)
    status, reason = await cluster_row(factory)
    assert status == "ERROR" and reason == jobs._RECONCILE_FAILED_REASON
    assert reason.startswith("Reconciliation failed:") and "nova.internal" not in reason
    assert "nova.internal" in operation.error
    assert await can_reauthorize(api) is True
    provider(monkeypatch)
    await run_job(factory)
    assert await cluster_row(factory) == ("ACTIVE", "")


async def test_lost_worker_is_not_a_finding(factory):
    await seed(factory)
    job_id = await jobs.enqueue_job("one", "project", "reconcile", {})
    async with factory() as session, session.begin():
        job = await session.get(DroverJob, job_id)
        job.status, job.attempts = "running", 3
        job.claimed_at = datetime.now(UTC) - timedelta(hours=1)
    assert (await run_job(factory, enqueue=False)).status == "FAILED"
    assert await cluster_row(factory) == ("ACTIVE", None)


async def test_real_finding_still_sets_error_and_allows_reauthorization(factory, monkeypatch, api):
    await seed(factory)
    provider(monkeypatch, server=False)
    assert (await run_job(factory)).status == "SUCCEEDED"
    status, reason = await cluster_row(factory)
    assert status == "ERROR" and reason.startswith("Reconciliation failed: Required nova server")
    assert await can_reauthorize(api) is True
    provider(monkeypatch)
    await run_job(factory)
    assert (await cluster_row(factory))[0] == "ACTIVE"


@pytest.mark.parametrize("status", ["ERROR", "SCALING", "DELETING"])
async def test_reconcile_failure_never_hides_another_failure_or_transition(factory, status):
    await seed(factory, status, "Quota exceeded")
    job = SimpleNamespace(kind="reconcile", cluster_id="one", project_id="project")
    async with factory() as session, session.begin():
        await jobs._mark_cluster_failed(session, job, "bad request")
    assert await cluster_row(factory) == (status, "Quota exceeded")


async def test_production_sequence_from_nova_500_to_recovery(factory, monkeypatch, api):
    # 1. The deployed version stored the raw error of the failed reconcile on the operation and the cluster.
    await seed(factory, "ERROR", RAW_500, (
        ("create", "SUCCEEDED", None), ("reconcile", "SUCCEEDED", None), ("reconcile", "FAILED", RAW_500),
        ("nodegroup_reconcile", "FAILED", "no quota"),
    ))
    async with factory() as session, session.begin():
        session.add(DroverClusterCredential(
            id="old", cluster_id="one", project_id="project", generation=1, purpose="control", owner_user_id="creator",
            app_credential_id="old-control", state="active", role_ids=[], role_names=[], secret_encrypted="sealed:old",
        ))
    # 2. The application credential stops working: reconciles fail and change nothing on the cluster.
    monkeypatch.setattr(execution, "open_connection", AsyncMock(side_effect=execution.AuthorityRevoked(REVOKED)))
    for _ in range(2):
        assert (await run_job(factory)).error == REVOKED
    assert await cluster_row(factory) == ("ERROR", RAW_500)
    # 3. Reauthorization is offered and admitted; while it is queued a second one is not.
    assert await can_reauthorize(api) is True
    response = await api.client.post(PATH)
    assert response.status_code == 202, response.text
    assert await can_reauthorize(api) is False
    assert (await api.client.post(PATH)).status_code == 409
    # 4. The worker activates the new generation without touching the status.
    operation = await run_job(factory, "reauthorize", enqueue=False)
    assert operation.status == "SUCCEEDED", operation.error
    assert await cluster_row(factory) == ("ERROR", RAW_500)
    body = (await api.client.get(PATH)).json()
    assert body["authorized"] is True and body["active_generation"] == 2 and body["can_reauthorize"] is True
    # 5. A temporary failure does not lose the proof, and the next clean reconcile recovers the cluster.
    provider(monkeypatch, error=http_error(502, "Bad gateway"))
    await run_job(factory)
    assert await cluster_row(factory) == ("ERROR", RAW_500)
    provider(monkeypatch)
    assert (await run_job(factory)).status == "SUCCEEDED"
    assert await cluster_row(factory) == ("ACTIVE", "")
    # 6. The same provider failure no longer starts the sequence.
    provider(monkeypatch, error=http_error(500))
    await run_job(factory)
    assert (await cluster_row(factory))[0] == "ACTIVE"


CREATED = ("create", "SUCCEEDED", None)
FAILED_RECONCILE = ("reconcile", "FAILED", RAW_500)
REFUSED = {
    "creation failed": (RAW_500, (("create", "FAILED", "boot"), FAILED_RECONCILE)),
    "creation cancelled": (RAW_500, (("create", "CANCELLED", None), FAILED_RECONCILE)),
    "creation unfinished": (RAW_500, (("create", "RUNNING", None), FAILED_RECONCILE)),
    "creation unrecorded": (RAW_500, (FAILED_RECONCILE,)),
    "creation failed with a reconciler reason": (
        "Reconciliation failed: Create operation failed", (("create", "FAILED", "boot"), ("reconcile", "SUCCEEDED", None))),
    "scaling failed": ("Quota exceeded", (CREATED, FAILED_RECONCILE, ("scale", "FAILED", "Quota exceeded"))),
    "scaling failed, reason overwritten": (RAW_500, (CREATED, ("scale", "FAILED", "Quota exceeded"), FAILED_RECONCILE)),
    "scaling failed with the same text": (RAW_500, (CREATED, FAILED_RECONCILE, ("scale", "FAILED", RAW_500))),
    "deletion failed": (RAW_500, (CREATED, ("delete", "FAILED", "volume busy"), FAILED_RECONCILE)),
    "rotation failed": (RAW_500, (CREATED, ("rotate_certificates", "FAILED", "node"), FAILED_RECONCILE)),
    "reason without a reconcile": (RAW_500, (CREATED,)),
    "reason text imitates the reconciler": ("Reconciliation failed: x", (CREATED,)),
    "reason of an unrecorded failure": ("서버 초기화 실패", (CREATED, FAILED_RECONCILE)),
    "no reason": (None, (CREATED, FAILED_RECONCILE)),
}


@pytest.mark.parametrize("case", REFUSED)
async def test_other_errors_are_not_reauthorizable(factory, api, case):
    reason, history = REFUSED[case]
    await seed(factory, "ERROR", reason, history)
    assert await can_reauthorize(api) is False
    assert (await api.client.post(PATH)).status_code == 409
    api.issued.assert_not_awaited()


@pytest.mark.parametrize("case", [case for case in REFUSED if case != "reason text imitates the reconciler"])
async def test_clean_reconcile_does_not_activate_other_errors(factory, monkeypatch, case):
    reason, history = REFUSED[case]
    await seed(factory, "ERROR", reason, history)
    provider(monkeypatch)
    await reconciliation.reconcile_cluster("project", "one")
    assert (await cluster_row(factory))[0] == "ERROR"


async def test_failed_creation_stays_error_for_ever(factory, monkeypatch, api):
    await seed(factory, "ERROR", *REFUSED["creation failed"])
    provider(monkeypatch)
    for _ in range(3):
        await run_job(factory)
        assert (await cluster_row(factory))[0] == "ERROR"
        assert await can_reauthorize(api) is False


async def test_later_successful_lifecycle_operations_do_not_block(factory, api):
    await seed(factory, "ERROR", RAW_500, (
        ("create", "FAILED", "old"), CREATED, ("scale", "FAILED", "old"), ("scale", "SUCCEEDED", None), FAILED_RECONCILE))
    assert await can_reauthorize(api) is True


async def test_locked_recheck_refuses_and_discards_when_the_state_changed(factory, api):
    await seed(factory, "ERROR", RAW_500, (CREATED, FAILED_RECONCILE))
    issue = api.issued.side_effect

    async def fail_scale_meanwhile(*args, **kwargs):
        async with factory() as session, session.begin():
            session.add(DroverOperation(id="late", project_id="project", cluster_id="one", kind="scale", status="FAILED"))
        return await issue(*args, **kwargs)

    api.issued.side_effect = fail_scale_meanwhile
    assert (await api.client.post(PATH)).status_code == 409
    cluster_authority.discard_issued.assert_awaited_once()
    async with factory() as session:
        assert (await session.scalars(select(DroverJob))).all() == []
        assert (await session.scalars(select(DroverClusterCredential))).all() == []


async def test_execution_applies_the_same_rule_and_keeps_the_generation_staged(factory, api):
    await seed(factory, "ERROR", RAW_500, (CREATED, FAILED_RECONCILE))
    assert (await api.client.post(PATH)).status_code == 202
    async with factory() as session, session.begin():
        session.add(DroverOperation(id="late", project_id="project", cluster_id="one", kind="scale", status="FAILED"))
    operation = await run_job(factory, "reauthorize", enqueue=False)
    assert operation.status == "FAILED" and "ERROR caused by reconciliation" in operation.error
    async with factory() as session:
        assert [row.state for row in await session.scalars(select(DroverClusterCredential))] == ["staged"]
    assert await cluster_row(factory) == ("ERROR", RAW_500)


@pytest.mark.parametrize("status,rollout,refused", [
    ("ACTIVE", True, False), ("SCALING", True, True), ("SCALING", False, False), ("ERROR", False, True),
])
async def test_execution_status_boundaries(factory, status, rollout, refused):
    await seed(factory, status, "Quota exceeded")
    check = cluster_authority._require_reauthorizable("project", "one", rollout=rollout)
    if refused:
        with pytest.raises(RuntimeError, match="requires an ACTIVE cluster"):
            await check
    else:
        await check
    with pytest.raises(RuntimeError, match="disappeared"):
        await cluster_authority._require_reauthorizable("other-project", "one", rollout=rollout)


async def test_active_cluster_is_reauthorizable_unless_a_mutation_is_queued(factory, api):
    await seed(factory)
    assert await can_reauthorize(api) is True
    await jobs.enqueue_job("one", "project", "reconcile", {})
    assert await can_reauthorize(api) is True
    await jobs.enqueue_job("one", "project", "scale", {"desired_count": 1})
    assert await can_reauthorize(api) is False
    assert (await api.client.post(PATH)).status_code == 409


async def test_permission_project_isolation_and_deletion(factory, api):
    await seed(factory, "ERROR", RAW_500, (CREATED, FAILED_RECONCILE))
    api.context["roles"] = ["reader"]
    assert await can_reauthorize(api) is True  # A statement about the cluster, not about the caller.
    assert (await api.client.post(PATH)).status_code == 403
    api.context.update(roles=["member"], project_id="other-project")
    assert (await api.client.get(PATH)).status_code == 404
    assert (await api.client.post(PATH)).status_code == 404
    assert await cluster_authority.can_reauthorize("other-project", "one") is False
    assert await operations.cluster_error_is_reconciliation_owned("other-project", "one") is False
    api.context["project_id"] = "project"
    async with factory() as session, session.begin():
        (await session.get(K3sCluster, "one")).deleted_at = datetime.now(UTC)
    assert (await api.client.post(PATH)).status_code == 404
    assert await cluster_authority.can_reauthorize("project", "one") is False
    api.issued.assert_not_awaited()


async def test_history_of_another_project_is_not_evidence(factory, api):
    await seed(factory, "ERROR", RAW_500, (CREATED,))
    async with factory() as session, session.begin():
        session.add(DroverOperation(id="foreign", project_id="other-project", cluster_id="one", kind="reconcile",
                                    status="FAILED", error=RAW_500))
    assert await can_reauthorize(api) is False
