"""A callback token may change its own cluster only; a rejected token changes nothing."""

import logging

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from drover.api import callback
from drover.db import Base
from drover.main import app
from drover.models.orm import DroverJob, DroverOperation, DroverOperationEvent, K3sCluster
from drover.services import jobs, operations, redis_store, store

pytestmark = pytest.mark.usefixtures("callback_delegation")
PROJECTS = {"one": "project-a", "two": "project-b"}


@pytest.fixture
async def db(monkeypatch):
    """Two clusters in different projects, both waiting for their callback."""
    engine = create_async_engine("sqlite+aiosqlite://")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    for module in (jobs, operations, store):
        monkeypatch.setattr(module, "get_session_factory", lambda: factory)
    monkeypatch.setattr(store, "is_db_available", lambda: True)
    monkeypatch.setattr(callback, "_rejection_log", {"next": 0.0, "suppressed": 0}, raising=False)
    async with factory() as session, session.begin():
        for cluster_id, project_id in PROJECTS.items():
            session.add(K3sCluster(id=cluster_id, project_id=project_id, name=cluster_id, status="CREATING"))
            session.add(DroverOperation(id=f"op-{cluster_id}", project_id=project_id, cluster_id=cluster_id,
                                        kind="create", status="WAITING_CALLBACK"))
    yield factory
    await engine.dispose()


async def snapshot(factory, cluster_id=None):
    """Every column of every row the callback could change."""
    rows = {}
    async with factory() as session:
        for model in (K3sCluster, DroverOperation, DroverJob, DroverOperationEvent):
            for row in (await session.scalars(select(model))).all():
                values = {c.key: getattr(row, c.key) for c in model.__mapper__.column_attrs}
                owner = values.get("cluster_id") or (values["id"] if model is K3sCluster else values["operation_id"][3:])
                if cluster_id in (None, owner):
                    rows[model.__name__, values["id"]] = values
    return rows


async def post(token, *, success=True):
    result = {"kubeconfig": "apiVersion: v1\n", "node_token": "K10dummytoken123abc", "server_ip": "10.0.0.5"}
    body = {"token": token, "success": success} | (result if success else {"error": "k3s install failed"})
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        return await client.post("/v1/callback", json=body)


async def make_token(kind, redis):
    if kind == "unknown":
        return "never-issued-token"
    if kind == "used-ha":
        token = await store.create_ha_callback_token("project-a", "one", 1)
        await store.consume_ha_callback_token(token)
        return token
    token = await store.create_callback_token("project-a", "one")
    if kind == "used":
        await store.consume_callback_token(token)
    else:
        await redis.pexpire(redis_store._callback_key(token), 0)
    return token


@pytest.mark.parametrize("success", [True, False])
@pytest.mark.parametrize("kind", ["unknown", "used", "used-ha", "expired"])
async def test_rejected_token_changes_nothing(db, _fake_redis, kind, success):
    token = await make_token(kind, _fake_redis)
    before = await snapshot(db)
    assert (await post(token, success=success)).status_code == 403
    assert await snapshot(db) == before
    async with db() as session:
        for cluster_id in PROJECTS:
            assert (await session.get(K3sCluster, cluster_id)).status == "CREATING"
            assert (await session.get(DroverOperation, f"op-{cluster_id}")).status == "WAITING_CALLBACK"


async def test_success_changes_only_its_cluster_and_a_repeat_is_harmless(db):
    token = await store.create_callback_token("project-a", "one")
    other = await snapshot(db, "two")
    assert (await post(token)).json() == {"ok": True}
    accepted = await snapshot(db)
    async with db() as session:
        assert (await session.get(K3sCluster, "one")).status == "PROVISIONING"
        assert (await session.get(DroverOperation, "op-one")).status == "RUNNING"
        queued = (await session.scalars(select(DroverJob))).all()
        assert [(job.cluster_id, job.project_id, job.kind) for job in queued] == [("one", "project-a", "provision_agents")]
    assert await snapshot(db, "two") == other

    # The guest repeats the request when the first response is lost.
    assert (await post(token)).status_code == 403
    assert await snapshot(db) == accepted

    # The other project can still finish its own creation.
    assert (await post(await store.create_callback_token("project-b", "two"))).status_code == 200
    async with db() as session:
        assert (await session.get(DroverOperation, "op-two")).status == "RUNNING"


async def test_reported_failure_changes_only_its_cluster(db):
    token = await store.create_callback_token("project-a", "one")
    other = await snapshot(db, "two")
    assert (await post(token, success=False)).status_code == 200
    async with db() as session:
        assert (await session.get(K3sCluster, "one")).status == "ERROR"
        assert (await session.get(DroverOperation, "op-one")).status == "FAILED"
    assert await snapshot(db, "two") == other


async def test_rejections_are_logged_at_a_limited_rate_without_the_token(db, caplog, monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(callback.time, "monotonic", lambda: now[0])
    caplog.set_level(logging.WARNING, logger=callback.__name__)
    for _ in range(3):
        callback._log_rejected_token("192.0.2.1")
    now[0] += callback._REJECTION_LOG_SECONDS
    callback._log_rejected_token("192.0.2.1")
    lines = [r.getMessage() for r in caplog.records if r.name == callback.__name__]
    assert len(lines) == 2
    assert "0 earlier" in lines[0] and "2 earlier" in lines[1]

    caplog.clear()
    now[0] += callback._REJECTION_LOG_SECONDS
    assert (await post("never-issued-token")).status_code == 403
    assert "k3s callback rejected" in caplog.text
    assert "never-issued-token" not in caplog.text
