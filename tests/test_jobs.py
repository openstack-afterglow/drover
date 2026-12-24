"""Durable Drover queue ownership, retry, and dispatch contracts."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy.dialects import mysql

from drover.models.orm import DroverJob, DroverOperation, DroverOperationEvent, K3sCluster, K3sNodegroup
from drover.services import jobs

pytestmark = pytest.mark.asyncio
_JOB_ID = "123e4567-e89b-42d3-a456-426614174000"


class _Result:
    def __init__(self, value):
        self.value = value

    def scalar_one_or_none(self):
        return self.value


class _Transaction:
    def __init__(self, session):
        self.session = session

    async def __aenter__(self):
        return self.session

    async def __aexit__(self, *_args):
        return False


class _Session:
    def __init__(self, *, execute_values=(), objects=None):
        self.execute_values = list(execute_values)
        self.objects = objects or {}
        self.added = []
        self.statements = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False

    def begin(self):
        return _Transaction(self)

    def add(self, value):
        self.added.append(value)

    async def execute(self, statement):
        self.statements.append(statement)
        value = self.execute_values.pop(0) if self.execute_values else None
        return _Result(value)

    async def get(self, model, object_id, **_kwargs):
        return self.objects.get((model, object_id))


def _factory(session):
    return lambda: session


async def test_enqueue_persists_supported_job_before_return(monkeypatch):
    session = _Session()
    monkeypatch.setattr(jobs, "get_session_factory", lambda: _factory(session))

    job_id = await jobs.enqueue_job(
        "cluster-1",
        "project-1",
        "scale",
        {"desired_count": 4},
        user_id="user-1",
        username="alice",
    )

    job = [obj for obj in session.added if isinstance(obj, DroverJob)][0]
    assert isinstance(job, DroverJob)
    assert job.id == job_id
    assert job.status == "queued"
    assert job.payload_json == {"desired_count": 4}
    assert job.user_id == "user-1"


async def test_enqueue_rejects_unknown_job_kind(monkeypatch):
    monkeypatch.setattr(jobs, "get_session_factory", lambda: None)
    with pytest.raises(ValueError, match="unsupported Drover job kind"):
        await jobs.enqueue_job("cluster-1", "project-1", "unknown", {})


async def test_stampede_flavor_change_rejects_stale_gpu_identity_before_reservation(monkeypatch):
    cluster = SimpleNamespace(project_id="project-1", deleted_at=None, status="ACTIVE", stampede_enabled=True)
    group = SimpleNamespace(cluster_id="cluster-1", deleted_at=None, role="agent", stampede_enabled=True,
                            flavor_id="new-gpu-flavor", node_count=0, min_size=0, max_size=3, image_id=None,
                            labels={}, taints=[], stampede_state={})
    session = _Session(objects={(K3sCluster, "cluster-1"): cluster, (K3sNodegroup, "group-1"): group})
    session.scalar = AsyncMock(return_value=None)
    monkeypatch.setattr(jobs, "get_session_factory", lambda: _factory(session))
    monkeypatch.setattr("drover.services.operations.create_or_get_operation", AsyncMock(return_value=SimpleNamespace(id="op")))
    monkeypatch.setattr(jobs, "enqueue_job", AsyncMock(return_value="job"))
    reservation = await jobs.enqueue_stampede_job(
        "cluster-1", "project-1", "group-1", direction="up", requested_count=1, expected_node_count=0,
        payload={"flavor_id": "old-gpu-flavor", "gpu_required": True,
                 "flavor_extra_specs": {"gpu_count": "1", "gpu_type": "RTX-3060-LHR"}},
    )
    assert reservation is None
    assert group.node_count == 0
    assert group.stampede_state == {}
    assert session.added == []


async def test_old_worker_cannot_complete_reclaimed_attempt(monkeypatch):
    job = SimpleNamespace(status="running", attempts=2, claimed_at=object(), last_error=None, updated_at=None)
    session = _Session(objects={(DroverJob, "job-1"): job})
    monkeypatch.setattr(jobs, "get_session_factory", lambda: _factory(session))

    assert await jobs._complete("job-1", attempt=1) is False
    assert job.status == "running"


async def test_lease_renewal_is_fenced_to_the_claimed_attempt(monkeypatch):
    claimed_at = datetime.now(UTC)
    job = SimpleNamespace(status="running", attempts=2, claimed_at=claimed_at, updated_at=None)
    session = _Session(objects={(DroverJob, "job-1"): job})
    monkeypatch.setattr(jobs, "get_session_factory", lambda: _factory(session))

    assert await jobs._renew_lease("job-1", attempt=1) is False
    assert job.claimed_at == claimed_at
    assert await jobs._renew_lease("job-1", attempt=2) is True
    assert job.claimed_at is not None


async def test_second_failure_requeues_job(monkeypatch):
    job = SimpleNamespace(status="running", attempts=2, claimed_at=object(), last_error=None, updated_at=None)
    session = _Session(objects={(DroverJob, "job-1"): job})
    monkeypatch.setattr(jobs, "get_session_factory", lambda: _factory(session))

    assert await jobs._retry_or_fail("job-1", attempt=2, error="Nova unavailable") is True
    assert job.status == "queued"
    assert job.last_error == "Nova unavailable"
    assert job.claimed_at is None




async def test_third_failure_terminalizes_job_and_cluster(monkeypatch):
    job = SimpleNamespace(
        id="job-1",
        cluster_id="cluster-1",
        project_id="project-1",
        kind="scale",
        status="running",
        attempts=3,
        claimed_at=object(),
        last_error=None,
        updated_at=None,
    )
    cluster = SimpleNamespace(
        project_id="project-1", deleted_at=None, status="SCALING", status_reason=None, updated_at=None
    )
    session = _Session(objects={(DroverJob, "job-1"): job, (K3sCluster, "cluster-1"): cluster})
    monkeypatch.setattr(jobs, "get_session_factory", lambda: _factory(session))

    assert await jobs._retry_or_fail("job-1", attempt=3, error="quota exceeded") is True
    assert job.status == "failed"
    assert cluster.status == "ERROR"
    assert cluster.status_reason == "quota exceeded"


async def test_claim_reclaims_stale_read_only_jobs_with_skip_locked(monkeypatch):
    job = SimpleNamespace(
        id="job-1",
        cluster_id="cluster-1",
        project_id="project-1",
        kind="reconcile",
        status="running",
        attempts=1,
        claimed_at=datetime.now(UTC) - timedelta(seconds=jobs._LEASE_SECONDS + 1),
        last_error="worker exited",
        payload_json={"desired_count": 2},
        updated_at=None,
    )
    cluster = SimpleNamespace(project_id="project-1", deleted_at=None)
    session = _Session(
        execute_values=[job],
        objects={(K3sCluster, "cluster-1"): cluster},
    )
    monkeypatch.setattr(jobs, "get_session_factory", lambda: _factory(session))

    claimed = await jobs._claim_one()

    assert claimed == ("job-1", 2, "reconcile", "cluster-1", "project-1", {"desired_count": 2})
    assert job.status == "running"
    assert job.attempts == 2
    assert job.claimed_at is not None
    sql = str(session.statements[0].compile(dialect=mysql.dialect())).upper()
    assert "FOR UPDATE SKIP LOCKED" in sql
    assert "DROVER_JOBS.CLAIMED_AT" in sql


async def test_process_failure_is_requeued_with_claimed_attempt(monkeypatch):
    retry = AsyncMock(return_value=True)
    monkeypatch.setattr(
        jobs,
        "_claim_one",
        AsyncMock(return_value=("job-1", 2, "scale", "cluster-1", "project-1", {"desired_count": 3})),
    )
    monkeypatch.setattr(jobs, "_execute_job_direct", AsyncMock(side_effect=RuntimeError("capacity unavailable")))
    monkeypatch.setattr(jobs, "_retry_or_fail", retry)

    assert await jobs.process_one_job() is True
    retry.assert_awaited_once_with("job-1", attempt=2, error="capacity unavailable", inconclusive=False)




async def test_worker_claim_and_success_log_committed_safe_metadata(monkeypatch, caplog):
    job = SimpleNamespace(
        id=_JOB_ID, kind="scale", cluster_id="secret-cluster", project_id="secret-project",
        status="queued", attempts=0, claimed_at=None, last_error=None, updated_at=None,
        payload_json={"password": "secret-payload"}, operation_id=None,
    )
    cluster = SimpleNamespace(project_id="secret-project")
    session = _Session(execute_values=[job], objects={(DroverJob, _JOB_ID): job, (K3sCluster, job.cluster_id): cluster})
    monkeypatch.setattr(jobs, "get_session_factory", lambda: _factory(session))
    monkeypatch.setattr(jobs, "_execute_job_direct", AsyncMock())

    with caplog.at_level(logging.DEBUG, logger="drover.jobs"):
        assert await jobs.process_one_job() is True

    assert job.status == "completed"
    messages = [record.getMessage() for record in caplog.records if record.name == "drover.jobs"]
    assert any(f"kind=scale job_id={_JOB_ID} attempt=1 outcome=success" in message for message in messages)
    assert "Drover job query=mapping(count=2,keys=cluster_id,status)" in messages
    assert "Drover job claimed state=mapping(count=4,keys=attempt,cluster_id,kind,status)" in messages
    assert "Drover job result=mapping(count=2,keys=attempt,status)" in messages
    assert not any("secret" in message or "password" in message for message in messages)


@pytest.mark.parametrize("attempt,expected_status,outcome", [(2, "queued", "retry"), (3, "failed", "error")])
async def test_worker_failure_logs_only_committed_outcome(monkeypatch, caplog, attempt, expected_status, outcome):
    job = SimpleNamespace(
        id=_JOB_ID, kind="scale", cluster_id="secret-cluster", project_id="secret-project",
        status="running", attempts=attempt, claimed_at=object(), last_error=None,
        updated_at=None, operation_id=None,
    )
    cluster = SimpleNamespace(project_id="secret-project", deleted_at=None, status="SCALING", status_reason=None, updated_at=None)
    session = _Session(objects={(DroverJob, _JOB_ID): job, (K3sCluster, job.cluster_id): cluster})
    monkeypatch.setattr(jobs, "get_session_factory", lambda: _factory(session))
    monkeypatch.setattr(
        jobs, "_claim_one", AsyncMock(return_value=(_JOB_ID, attempt, "scale", job.cluster_id, job.project_id, {"token": "secret-payload"})),
    )
    monkeypatch.setattr(jobs, "_execute_job_direct", AsyncMock(side_effect=RuntimeError("secret-exception")))

    with caplog.at_level(logging.DEBUG, logger="drover.jobs"):
        assert await jobs.process_one_job() is True

    assert job.status == expected_status
    assert job.last_error == "secret-exception"
    messages = [record.getMessage() for record in caplog.records if record.name == "drover.jobs"]
    assert any(f"kind=scale job_id={_JOB_ID} attempt={attempt} outcome={outcome}" in message for message in messages)
    assert "Drover job result=mapping(count=2,keys=attempt,status)" in messages
    assert not any("secret" in message or "token" in message for message in messages)
    assert all(record.exc_info is None for record in caplog.records if record.name == "drover.jobs")




@pytest.mark.parametrize("failure", [False, True])
async def test_worker_lost_fence_does_not_log_completion(monkeypatch, caplog, failure):
    job = SimpleNamespace(status="running", attempts=2, claimed_at=object(), last_error=None, updated_at=None)
    session = _Session(objects={(DroverJob, _JOB_ID): job})
    monkeypatch.setattr(jobs, "get_session_factory", lambda: _factory(session))
    monkeypatch.setattr(jobs, "_claim_one", AsyncMock(return_value=(_JOB_ID, 1, "scale", "cluster-1", "project-1", {})))
    execute = AsyncMock(side_effect=RuntimeError("secret-error")) if failure else AsyncMock()
    monkeypatch.setattr(jobs, "_execute_job_direct", execute)

    with caplog.at_level(logging.INFO, logger="drover.jobs"):
        assert await jobs.process_one_job() is True

    assert job.status == "running"
    assert not any("Drover job completion" in record.getMessage() for record in caplog.records)


@pytest.mark.parametrize("missing_evidence", ["server", "kubeconfig", "deleted", "project", None])
async def test_create_completion_requires_provisioned_live_matching_cluster(monkeypatch, missing_evidence):
    now = datetime.now(UTC)
    job = DroverJob(
        id="job-create", project_id="project-1", cluster_id="cluster-1", kind="create",
        status="running", attempts=1, claimed_at=now, operation_id="op-create", payload_json={},
    )
    op = DroverOperation(
        id="op-create", project_id="project-1", cluster_id="cluster-1", kind="create",
        status="RUNNING", created_at=now,
    )
    cluster = K3sCluster(
        id="cluster-1", project_id="other-project" if missing_evidence == "project" else "project-1",
        name="test-cluster", status="ACTIVE",
        server_vm_id=None if missing_evidence == "server" else "server-1",
        kubeconfig_encrypted=None if missing_evidence == "kubeconfig" else "encrypted-config",
        deleted_at=now if missing_evidence == "deleted" else None,
    )
    session = _Session(objects={
        (DroverJob, job.id): job, (DroverOperation, op.id): op, (K3sCluster, cluster.id): cluster,
    })
    monkeypatch.setattr(jobs, "get_session_factory", lambda: _factory(session))

    assert await jobs._complete(job.id, attempt=1) is True
    assert job.status == "completed"
    assert op.status == ("SUCCEEDED" if missing_evidence is None else "RUNNING")
    assert (op.finished_at is not None) is (missing_evidence is None)
    events = [event for event in session.added if isinstance(event, DroverOperationEvent)]
    assert len(events) == 1
    assert events[0].phase == ("job_completed" if missing_evidence is None else "server_boot_ready")
    assert events[0].payload_json["op_status"] == op.status
