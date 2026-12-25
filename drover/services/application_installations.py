"""Installation admission and fenced progress, sharing the Drover SQL queue."""

import uuid
from datetime import UTC, datetime

from sqlalchemy import select

from drover.crypto import encrypt_application_inputs
from drover.db import get_session_factory
from drover.models.orm import ApplicationInstallation, DroverJob
from drover.services import execution_safety, operations
from drover.services.application_catalogue import canonical_inputs, input_hash

JOB_KIND = "application_template"
BUSY = frozenset({"PENDING", "INSTALLING", "VERIFYING", "REMOVING"})
PROVISIONING_STATES = ("CREATING", "PROVISIONING")
REFUSED_REMOVAL = frozenset({"application_data_present", "application_external_custom_resources"})
SAFE_ERRORS = frozenset({
    "application_data_present", "application_execution_cancelled", "application_execution_failed",
    "application_external_custom_resources", "application_health_timeout",
    "application_job_mismatch", "application_minimum_capacity", "application_removal_timeout",
    "application_version_unavailable", "chart_checksum_mismatch",
    "chart_download_failed", "chart_identity_mismatch", "cluster_api_unreachable", "cluster_not_active",
    "helm_command_failed", "helm_release_conflict", "helm_release_not_deployed", "helm_release_not_removed",
    "kubeconfig_unavailable", "kubernetes_api_endpoints_missing", "kubernetes_request_failed",
    "namespace_conflict", "namespace_terminating", "unsupported_application_probe", "unsupported_application_template",
})


async def find_installation(session, cluster_id, template_id):
    return await session.scalar(select(ApplicationInstallation).where(
        ApplicationInstallation.cluster_id == cluster_id,
        ApplicationInstallation.template_id == template_id,
    ))


async def queue(session, cluster_id, project_id, row, action, *, request_id=None, delete_data=False):
    from drover.services.jobs import enqueue_job

    now = datetime.now(UTC)
    row.action = action
    row.state = "PENDING" if action == "install" else "REMOVING"
    row.step = "queued"
    row.error_code = None
    row.updated_at = now
    row.finished_at = None
    op = await operations.create_or_get_operation(
        session, project_id=project_id, cluster_id=cluster_id, kind=JOB_KIND, request_id=request_id,
    )
    row.operation_id = op.id
    await enqueue_job(
        cluster_id, project_id, JOB_KIND, {"installation_id": row.id} | ({"delete_data": True} if delete_data else {}),
        operation_id=op.id, request_id=request_id, session=session,
    )
    return row


async def removal_deletes_data(session, row):
    """Whether the caller confirmed data deletion for the installation's latest job."""
    payload = await session.scalar(select(DroverJob.payload_json).where(DroverJob.operation_id == row.operation_id))
    return row.action == "remove" and bool((payload or {}).get("delete_data"))


async def admit_install(session, cluster_id, project_id, template, inputs, *, request_id=None):
    """Call with the cluster row locked (or in the initial creation transaction)."""
    digest = input_hash(inputs)
    row = await find_installation(session, cluster_id, template["id"])
    if (row is not None and row.input_hash == digest and row.template_version == template["version"]
            and row.state == "FAILED" and row.error_code in REFUSED_REMOVAL):
        # The refused removal changed nothing, so the same install only has to be verified again.
        return await queue(session, cluster_id, project_id, row, "install", request_id=request_id)
    if row is not None and row.state != "REMOVED":
        return row if row.input_hash == digest and row.action == "install" else None
    if row is None:
        row = ApplicationInstallation(id=str(uuid.uuid4()), cluster_id=cluster_id, template_id=template["id"],
                                      created_at=datetime.now(UTC))
        session.add(row)
    row.template_version = template["version"]
    row.sealed_inputs = encrypt_application_inputs(canonical_inputs(inputs))
    row.input_hash = digest
    return await queue(session, cluster_id, project_id, row, "install", request_id=request_id)


async def set_progress(row_id, operation_id, state, step):
    factory = get_session_factory()
    async with factory() as session, session.begin():
        await execution_safety.ownership_checkpoint(session)
        row = await session.get(ApplicationInstallation, row_id, with_for_update=True)
        if row is None or row.operation_id != operation_id or row.state not in BUSY:
            raise execution_safety.OwnershipLost("Application job no longer owns installation")
        if (row.state, row.step) == (state, step):
            return
        row.state = state
        row.step = step
        row.error_code = None
        row.updated_at = datetime.now(UTC)
        await operations._append_event_impl(
            session, operation_id, phase="application_progress", payload_json={"state": state, "step": step},
        )


async def mark_failed(session, job, code):
    row = await session.get(ApplicationInstallation, (job.payload_json or {}).get("installation_id"), with_for_update=True)
    if row is not None and row.cluster_id == job.cluster_id and row.operation_id == job.operation_id and row.state in BUSY:
        row.state = "FAILED"
        row.error_code = code
        row.updated_at = row.finished_at = datetime.now(UTC)


async def finish(session, job):
    row = await session.get(ApplicationInstallation, job.payload_json["installation_id"], with_for_update=True)
    if row is None or row.cluster_id != job.cluster_id or row.operation_id != job.operation_id or row.state not in BUSY:
        raise execution_safety.OwnershipLost("application_job_mismatch")
    if (row.state, row.step) not in {("REMOVING", "remove_namespaces"), ("VERIFYING", "health_checks")}:
        raise execution_safety.OwnershipLost("application_job_mismatch")
    row.state = "REMOVED" if row.action == "remove" else "READY"
    row.step = "complete"
    row.updated_at = row.finished_at = datetime.now(UTC)
    if row.state == "REMOVED":
        row.sealed_inputs = None
        row.input_hash = None
    await operations._append_event_impl(
        session, job.operation_id, phase="application_progress", payload_json={"state": row.state, "step": row.step},
    )
