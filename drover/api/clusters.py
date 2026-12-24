"""k3s 클러스터 CRUD + SSE 생성 엔드포인트."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import openstack
import asyncio
import hashlib
import json
import logging
import random
import string
import time
import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import Response, StreamingResponse
from openstack.exceptions import ResourceNotFound
from slowapi import Limiter
from slowapi.util import get_remote_address
from sqlalchemy import select
from sqlalchemy.exc import InterfaceError, OperationalError
from starlette.requests import Request

from drover.api.applications import prepare_for_creation
from drover.auth import CacheMode, cache_mode, get_os_conn, get_token_info
from drover.config import get_settings
from drover.db import is_db_available, is_db_configured, mark_db_unhealthy
from drover.models.schemas import (
    CreateK3sClusterRequest,
    K3sAttachInterfaceRequest,
    K3sClusterInfo,
    K3sInterfaceInfo,
    K3sProgressMessage,
    K3sProgressStep,
    SandboxConnectionInfo,
    SandboxConnectionRequest,
    ScaleK3sClusterRequest,
    StampedeMutationResponse,
    StampedeStatusResponse,
)
from drover.policy import authorize
from drover.services import application_installations, nova, operations, resource_policies
from drover.services import jobs as _jobs
from drover.services import store as k3s_cluster
from drover.services.activity import rec
from drover.services.application_catalogue import input_hash
from drover.services.cache import cached_call, invalidate, ttl_normal
from drover.services.cache import invalidation as cache_invalidation
from drover.services.cache import keys as cache_keys
from drover.services.store import ClusterInventoryUnavailable
from drover.utils.ssh_keys import normalize_ssh_public_key

router = APIRouter()
limiter = Limiter(key_func=get_remote_address)
_logger = logging.getLogger(__name__)

_SSE_HEADERS = {
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
    "X-Accel-Buffering": "no",
    "Content-Encoding": "identity",
}


def _rand_suffix(length: int = 5) -> str:
    """K8s 스타일 랜덤 suffix (소문자+숫자). 매 생성마다 고유한 리소스 이름 보장."""
    return "".join(random.choices(string.ascii_lowercase + string.digits, k=length))


def _has_cluster_profile(c: dict) -> bool:
    snapshot = c.get("resource_policy_snapshot")
    return isinstance(snapshot, dict) and bool(snapshot.get("cluster_profile"))


def _tenant_status_reason(reason: str | None) -> str | None:
    # Reconciliation reasons can name security-group rules; profile clusters keep those administrator-only.
    if reason and "security_group" in reason.replace(" ", "_").lower():
        return "Reconciliation failed: managed network resource drift (administrator review required)"
    return reason or None


def _tenant_drift_status(drift: dict | None) -> dict | None:
    if not drift:
        return None
    kept = {k: v for k, v in drift.items() if k not in {"missing", "orphans", "mismatches"}}
    kept["details_hidden"] = True
    return kept


def _cluster_to_info(c: dict, *, admin: bool = False) -> K3sClusterInfo:
    """Build the response model; non-administrators never see network or security-group identifiers of profile clusters."""
    hidden = not admin and _has_cluster_profile(c)
    agent_vm_ids = c.get("agent_vm_ids") or []
    if isinstance(agent_vm_ids, str):
        import json

        try:
            agent_vm_ids = json.loads(agent_vm_ids)
        except Exception:
            agent_vm_ids = []
    return K3sClusterInfo(
        id=c.get("id", ""),
        project_id=c.get("project_id", ""),
        name=c.get("name", ""),
        status=c.get("status", ""),
        status_reason=(_tenant_status_reason(c.get("status_reason")) if hidden else c.get("status_reason") or None),
        server_vm_id=c.get("server_vm_id") or None,
        agent_vm_ids=agent_vm_ids,
        agent_count=int(c.get("agent_count") or 0),
        api_address=c.get("api_address") or None,
        server_ip=c.get("server_ip") or None,
        network_id=None if hidden else (c.get("network_id") or None),
        key_name=c.get("key_name") or None,
        k3s_version=c.get("k3s_version") or None,
        created_at=c.get("created_at") or None,
        updated_at=c.get("updated_at") or None,
        deleted_at=c.get("deleted_at") or None,
        deleted_by_user_id=c.get("deleted_by_user_id") or None,
        deleted_reason=c.get("deleted_reason") or None,
        occm_enabled=bool(c.get("occm_enabled", False)),
        plugins_enabled=c.get("plugins_enabled") or {},
        api_lb_id=c.get("api_lb_id") or None,
        api_fip_id=c.get("api_fip_id") or None,
        api_fip_address=c.get("api_fip_address") or None,
        master_count=int(c.get("master_count") or 1),
        stampede_enabled=bool(c.get("stampede_enabled", False)),
        last_reconciled_at=c.get("last_reconciled_at") or None,
        drift_status=(_tenant_drift_status(c.get("drift_status")) if hidden else c.get("drift_status") or None),
    )


@router.get("", response_model=list[K3sClusterInfo])
async def list_k3s_clusters(
    token_info: dict = Depends(get_token_info),
    include_deleted: bool = Query(default=False),
    cm: CacheMode = Depends(cache_mode),
):
    project_id = token_info["project_id"]
    authorize("drover:clusters:list", {"project_id": project_id}, token_info)
    # An open SQL breaker is authoritative even when a previous list is cached.
    if is_db_configured() and not is_db_available():
        raise HTTPException(status_code=503, detail="Cluster inventory unavailable")
    sub = "all" if include_deleted else None
    cache_key = cache_keys.project_key("k3s", project_id, "clusters", sub=sub)

    async def _fetch():
        clusters = await k3s_cluster.list_clusters(project_id, include_deleted=include_deleted)
        return [_cluster_to_info(c) for c in clusters]

    try:
        return await cached_call(cache_key, ttl_normal(), _fetch, enabled=cm.enabled, refresh=cm.refresh)
    except ClusterInventoryUnavailable:
        raise HTTPException(status_code=503, detail="Cluster inventory unavailable") from None
    except (OperationalError, InterfaceError):
        _logger.warning("k3s cluster inventory database unavailable", exc_info=True)
        mark_db_unhealthy()
        raise HTTPException(status_code=503, detail="Cluster inventory unavailable") from None


@router.get("/{cluster_id}", response_model=K3sClusterInfo)
async def get_k3s_cluster(
    cluster_id: str,
    token_info: dict = Depends(get_token_info),
    cm: CacheMode = Depends(cache_mode),
):
    project_id = token_info["project_id"]
    authorize("drover:clusters:get", {"project_id": project_id}, token_info)
    cache_key = cache_keys.project_key("k3s", project_id, "clusters", sub=cluster_id)

    async def _fetch():
        cluster = await k3s_cluster.get_cluster(project_id, cluster_id)
        if not cluster:
            raise HTTPException(status_code=404, detail="클러스터를 찾을 수 없습니다")
        return _cluster_to_info(cluster)

    return await cached_call(cache_key, ttl_normal(), _fetch, enabled=cm.enabled, refresh=cm.refresh)


@router.get("/{cluster_id}/kubeconfig", operation_id="download_kubeconfig")
async def download_kubeconfig(
    request: Request,
    cluster_id: str,
    token_info: dict = Depends(get_token_info),
    cm: CacheMode = Depends(cache_mode),
    grade: Literal["user", "editor", "admin"] = Query(default="user"),
):
    """Return an uncached grade-specific credential; certificates require access_admin."""
    from drover.services import credentials

    project_id = token_info.get("project_id")
    credentials.workload_namespace(project_id, token_info.get("user_id"))
    if credentials._expiry(token_info.get("expires_at")) <= datetime.now(UTC):
        raise HTTPException(401, "Token expired")
    rule = {"user": "drover:access:read", "editor": "drover:workloads:write", "admin": "drover:access:admin"}[grade]
    authorize(rule, {"project_id": project_id}, token_info)
    cluster = await k3s_cluster.get_cluster(project_id, cluster_id)
    if not cluster or cluster.get("project_id") != project_id:
        raise HTTPException(404, "Cluster not found")
    headers = {"Cache-Control": "no-store", "Pragma": "no-cache"}
    if grade == "admin":
        try:
            kubeconfig = await k3s_cluster.get_kubeconfig(project_id, cluster_id)
        except Exception:
            raise HTTPException(502, "Cluster credential retrieval failed") from None
        if not kubeconfig:
            raise HTTPException(404, "Cluster credentials are not ready")
    else:
        issued = await credentials.issue_kubeconfig(cluster_id, token_info, grade=grade)
        kubeconfig = issued.kubeconfig
        headers["X-Credential-Expires-At"] = issued.expires_at.isoformat()
        headers["X-Workload-Namespace"] = issued.namespace
    cluster_name = cluster.get("name", cluster_id)
    headers["Content-Disposition"] = f'attachment; filename="kubeconfig-{cluster_id}.yaml"'

    # audit log — HEAD 는 보통 브라우저 사전 요청이라 GET 일 때만 기록
    if request.method == "GET":
        try:
            from drover.rate_limit import _get_real_ip

            source_ip = _get_real_ip(request)
            await rec(
                token_info,
                None,
                resource_type="k3s_cluster",
                action="kubeconfig_download",
                resource_id=cluster_id,
                resource_name=cluster_name,
                extra={"source_ip": source_ip, "credential_grade": grade},
            )
        except Exception:
            _logger.warning("kubeconfig 다운로드 audit 기록 실패", exc_info=True)

    return Response(
        content=kubeconfig,
        media_type="application/yaml",
        headers=headers,
    )


@router.head("/{cluster_id}/kubeconfig", operation_id="head_kubeconfig")
async def head_kubeconfig(
    request: Request,
    cluster_id: str,
    token_info: dict = Depends(get_token_info),
    cm: CacheMode = Depends(cache_mode),
    grade: Literal["user", "editor", "admin"] = Query(default="user"),
):
    """Authorize metadata only: HEAD never reads, decrypts, or issues credentials."""
    from drover.services import credentials

    project_id = token_info.get("project_id")
    credentials.workload_namespace(project_id, token_info.get("user_id"))
    if credentials._expiry(token_info.get("expires_at")) <= datetime.now(UTC):
        raise HTTPException(401, "Token expired")
    rule = {"user": "drover:access:read", "editor": "drover:workloads:write", "admin": "drover:access:admin"}[grade]
    authorize(rule, {"project_id": project_id}, token_info)
    cluster = await k3s_cluster.get_cluster(project_id, cluster_id)
    if not cluster or cluster.get("project_id") != project_id:
        raise HTTPException(404, "Cluster not found")
    return Response(media_type="application/yaml", headers={"Cache-Control": "no-store", "Pragma": "no-cache"})


def compute_request_hash(req: CreateK3sClusterRequest) -> str:
    data = req.model_dump(mode="json")
    # An unset profile must not change the hash of requests made before the field existed (idempotent replay).
    if data.get("profile") is None:
        data.pop("profile", None)
    if req.application_template is None:
        data.pop("application_template", None)
    else:
        data["application_template"] = {
            "id": req.application_template.id, "input_hash": input_hash(req.application_template.inputs),
        }
    canonical_json = json.dumps(data, sort_keys=True)
    return hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()


def _map_phase_to_step(phase: str) -> K3sProgressStep:
    try:
        return K3sProgressStep(phase)
    except ValueError:
        if phase == "job_enqueued":
            return K3sProgressStep.SECURITY_GROUP
        if phase == "waiting_callback":
            return K3sProgressStep.WAITING_CALLBACK
        if phase == "completed":
            return K3sProgressStep.COMPLETED
        if phase == "failed":
            return K3sProgressStep.FAILED
        return K3sProgressStep.SERVER_CREATING

_DELETE_PROGRESS_BY_STEP = {
    K3sProgressStep.DELETE_INIT: 5,
    K3sProgressStep.DELETE_K8S_NODES: 15,
    K3sProgressStep.DELETE_AGENT_VMS: 35,
    K3sProgressStep.DELETE_LB_CLEANUP: 50,
    K3sProgressStep.DELETE_SERVER_VM: 70,
    K3sProgressStep.DELETE_SECURITY_GROUP: 85,
    K3sProgressStep.DELETE_APP_CREDENTIAL: 95,
    K3sProgressStep.DELETE_RECORD: 98,
    K3sProgressStep.COMPLETED: 100,
}


async def _enqueue_cluster_delete(
    request: Request,
    cluster_id: str,
    project_id: str,
    token_info: dict,
    conn: openstack.connection.Connection,
) -> str | None:
    """Atomically persist a delete job and DELETING state; return its operation ID."""
    from drover.api.delegated import admitted_operation
    from drover.db import get_session_factory
    from drover.models.orm import K3sCluster
    from drover.services import cluster_authority, delegation

    factory = get_session_factory()
    if factory is None:
        raise HTTPException(status_code=503, detail="Durable job storage is unavailable")
    operation_id: str | None = None

    async def locked_cluster(session):
        stmt = select(K3sCluster).where(
            K3sCluster.id == cluster_id,
            K3sCluster.project_id == project_id,
        ).with_for_update()
        return (await session.execute(stmt)).scalar_one_or_none()

    # Repeated UI requests attach to the existing durable operation instead of
    # creating another delete job.
    async with factory() as session, session.begin():
        cluster = await locked_cluster(session)
        if cluster is None:
            raise HTTPException(status_code=404, detail="클러스터를 찾을 수 없습니다")
        if cluster.deleted_at is not None:
            return None
        active = await operations.get_active_operation(session, cluster_id, kind="delete")
        if active is not None:
            operation_id = active.id
            if cluster.status != "DELETING":
                cluster.status = "DELETING"
                cluster.updated_at = datetime.now(UTC)

    if operation_id is None:
        request_id = getattr(request.state, "correlation_id", None) or request.headers.get("x-openstack-request-id")
        async with (
            admitted_operation(
                token_info, project_id=project_id, cluster_id=cluster_id, action=delegation.ACTION_DELETE
            ) as admitted,
            factory() as session,
            session.begin(),
        ):
            cluster = await locked_cluster(session)
            if cluster is None:
                raise HTTPException(status_code=404, detail="클러스터를 찾을 수 없습니다")
            if cluster.deleted_at is not None:
                return None
            active = await operations.get_active_operation(session, cluster_id, kind="delete")
            if active is not None:
                operation_id = active.id
                if cluster.status != "DELETING":
                    cluster.status = "DELETING"
                    cluster.updated_at = datetime.now(UTC)
            else:
                await _jobs.enqueue_job(
                    cluster_id=cluster_id,
                    project_id=project_id,
                    kind="delete",
                    payload={
                        "user_id": token_info.get("user_id"),
                        "username": token_info.get("username"),
                    },
                    user_id=token_info.get("user_id"),
                    username=token_info.get("username"),
                    request_id=request_id,
                    session=session,
                    delegation=admitted,
                )
                active = await operations.get_active_operation(session, cluster_id, kind="delete")
                if active is None:
                    raise RuntimeError("Durable delete job has no operation")
                operation_id = active.id
                cluster.status = "DELETING"
                cluster.updated_at = datetime.now(UTC)

    try:
        await cluster_authority.retire_owned(
            conn,
            cluster_id=cluster_id,
            owner_user_id=token_info.get("user_id") or "",
            states=("staged", "active", "retiring"),
        )
    except Exception:
        _logger.warning("k3s cluster %s: caller-owned credential revocation deferred to owner", cluster_id)
    return operation_id


async def _delete_operation_progress(operation_id: str, cluster_id: str) -> AsyncGenerator[str, None]:
    """Replay persisted deletion operation events; disconnecting never cancels the worker job."""
    started = time.monotonic()
    last_sequence = 0
    last_step = K3sProgressStep.DELETE_INIT
    last_progress = 5
    terminal_event_seen = False
    yield ": " + " " * 2048 + "\n\n"

    while True:
        events = await operations.get_operation_events(None, operation_id, since_sequence=last_sequence)
        for event in events:
            last_sequence = max(last_sequence, event.sequence)
            payload = event.payload_json if isinstance(event.payload_json, dict) else {}
            error = payload.get("error")
            if event.phase == "job_failed":
                step = K3sProgressStep.FAILED
                progress = 0
                terminal_event_seen = True
            elif event.phase == "job_completed":
                step = K3sProgressStep.COMPLETED
                progress = 100
                terminal_event_seen = True
            elif event.phase == "job_attempt_failed":
                step = last_step
                progress = last_progress
            elif event.phase == "job_enqueued":
                step = K3sProgressStep.DELETE_INIT
                progress = _DELETE_PROGRESS_BY_STEP[step]
            else:
                step = _map_phase_to_step(event.phase)
                if step not in _DELETE_PROGRESS_BY_STEP and step != K3sProgressStep.FAILED:
                    continue
                progress = int(payload.get("progress", _DELETE_PROGRESS_BY_STEP.get(step, last_progress)))
                if step in {K3sProgressStep.COMPLETED, K3sProgressStep.FAILED}:
                    terminal_event_seen = True
            last_step, last_progress = step, progress
            message = event.message or ""
            if event.phase == "job_enqueued":
                message = "클러스터 삭제 작업이 대기열에 등록되었습니다"
            msg = K3sProgressMessage(
                step=step,
                progress=progress,
                message=message,
                cluster_id=cluster_id,
                operation_id=operation_id,
                sequence=event.sequence,
                error=error,
                elapsed_seconds=round(time.monotonic() - started, 1),
            )
            yield f"data: {msg.model_dump_json()}\n\n"

        operation = await operations.get_operation(None, operation_id)
        if operation is None:
            final_step = K3sProgressStep.FAILED
            final_progress = 0
            final_message = "삭제 작업 상태를 조회할 수 없습니다"
            final_error = final_message
            terminal = True
        elif operation.status in {"SUCCEEDED", "FAILED", "CANCELLED"}:
            terminal = True
            if not terminal_event_seen:
                final_step = (
                    K3sProgressStep.COMPLETED
                    if operation.status == "SUCCEEDED"
                    else K3sProgressStep.FAILED
                )
                final_progress = 100 if operation.status == "SUCCEEDED" else 0
                final_message = (
                    "클러스터 삭제 완료"
                    if operation.status == "SUCCEEDED"
                    else operation.error or "클러스터 삭제 작업이 실패했습니다"
                )
                final_error = None if operation.status == "SUCCEEDED" else operation.error
        else:
            terminal = False

        if terminal:
            if not terminal_event_seen or operation is None:
                msg = K3sProgressMessage(
                    step=final_step,
                    progress=final_progress,
                    message=final_message,
                    cluster_id=cluster_id,
                    operation_id=operation_id,
                    error=final_error,
                    elapsed_seconds=round(time.monotonic() - started, 1),
                )
                yield f"data: {msg.model_dump_json()}\n\n"
            break
        await asyncio.sleep(0.1)

@router.post("/async")
@limiter.limit("5/minute")
async def create_k3s_cluster_async(
    request: Request,
    req: CreateK3sClusterRequest,
    conn: openstack.connection.Connection = Depends(get_os_conn),
    token_info: dict = Depends(get_token_info),
):
    """k3s 클러스터 생성 — SSE 스트리밍 진행률 반환."""
    project_id = conn._afterglow_project_id
    authorize("drover:clusters:create", {"project_id": project_id}, token_info)
    if req.key_name:
        # Node SSH can read the stored K3s administrator certificate/key.
        authorize("drover:access:admin", {"project_id": project_id}, token_info)

    if req.application_template:
        authorize("drover:clusters:scale", {"project_id": project_id}, token_info)

    idempotency_key = request.headers.get("idempotency-key") or request.headers.get("Idempotency-Key")
    req_hash = compute_request_hash(req)

    existing_op = None
    if idempotency_key:
        existing_op = await operations.get_operation_by_idempotency_key(None, project_id, idempotency_key)
        if existing_op:
            if existing_op.request_hash != req_hash:
                raise HTTPException(
                    status_code=409,
                    detail=f"Idempotency key {idempotency_key!r} reused with a different request hash",
                )
            cluster_id = existing_op.cluster_id
            operation_id = existing_op.id

    if not existing_op:
        # Apply template defaults before resolving any policy. Explicit request
        # values retain precedence over the template and administrator defaults.
        _template_snapshot: dict | None = None
        template_default_image_id: str | None = None
        if req.template_id:
            from drover.services import template as _tmpl_svc

            _tmpl = await _tmpl_svc.get_template(req.template_id)
            if not _tmpl:
                raise HTTPException(status_code=400, detail=f"템플릿을 찾을 수 없습니다: {req.template_id}")
            _template_snapshot = dict(_tmpl)
            if req.agent_count == 1 and _tmpl.get("default_node_count") is not None:
                req = req.model_copy(update={"agent_count": _tmpl["default_node_count"]})
            if not req.agent_flavor_id and _tmpl.get("default_agent_flavor_id"):
                req = req.model_copy(update={"agent_flavor_id": _tmpl["default_agent_flavor_id"]})
            if req.os_type == "ubuntu" and _tmpl.get("os_type") and _tmpl["os_type"] != "ubuntu":
                req = req.model_copy(update={"os_type": _tmpl["os_type"]})
            template_default_image_id = _tmpl.get("default_image_id") or None

        app_spec = prepare_for_creation(
            req.application_template, servers=req.master_count, agents=req.agent_count,
        ) if req.application_template else None

        from drover.services.resource_policies import validate_existing_selection
        from drover.services.resource_policy_store import (
            ResourcePolicyStorageUnavailable,
            RuntimeSettingValidationError,
            get_cluster_profile,
            get_policy_snapshot,
            get_required_runtime_setting,
            resolve_policy_snapshot,
        )

        os_type = req.os_type
        image_policy_key = "k3s.fcos_image" if os_type == "fcos" else "k3s.server_image"
        try:
            policy_snapshot = await resolve_policy_snapshot(
                conn=conn,
                keys=(
                    image_policy_key,
                    "k3s.server_flavor",
                    "k3s.default_agent_flavor",
                    "k3s.volume_availability_zone",
                ),
            )
        except ResourcePolicyStorageUnavailable as exc:
            raise HTTPException(status_code=503, detail="resource policy storage is unavailable") from exc

        server_image_id = policy_snapshot[image_policy_key]["id"]
        server_flavor_id = policy_snapshot["k3s.server_flavor"]["id"]
        policy_snapshot["k3s.volume_availability_zone"]["id"]

        if req.agent_flavor_id:
            agent_selection = await validate_existing_selection(conn, "k3s.default_agent_flavor", req.agent_flavor_id)
            agent_flavor_id = agent_selection["id"]
            policy_snapshot["k3s.default_agent_flavor"] = {"id": agent_selection["id"], "name": agent_selection["name"]}
        else:
            agent_flavor_id = policy_snapshot["k3s.default_agent_flavor"]["id"]

        if req.agent_count > 0 and not agent_flavor_id:
            raise HTTPException(
                status_code=503, detail="에이전트 플레이버가 설정되지 않았습니다. 관리자에게 문의하세요."
            )

        agent_image_snapshot = dict(policy_snapshot[image_policy_key])
        if template_default_image_id:
            agent_image = await validate_existing_selection(conn, image_policy_key, template_default_image_id)
            agent_image["id"]
            agent_image_snapshot = {"id": agent_image["id"], "name": agent_image["name"]}
        policy_snapshot["effective_agent_image"] = agent_image_snapshot

        optional_policy_keys = (
            "k3s.occm_floating_network",
            "k3s.occm_public_network",
            "k3s.lb_subnet",
            "k3s.api_lb_vip_network",
            "k3s.api_lb_floating_network",
            "k3s.octavia_ingress_floating_network",
        )
        stored_optional = await get_policy_snapshot(optional_policy_keys)
        for optional_key, stored_selection in stored_optional.items():
            if stored_selection is None:
                continue
            selection = await validate_existing_selection(conn, optional_key, stored_selection["id"])
            policy_snapshot[optional_key] = {"id": selection["id"], "name": selection["name"]}

        cluster_profile: dict | None = None
        if req.profile:
            if req.network_id or req.allowed_cidrs is not None:
                raise HTTPException(
                    status_code=400,
                    detail="A profile supplies the network and every ingress CIDR set; omit network_id and allowed_cidrs",
                )
            try:
                cluster_profile = await get_cluster_profile(req.profile)
            except ResourcePolicyStorageUnavailable as exc:
                raise HTTPException(status_code=503, detail="resource policy storage is unavailable") from exc
            except RuntimeSettingValidationError as exc:
                raise HTTPException(status_code=503, detail="Cluster profile policy is invalid") from exc
            if cluster_profile is None:
                raise HTTPException(status_code=400, detail="Requested cluster profile is not defined")
        if cluster_profile is not None:
            try:
                selected_network = await validate_existing_selection(
                    conn, "k3s.default_network", cluster_profile["network_id"]
                )
            except (resource_policies.ResourcePolicyValidationError, ResourceNotFound) as exc:
                raise HTTPException(status_code=503, detail="Cluster profile network is missing or stale") from exc
            except Exception as exc:
                raise HTTPException(status_code=503, detail="OpenStack network lookup is unavailable") from exc
        elif req.network_id:
            if not req.network_id.strip():
                raise HTTPException(status_code=400, detail="Requested network is unavailable or is not external")
            try:
                selected_network = await validate_existing_selection(conn, "k3s.default_network", req.network_id)
            except (resource_policies.ResourcePolicyValidationError, ResourceNotFound) as exc:
                raise HTTPException(status_code=400, detail="Requested network is unavailable or is not external") from exc
            except Exception as exc:
                raise HTTPException(status_code=503, detail="OpenStack network lookup is unavailable") from exc
        else:
            try:
                selected_network = (
                    await resolve_policy_snapshot(conn=conn, keys=("k3s.default_network",))
                )["k3s.default_network"]
            except ResourcePolicyStorageUnavailable as exc:
                raise HTTPException(status_code=503, detail="resource policy storage is unavailable") from exc
            except (resource_policies.ResourcePolicyValidationError, ResourceNotFound) as exc:
                raise HTTPException(status_code=503, detail="Default network policy is missing or stale") from exc
            except Exception as exc:
                raise HTTPException(status_code=503, detail="OpenStack network lookup is unavailable") from exc
        network_id = selected_network["id"]
        policy_snapshot["k3s.default_network"] = {"id": network_id, "name": selected_network["name"]}
        if cluster_profile is not None:
            policy_snapshot["cluster_profile"] = {"name": req.profile, **cluster_profile}
        ssh_public_key = None
        if req.key_name:
            try:
                keypair = await asyncio.to_thread(conn.compute.find_keypair, req.key_name)
            except Exception as exc:
                raise HTTPException(status_code=503, detail="SSH keypair lookup is temporarily unavailable") from exc
            if not keypair:
                raise HTTPException(status_code=400, detail=f"SSH keypair not found: {req.key_name}")
            try:
                ssh_public_key = normalize_ssh_public_key(keypair.public_key or "")
            except ValueError as exc:
                raise HTTPException(status_code=400, detail="SSH keypair has an invalid public key") from exc

        k3s_version = await get_required_runtime_setting("k3s.version")

        from drover.services.neutron import SecurityGroupQuotaExceeded
        from drover.services.provisioner import preflight_cluster_security_group

        try:
            # A keyed request can overlap another admission after both initial
            # lookups missed. Its own refusal cannot prove the shared key has
            # no operation; do not mint an authoritative absence marker.
            await preflight_cluster_security_group(conn, project_id, req.allowed_cidrs, cluster_profile)
        except SecurityGroupQuotaExceeded as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    **({} if idempotency_key else {"code": "drover_pre_admission_refused"}),
                    "reason": "security_group_quota_exceeded",
                    "message": str(exc),
                    "quota": exc.budget,
                },
            ) from exc
        except Exception as exc:
            raise HTTPException(
                status_code=503,
                detail={
                    **({} if idempotency_key else {"code": "drover_pre_admission_refused"}),
                    "reason": "security_group_quota_unavailable",
                    "project_id": project_id,
                    "message": (
                        "Neutron security-group quota or default-rule budget is unavailable; "
                        "check the existing idempotency receipt before resubmitting"
                        if idempotency_key else
                        "Neutron security-group quota or default-rule budget is unavailable; no creation was queued"
                    ),
                },
            ) from exc

        cluster_id = str(uuid.uuid4())
        now = datetime.now(UTC).isoformat()
        _creator_user_id = conn._afterglow_user_id if hasattr(conn, "_afterglow_user_id") else None
        _creator_username = None
        if token_info and isinstance(token_info, dict):
            _creator_user_id = _creator_user_id or token_info.get("user_id")
            _creator_username = token_info.get("username")

        cluster_data = {
            "name": req.name,
            "status": "CREATING",
            "status_reason": "",
            "server_vm_id": None,
            "agent_vm_ids": [],
            "agent_count": req.agent_count,
            "server_flavor_id": server_flavor_id,
            "agent_flavor_id": agent_flavor_id,
            "server_image_id": server_image_id,
            "default_agent_image_id": agent_image_snapshot.get("id"),
            "network_id": network_id,
            "security_group_id": None,
            "server_ip": "",
            "api_address": "",
            "key_name": req.key_name or "",
            "ssh_public_key": ssh_public_key,
            "k3s_version": k3s_version,
            "occm_enabled": False,
            "plugins_enabled": None,
            "created_by_user_id": _creator_user_id or "",
            "created_by_username": _creator_username or "",
            "created_at": now,
            "updated_at": now,
            "master_count": req.master_count,
            "os_type": os_type,
            "template_id": req.template_id or None,
            "template_snapshot": _template_snapshot,
            "resource_policy_snapshot": policy_snapshot,
            "stampede_enabled": req.stampede_enabled,
            "allowed_cidrs": req.allowed_cidrs,
        }

        from drover.api.delegated import admitted_operation, issue_credentials
        from drover.db import get_session_factory
        from drover.services import cluster_authority, delegation
        from drover.services import plugins as k3s_plugins

        request_id = getattr(request.state, "correlation_id", None) or request.headers.get("x-openstack-request-id")
        job_payload = dict(cluster_data)
        guest_plugins = cluster_authority.guest_plugin_names(
            k3s_plugins.with_resource_policy_snapshot(get_settings(), policy_snapshot)
        )
        purposes = [cluster_authority.CONTROL] + ([cluster_authority.GUEST] if guest_plugins else [])
        factory = get_session_factory()
        if factory is None:
            raise HTTPException(status_code=503, detail="Durable job storage is unavailable")

        # The requester's own trust drives creation; its restricted credentials grant the cluster continuous
        # authority. Nothing is created for a service or manager identity.
        async with admitted_operation(
            token_info, project_id=project_id, cluster_id=cluster_id, action=delegation.ACTION_CREATE
        ) as admitted:
            issued = await issue_credentials(
                conn, token_info, project_id=project_id, cluster_id=cluster_id, generation=1, purposes=purposes
            )
            try:
                await k3s_cluster.create_cluster_record(project_id, cluster_id, cluster_data)
                async with factory() as session, session.begin():
                    cluster_authority.add_generation(
                        session, cluster_id=cluster_id, project_id=project_id, generation=1, issued=issued,
                        state="active", operation_id=None, guest_plugins=guest_plugins,
                    )
                    await _jobs.enqueue_job(
                        cluster_id=cluster_id,
                        project_id=project_id,
                        kind="create",
                        payload=job_payload,
                        user_id=_creator_user_id,
                        username=_creator_username,
                        request_id=request_id,
                        idempotency_key=idempotency_key,
                        request_hash=req_hash,
                        op_kind="create",
                        session=session,
                        delegation=admitted,
                    )
                    if app_spec:
                        await application_installations.admit_install(
                            session, cluster_id, project_id, *app_spec, request_id=request_id,
                        )
            except BaseException:
                await cluster_authority.discard_issued(conn, issued)
                raise

        try:
            await invalidate(f"afterglow:k3s:{project_id}:*")
            await cache_invalidation.invalidate_mutation_count("k3s", project_id)
        except Exception:
            pass

        active_op = await operations.get_active_operation(None, cluster_id, kind="create")
        operation_id = active_op.id if active_op else ""

    async def progress_generator() -> AsyncGenerator[str, None]:
        _start_time = time.monotonic()
        yield ": " + " " * 2048 + "\n\n"

        seen_sequences = set()
        while True:
            events = await operations.get_operation_events(None, operation_id)
            for ev in events:
                if ev.sequence in seen_sequences:
                    continue
                seen_sequences.add(ev.sequence)
                elapsed = round(time.monotonic() - _start_time, 1)

                pj = ev.payload_json if isinstance(ev.payload_json, dict) else {}
                step_val = pj.get("step") or ev.phase
                step = _map_phase_to_step(step_val)
                progress = pj.get("progress") if "progress" in pj else 10
                msg = ev.message or ""
                error = pj.get("error")

                progress_msg = K3sProgressMessage(
                    step=step,
                    progress=progress,
                    message=msg,
                    cluster_id=cluster_id,
                    operation_id=operation_id,
                    sequence=ev.sequence,
                    error=error,
                    elapsed_seconds=elapsed,
                )
                yield f"data: {progress_msg.model_dump_json()}\n\n"

            op = await operations.get_operation(None, operation_id)
            if op and op.status in {"WAITING_CALLBACK", "SUCCEEDED", "FAILED", "CANCELLED"}:
                final_events = await operations.get_operation_events(None, operation_id)
                for ev in final_events:
                    if ev.sequence in seen_sequences:
                        continue
                    seen_sequences.add(ev.sequence)
                    elapsed = round(time.monotonic() - _start_time, 1)
                    pj = ev.payload_json if isinstance(ev.payload_json, dict) else {}
                    step_val = pj.get("step") or ev.phase
                    step = _map_phase_to_step(step_val)
                    progress = pj.get("progress") if "progress" in pj else 10
                    msg = ev.message or ""
                    error = pj.get("error")

                    progress_msg = K3sProgressMessage(
                        step=step,
                        progress=progress,
                        message=msg,
                        cluster_id=cluster_id,
                        operation_id=operation_id,
                        sequence=ev.sequence,
                        error=error,
                        elapsed_seconds=elapsed,
                    )
                    yield f"data: {progress_msg.model_dump_json()}\n\n"
                break
            await asyncio.sleep(0.1)

    return StreamingResponse(
        progress_generator(),
        media_type="text/event-stream",
        headers=_SSE_HEADERS,
    )


@router.patch("/{cluster_id}/scale")
@limiter.limit("10/minute")
async def scale_k3s_cluster(
    request: Request,
    cluster_id: str,
    req: ScaleK3sClusterRequest,
    token_info: dict = Depends(get_token_info),
):
    """에이전트 수 변경. 현재 ACTIVE 상태에서만 허용."""
    project_id = token_info["project_id"]
    authorize("drover:clusters:scale", {"project_id": project_id}, token_info)
    cluster = await k3s_cluster.get_cluster(project_id, cluster_id)
    if not cluster:
        raise HTTPException(status_code=404, detail="클러스터를 찾을 수 없습니다")
    if cluster["status"] != "ACTIVE":
        raise HTTPException(status_code=409, detail="ACTIVE 상태의 클러스터만 스케일링할 수 있습니다")

    current_agent_ids: list[str] = cluster.get("agent_vm_ids") or []
    if isinstance(current_agent_ids, str):
        import json as _json

        try:
            current_agent_ids = _json.loads(current_agent_ids)
        except Exception:
            current_agent_ids = []

    desired = req.agent_count
    current = len(current_agent_ids)

    if desired == current:
        return {"message": "변경 없음", "agent_count": current}

    from drover.api.delegated import admitted_operation
    from drover.services import delegation

    async with admitted_operation(
        token_info, project_id=project_id, cluster_id=cluster_id, action=delegation.ACTION_SCALE
    ) as admitted:
        await _jobs.enqueue_job(
            cluster_id=cluster_id,
            project_id=project_id,
            kind="scale",
            payload={"desired_count": desired},
            user_id=token_info.get("user_id"),
            username=token_info.get("username"),
            delegation=admitted,
        )
    await k3s_cluster.update_cluster_status(project_id, cluster_id, "SCALING")
    try:
        await invalidate(f"afterglow:k3s:{project_id}:*")
        await cache_invalidation.invalidate_mutation_count("k3s", project_id)
    except Exception:
        pass
    await rec(
        token_info,
        None,
        resource_type="k3s_cluster",
        action="scale",
        resource_id=cluster_id,
        extra={"desired_count": desired},
    )
    return {"message": f"스케일링 시작: {current} → {desired}", "agent_count": desired}


@router.post("/{cluster_id}/sandbox-connection", response_model=SandboxConnectionInfo,
             operation_id="issue_sandbox_connection")
@limiter.limit("30/minute")
async def issue_sandbox_connection(
    request: Request,
    cluster_id: str,
    body: SandboxConnectionRequest,
    response: Response,
    token_info: dict = Depends(get_token_info),
):
    """Prepare the sandbox namespace and return a short-lived least-privilege connection.

    The bearer token is never cached or stored; every call returns a fresh one.
    """
    from drover.services import sandbox_connection

    issued = await sandbox_connection.issue_sandbox_connection(
        cluster_id, token_info, deployment_id=body.deployment_id, pool_name=body.pool_name,
        runtime_class_name=body.runtime_class_name,
    )
    response.headers["Cache-Control"] = "no-store"
    response.headers["Pragma"] = "no-cache"
    _logger.info("Sandbox connection issued cluster=%s namespace=%s expires_at=%s",
                 cluster_id, issued.namespace, issued.expires_at.isoformat())
    # The credential can read and create Secrets in its namespace, so every issuance is
    # audited like a kubeconfig download. Best effort: a failed audit write must not
    # turn a successful issuance into an error, and the token is never recorded.
    try:
        from drover.rate_limit import _get_real_ip

        await rec(
            token_info,
            None,
            resource_type="k3s_cluster",
            action="sandbox_connection_issue",
            resource_id=cluster_id,
            resource_name=issued.namespace,
            extra={"source_ip": _get_real_ip(request), "namespace": issued.namespace,
                   "deployment_id": body.deployment_id, "pool_name": body.pool_name,
                   "runtime_class_name": issued.runtime_class_name,
                   "expires_at": issued.expires_at.isoformat()},
        )
    except Exception:
        _logger.warning("sandbox connection audit 기록 실패", exc_info=True)
    return SandboxConnectionInfo(
        server=issued.server, ca_pem=issued.ca_pem, namespace=issued.namespace, namespace_uid=issued.namespace_uid,
        service_account=issued.service_account, token=issued.token, expires_at=issued.expires_at,
        runtime_class_name=issued.runtime_class_name,
    )


@router.delete("/{cluster_id}", status_code=204)
@limiter.limit("5/minute")
async def delete_k3s_cluster(
    request: Request,
    cluster_id: str,
    conn: openstack.connection.Connection = Depends(get_os_conn),
    token_info: dict = Depends(get_token_info),
):
    """Persist a durable cluster-deletion job and return after it is queued."""
    project_id = conn._afterglow_project_id
    authorize("drover:clusters:delete", {"project_id": project_id}, token_info)
    cluster = await k3s_cluster.get_cluster(project_id, cluster_id)
    if not cluster:
        raise HTTPException(status_code=404, detail="클러스터를 찾을 수 없습니다")
    if cluster.get("deleted_at"):
        return

    try:
        await invalidate(f"afterglow:k3s:{project_id}:*")
        await cache_invalidation.invalidate_mutation_count("k3s", project_id)
    except Exception:
        pass

    await _enqueue_cluster_delete(request, cluster_id, project_id, token_info, conn)


@router.post("/{cluster_id}/delete-async")
@limiter.limit("5/minute")
async def delete_k3s_cluster_async(
    request: Request,
    cluster_id: str,
    conn: openstack.connection.Connection = Depends(get_os_conn),
    token_info: dict = Depends(get_token_info),
):
    """Queue durable deletion and stream persisted operation progress."""
    project_id = conn._afterglow_project_id
    authorize("drover:clusters:delete", {"project_id": project_id}, token_info)
    cluster = await k3s_cluster.get_cluster(project_id, cluster_id)
    if not cluster:
        raise HTTPException(status_code=404, detail="클러스터를 찾을 수 없습니다")

    try:
        await invalidate(f"afterglow:k3s:{project_id}:*")
        await cache_invalidation.invalidate_mutation_count("k3s", project_id)
    except Exception:
        pass

    operation_id = await _enqueue_cluster_delete(request, cluster_id, project_id, token_info, conn)
    if operation_id is None:
        async def already_deleted() -> AsyncGenerator[str, None]:
            yield ": " + " " * 2048 + "\n\n"
            msg = K3sProgressMessage(
                step=K3sProgressStep.COMPLETED,
                progress=100,
                message="이미 삭제된 클러스터입니다",
                cluster_id=cluster_id,
                elapsed_seconds=0.0,
            )
            yield f"data: {msg.model_dump_json()}\n\n"

        return StreamingResponse(already_deleted(), media_type="text/event-stream", headers=_SSE_HEADERS)

    return StreamingResponse(
        _delete_operation_progress(operation_id, cluster_id),
        media_type="text/event-stream",
        headers=_SSE_HEADERS,
    )


# ---------------------------------------------------------------------------
# 노드 네트워크 인터페이스 attach / detach
# ---------------------------------------------------------------------------


def _assert_vm_in_cluster(vm_id: str, cluster: dict) -> str:
    """vm_id 가 해당 클러스터에 속하면 'server'|'agent' 반환, 아니면 HTTPException 403."""
    if cluster.get("server_vm_id") == vm_id:
        return "server"
    if vm_id in (cluster.get("agent_vm_ids") or []):
        return "agent"
    raise HTTPException(status_code=403, detail="해당 VM은 이 클러스터에 속하지 않습니다")


@router.get("/{cluster_id}/nodes/{vm_id}/interfaces")
async def list_node_interfaces(
    cluster_id: str,
    vm_id: str,
    conn: openstack.connection.Connection = Depends(get_os_conn),
    token_info: dict = Depends(get_token_info),
):
    project_id = conn._afterglow_project_id
    authorize("drover:clusters:get", {"project_id": project_id}, token_info)
    cluster = await k3s_cluster.get_cluster(project_id, cluster_id)
    if not cluster:
        raise HTTPException(status_code=404, detail="클러스터를 찾을 수 없습니다")
    node_role = _assert_vm_in_cluster(vm_id, cluster)
    ifaces = await asyncio.to_thread(lambda: list(conn.compute.server_interfaces(vm_id)))
    primary_network_id = cluster.get("network_id") or ""
    return [
        K3sInterfaceInfo(
            port_id=i.port_id,
            net_id=i.net_id,
            fixed_ips=i.fixed_ips or [],
            vm_id=vm_id,
            node_role=node_role,
            is_primary=bool(primary_network_id and i.net_id == primary_network_id),
        )
        for i in ifaces
    ]


@router.post("/{cluster_id}/nodes/{vm_id}/interfaces", status_code=201)
async def attach_node_interface(
    cluster_id: str,
    vm_id: str,
    body: K3sAttachInterfaceRequest,
    conn: openstack.connection.Connection = Depends(get_os_conn),
    token_info: dict = Depends(get_token_info),
):
    project_id = conn._afterglow_project_id
    authorize("drover:clusters:scale", {"project_id": project_id}, token_info)
    cluster = await k3s_cluster.get_cluster(project_id, cluster_id)
    if not cluster:
        raise HTTPException(status_code=404, detail="클러스터를 찾을 수 없습니다")
    node_role = _assert_vm_in_cluster(vm_id, cluster)
    try:
        if cluster.get("status") != "ACTIVE":
            detail = "ACTIVE 상태의 클러스터만 네트워크를 연결할 수 있습니다"
            await rec(
                token_info,
                conn,
                resource_type="k3s_cluster",
                action="k3s.attach_interface",
                status="failed",
                resource_id=cluster_id,
                error_message=detail,
            )
            raise HTTPException(status_code=409, detail=detail)

        current_ifaces = await asyncio.to_thread(lambda: list(conn.compute.server_interfaces(vm_id)))
        primary_network_id = cluster.get("network_id") or ""
        if body.net_id == primary_network_id or any(i.net_id == body.net_id for i in current_ifaces):
            detail = "이미 연결된 네트워크입니다"
            await rec(
                token_info,
                conn,
                resource_type="k3s_cluster",
                action="k3s.attach_interface",
                status="failed",
                resource_id=cluster_id,
                error_message=detail,
            )
            raise HTTPException(status_code=409, detail=detail)

        result = await asyncio.to_thread(nova.attach_interface, conn, vm_id, body.net_id)
        await invalidate(f"afterglow:neutron:{project_id}:ports:{vm_id}")
        await invalidate(f"afterglow:neutron:{project_id}:port_mac_map")
        await invalidate(f"afterglow:k3s:{project_id}:cluster:{cluster_id}")
        await rec(
            token_info,
            conn,
            resource_type="k3s_cluster",
            action="k3s.attach_interface",
            status="success",
            resource_id=cluster_id,
            extra={"vm_id": vm_id, "net_id": body.net_id, "node_role": node_role},
        )
        return K3sInterfaceInfo(
            port_id=result["port_id"],
            net_id=result["net_id"],
            fixed_ips=result["fixed_ips"],
            vm_id=vm_id,
            node_role=node_role,
            is_primary=False,
        )
    except HTTPException:
        raise
    except Exception as e:
        await rec(
            token_info,
            conn,
            resource_type="k3s_cluster",
            action="k3s.attach_interface",
            status="failed",
            resource_id=cluster_id,
            error_message=str(e)[:500],
        )
        raise HTTPException(status_code=500, detail="인터페이스 attach 실패")


@router.delete("/{cluster_id}/nodes/{vm_id}/interfaces/{port_id}", status_code=204)
async def detach_node_interface(
    cluster_id: str,
    vm_id: str,
    port_id: str,
    conn: openstack.connection.Connection = Depends(get_os_conn),
    token_info: dict = Depends(get_token_info),
):
    project_id = conn._afterglow_project_id
    authorize("drover:clusters:delete", {"project_id": project_id}, token_info)
    cluster = await k3s_cluster.get_cluster(project_id, cluster_id)
    if not cluster:
        raise HTTPException(status_code=404, detail="클러스터를 찾을 수 없습니다")
    node_role = _assert_vm_in_cluster(vm_id, cluster)
    try:
        current_ifaces = await asyncio.to_thread(lambda: list(conn.compute.server_interfaces(vm_id)))
        resolved = next((iface for iface in current_ifaces if iface.port_id == port_id), None)
        if resolved is None:
            detail = "인터페이스를 찾을 수 없습니다"
            await rec(
                token_info,
                conn,
                resource_type="k3s_cluster",
                action="k3s.detach_interface",
                status="failed",
                resource_id=cluster_id,
                error_message=detail,
            )
            raise HTTPException(status_code=404, detail=detail)

        primary_network_id = cluster.get("network_id") or ""
        if not primary_network_id:
            detail = "기본 인터페이스를 판별할 수 없습니다"
            await rec(
                token_info,
                conn,
                resource_type="k3s_cluster",
                action="k3s.detach_interface",
                status="failed",
                resource_id=cluster_id,
                error_message=detail,
            )
            raise HTTPException(status_code=409, detail=detail)
        if resolved.net_id == primary_network_id:
            detail = "기본 인터페이스는 제거할 수 없습니다"
            await rec(
                token_info,
                conn,
                resource_type="k3s_cluster",
                action="k3s.detach_interface",
                status="failed",
                resource_id=cluster_id,
                error_message=detail,
            )
            raise HTTPException(status_code=409, detail=detail)

        await asyncio.to_thread(nova.detach_interface, conn, vm_id, port_id)
        await invalidate(f"afterglow:neutron:{project_id}:ports:{vm_id}")
        await invalidate(f"afterglow:neutron:{project_id}:port_mac_map")
        await invalidate(f"afterglow:k3s:{project_id}:cluster:{cluster_id}")
        await rec(
            token_info,
            conn,
            resource_type="k3s_cluster",
            action="k3s.detach_interface",
            status="success",
            resource_id=cluster_id,
            extra={"vm_id": vm_id, "port_id": port_id, "node_role": node_role},
        )
    except HTTPException:
        raise
    except Exception as e:
        await rec(
            token_info,
            conn,
            resource_type="k3s_cluster",
            action="k3s.detach_interface",
            status="failed",
            resource_id=cluster_id,
            error_message=str(e)[:500],
        )
        raise HTTPException(status_code=500, detail="인터페이스 detach 실패")


# ---------------------------------------------------------------------------
# Stampede 오토스케일 API
# ---------------------------------------------------------------------------


async def _stampede_cluster_access(project_id: str, cluster_id: str, token_info: dict, *, mutation: bool = False) -> dict:
    from drover.db import is_db_available

    authorize("drover:clusters:scale" if mutation else "drover:clusters:get", {"project_id": project_id}, token_info)
    if not is_db_available():
        raise HTTPException(status_code=503, detail="MariaDB unavailable")
    try:
        cluster = await k3s_cluster.get_cluster(project_id, cluster_id)
    except (RuntimeError, OperationalError, InterfaceError) as exc:
        raise HTTPException(status_code=503, detail="MariaDB unavailable") from exc
    if not cluster:
        raise HTTPException(status_code=404, detail="클러스터를 찾을 수 없습니다")
    return cluster


async def _set_stampede_enabled(project_id: str, cluster_id: str, enabled: bool, conn) -> None:
    from sqlalchemy import select

    from drover.db import get_session_factory, is_db_available
    from drover.models.orm import K3sCluster, K3sNodegroup
    from drover.services.nodegroup import _validate_scalable_invariants

    if not is_db_available():
        raise HTTPException(status_code=503, detail="MariaDB unavailable")
    try:
        async with get_session_factory()() as session, session.begin():
            cluster = (await session.execute(select(K3sCluster).where(
                K3sCluster.id == cluster_id, K3sCluster.project_id == project_id,
                K3sCluster.deleted_at.is_(None),
            ).with_for_update())).scalar_one_or_none()
            if cluster is None:
                raise HTTPException(status_code=404, detail="클러스터를 찾을 수 없습니다")
            if enabled:
                if cluster.status != "ACTIVE":
                    raise HTTPException(status_code=409, detail="ACTIVE 상태의 클러스터만 Stampede를 활성화할 수 있습니다")
                from drover.services import cluster_authority

                if not await cluster_authority.has_active_control(session, cluster_id):
                    raise HTTPException(
                        status_code=409,
                        detail="Stampede requires cluster resource authority; reauthorize the cluster first",
                    )
                groups = (await session.execute(select(K3sNodegroup).where(
                    K3sNodegroup.cluster_id == cluster_id,
                    K3sNodegroup.deleted_at.is_(None), K3sNodegroup.stampede_enabled.is_(True),
                ).with_for_update())).scalars().all()
                if not groups:
                    raise HTTPException(status_code=422, detail="Stampede가 활성화된 agent 노드그룹이 필요합니다")
                for group in groups:
                    try:
                        _validate_scalable_invariants(group.role, group.node_count, group.flavor_id,
                                                      True, group.min_size, group.max_size)
                    except ValueError as exc:
                        raise HTTPException(status_code=422, detail=str(exc)) from exc
                    for field, identifier in (("flavor_id", group.flavor_id), ("image_id", group.image_id)):
                        if identifier is None:
                            continue
                        try:
                            selected = await resource_policies.validate_nodegroup_resource(conn, field, identifier)
                            if selected["id"] != identifier:
                                raise resource_policies.ResourcePolicyValidationError("Use a resource ID")
                        except (resource_policies.ResourcePolicyValidationError, ResourceNotFound) as exc:
                            raise HTTPException(status_code=422, detail="노드그룹 리소스 ID를 사용할 수 없습니다") from exc
                        except Exception as exc:
                            raise HTTPException(status_code=503, detail="OpenStack resource validation unavailable") from exc
            cluster.stampede_enabled = enabled
            cluster.updated_at = datetime.now(UTC)
    except (RuntimeError, OperationalError, InterfaceError) as exc:
        raise HTTPException(status_code=503, detail="MariaDB unavailable") from exc


async def _stampede_mutation(cluster_id: str, enabled: bool, conn, token_info: dict) -> dict:
    project_id = conn._afterglow_project_id
    await _stampede_cluster_access(project_id, cluster_id, token_info, mutation=True)
    if enabled and not get_settings().drover_stampede_enabled:
        raise HTTPException(status_code=400, detail="Stampede 기능이 서버에서 비활성화 상태입니다")
    await _set_stampede_enabled(project_id, cluster_id, enabled, conn)
    # MariaDB is authoritative. Redis cache/audit outages cannot undo this commit.
    try:
        await invalidate(f"afterglow:k3s:{project_id}:cluster:{cluster_id}")
        await rec(token_info, conn, resource_type="k3s_cluster",
                  action="k3s.stampede_enable" if enabled else "k3s.stampede_disable",
                  status="success", resource_id=cluster_id)
    except Exception:
        _logger.warning("Stampede mutation committed; auxiliary cache/audit unavailable")
    return {"message": "Stampede 모드가 활성화되었습니다" if enabled else "Stampede 모드가 비활성화되었습니다",
            "cluster_id": cluster_id, "stampede_enabled": enabled}


@router.post("/{cluster_id}/stampede/enable", response_model=StampedeMutationResponse)
async def enable_stampede(cluster_id: str, conn=Depends(get_os_conn), token_info: dict = Depends(get_token_info)):
    return await _stampede_mutation(cluster_id, True, conn, token_info)


@router.post("/{cluster_id}/stampede/disable", response_model=StampedeMutationResponse)
async def disable_stampede(cluster_id: str, conn=Depends(get_os_conn), token_info: dict = Depends(get_token_info)):
    # Disabling stops new planner decisions; an already queued operation completes.
    return await _stampede_mutation(cluster_id, False, conn, token_info)


@router.get("/{cluster_id}/stampede", response_model=StampedeStatusResponse)
@router.get("/{cluster_id}/stampede/status", response_model=StampedeStatusResponse)
async def get_stampede_status(cluster_id: str, conn=Depends(get_os_conn), token_info: dict = Depends(get_token_info)):
    """Return DB-backed sizing and observations, never infer Kubernetes readiness."""
    from drover.services import nodegroup as _k3s_ng

    cluster = await _stampede_cluster_access(conn._afterglow_project_id, cluster_id, token_info)
    try:
        all_ngs = await _k3s_ng.list_nodegroups(cluster_id)
        active_jobs = await _jobs.list_active_mutation_jobs(cluster_id)
    except (RuntimeError, OperationalError, InterfaceError) as exc:
        raise HTTPException(status_code=503, detail="MariaDB unavailable") from exc
    stampede_ngs = []
    for ng in all_ngs:
        state = ng.get("stampede_state") or {}
        group_jobs = [job for job in active_jobs if job.get("nodegroup_id") == ng["id"]]
        stampede_ngs.append({
            "id": ng["id"], "name": ng["name"], "role": ng.get("role", "agent"),
            "flavor_id": ng.get("flavor_id"), "stampede_enabled": ng["stampede_enabled"],
            "min_size": ng["min_size"], "max_size": ng["max_size"], "node_count": ng["node_count"],
            "desired_count": ng["node_count"], "tracked_count": len(ng.get("vms") or []),
            "ready_count": state.get("ready_count"), "observed_at": state.get("observed_at"),
            "in_flight": int(state.get("in_flight_count", 0) or 0),
            "last_operation_id": state.get("last_operation_id"), "last_job_id": state.get("last_job_id"),
            "active_operation_ids": [job["operation_id"] for job in group_jobs if job.get("operation_id")],
            "capacity": state.get("capacity") or {}, "pending_assignments": state.get("pending_assignments") or [],
            "blocked_reasons": state.get("blocked_reasons") or [], "last_decision": state.get("last_decision") or "",
            "last_blocked_reason": state.get("last_blocked_reason") or "",
            "flavor_summary": state.get("flavor_summary") or {}, "quota_state": state.get("quota_state") or {},
            "stampede_state": state,
        })
    settings = get_settings()
    return {
        "cluster_id": cluster_id, "stampede_enabled": bool(cluster.get("stampede_enabled", False)),
        "global_stampede_enabled": settings.drover_stampede_enabled,
        "policy": {"interval": settings.drover_stampede_interval,
                   "scale_down_window": settings.drover_stampede_scale_down_window,
                   "scale_up_cooldown": settings.drover_stampede_scale_up_cooldown,
                   "scale_down_cooldown": settings.drover_stampede_scale_down_cooldown,
                   "scale_down_threshold": settings.drover_stampede_scale_down_threshold,
                   "resource_headroom_factor": settings.drover_stampede_resource_headroom_factor},
        "active_operation_ids": [job["operation_id"] for job in active_jobs if job.get("operation_id")],
        "nodegroups": stampede_ngs,
    }


@router.get("/{cluster_id}/stampede/events", response_model=list[dict])
async def get_stampede_events(
    cluster_id: str, limit: int = Query(default=50, ge=1, le=200),
    conn=Depends(get_os_conn), token_info: dict = Depends(get_token_info),
):
    """Best-effort Redis history (newest first), not a durable operation journal."""
    from drover.services.activity import list_stampede_events

    await _stampede_cluster_access(conn._afterglow_project_id, cluster_id, token_info)
    try:
        return await list_stampede_events(cluster_id, limit)
    except Exception:
        return []
