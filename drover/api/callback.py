"""k3s 서버 VM으로부터 kubeconfig/node-token 콜백 수신 (인증 불필요)."""

import asyncio
import logging
import time

from fastapi import APIRouter, HTTPException, Request

from drover.config import get_settings
from drover.middleware import get_request_id
from drover.models.schemas import K3sCallbackRequest
from drover.rate_limit import get_trusted_client_ip, is_ip_in_cidrs, limiter
from drover.services import delegation, operations
from drover.services import jobs as _jobs_svc
from drover.services import store as k3s_cluster

router = APIRouter()
_logger = logging.getLogger(__name__)
_REJECTION_LOG_SECONDS = 60.0
_rejection_log = {"next": 0.0, "suppressed": 0}


def _log_rejected_token(source_ip: str) -> None:
    """Log at most one rejected token per interval and process; never log the token itself."""
    now = time.monotonic()
    if now < _rejection_log["next"]:
        _rejection_log["suppressed"] += 1
        return
    _logger.warning(
        "k3s callback rejected: invalid, expired or used token from %s (req_id=%s, %d earlier rejections not logged)",
        source_ip,
        get_request_id() or "",
        _rejection_log["suppressed"],
    )
    _rejection_log.update(next=now + _REJECTION_LOG_SECONDS, suppressed=0)


@router.post("/callback")
@limiter.limit("10/minute")
async def k3s_callback(request: Request, req: K3sCallbackRequest):
    """k3s 서버 VM의 cloud-init에서 kubeconfig + node-token 수신.

    일회성 토큰으로 보안 보장. 단일 마스터: 토큰 소비 후 에이전트 VM 생성 백그라운드 처리.
    HA 서버#1: bootstrap_ha_servers 스폰. HA 서버#2/#3: 조인 카운터 증가, 모두 조인 시 provision_agents 스폰.
    Source IP 는 audit/forensic 목적으로 로그에 기록.
    """
    source_ip = "unknown"
    try:
        source_ip = get_trusted_client_ip(request)
    except Exception:
        _logger.debug("callback source IP 추출 실패", exc_info=True)

    settings = get_settings()
    allowed_cidrs = settings.drover_callback_allowed_cidrs
    if allowed_cidrs and not is_ip_in_cidrs(source_ip, allowed_cidrs):
        _logger.warning(
            "k3s callback rejected: source_ip=%s outside allowed CIDRs %s",
            source_ip,
            allowed_cidrs,
        )
        raise HTTPException(
            status_code=403,
            detail="Forbidden: Client IP outside allowed callback CIDRs",
        )

    # HA 토큰 먼저 시도 (server_index 포함), 없으면 일반 토큰
    token_data = await k3s_cluster.consume_ha_callback_token(req.token)
    if token_data is None:
        token_data = await k3s_cluster.consume_callback_token(req.token)

    if not token_data:
        # An unauthenticated caller must not change any state. Lost callbacks are handled per
        # operation by operations.recover_expired_callback_operations.
        _log_rejected_token(source_ip)
        raise HTTPException(status_code=403, detail="Forbidden")
    project_id = token_data["project_id"]
    cluster_id = token_data["cluster_id"]
    server_index: int | None = token_data.get("server_index")
    _logger.info("k3s callback consumed: cluster=%s project=%s server_index=%s", cluster_id, project_id, server_index)

    active_op = await operations.get_active_operation(None, cluster_id, kind="create")
    if not req.success:
        error_msg = req.error or "서버 VM에서 알 수 없는 오류 발생"
        _logger.error("k3s cluster %s server%s init failed", cluster_id, f"#{server_index}" if server_index else "")
        await k3s_cluster.update_cluster_status(project_id, cluster_id, "ERROR", f"서버 초기화 실패: {error_msg}")
        if active_op:
            req_id = get_request_id() or ""
            await operations.update_operation_status(None, active_op.id, "FAILED", error=error_msg)
            await operations.append_operation_event(
                None,
                active_op.id,
                phase="callback_failed",
                message=error_msg,
                payload_json={"request_id": req_id, "source_ip": source_ip, "error": error_msg},
            )
        return {"ok": True}

    if server_index is not None and server_index >= 2:
        return await _handle_ha_joiner(project_id, cluster_id, server_index, req, source_ip=source_ip)

    if not req.kubeconfig or not req.node_token or not req.server_ip:
        _logger.error("k3s cluster %s callback missing fields", cluster_id)
        await k3s_cluster.update_cluster_status(
            project_id, cluster_id, "ERROR", "콜백 데이터 누락 (kubeconfig/node_token/server_ip)"
        )
        if active_op:
            req_id = get_request_id() or ""
            await operations.update_operation_status(None, active_op.id, "FAILED", error="콜백 데이터 누락")
            await operations.append_operation_event(
                None,
                active_op.id,
                phase="callback_failed",
                message="콜백 데이터 누락",
                payload_json={"request_id": req_id, "source_ip": source_ip, "error": "콜백 데이터 누락"},
            )
        return {"ok": True}

    try:
        await k3s_cluster.store_kubeconfig(project_id, cluster_id, req.kubeconfig)
    except Exception as e:
        _logger.error("k3s cluster %s kubeconfig encryption failed", cluster_id)
        await k3s_cluster.update_cluster_status(project_id, cluster_id, "ERROR", f"kubeconfig 저장 실패: {e}")
        if active_op:
            req_id = get_request_id() or ""
            await operations.update_operation_status(None, active_op.id, "FAILED", error=f"kubeconfig 저장 실패: {e}")
            await operations.append_operation_event(
                None,
                active_op.id,
                phase="callback_failed",
                message=f"kubeconfig 저장 실패: {e}",
                payload_json={"request_id": req_id, "source_ip": source_ip, "error": str(e)},
            )
        return {"ok": True}

    api_address = f"https://{req.server_ip}:6443"
    await k3s_cluster.update_cluster_status(
        project_id,
        cluster_id,
        "PROVISIONING",
        server_ip=req.server_ip,
        api_address=api_address,
        node_token=req.node_token,
        plugin_status=req.plugin_status,
        secret_cloud_config_status=req.secret_cloud_config_status,
    )

    if req.occm_status:
        _logger.info("k3s cluster %s OCCM status reported (deprecated)", cluster_id)
    if req.secret_cloud_config_status and req.secret_cloud_config_status != "ok":
        _logger.warning("k3s cluster %s cloud-config secret creation failed", cluster_id)
    if req.plugin_status:
        for info in req.plugin_status.values():
            st = info.get("status", info) if isinstance(info, dict) else info
            if st == "deployed":
                _logger.info("k3s cluster %s plugin deployed", cluster_id)
            else:
                _logger.error("k3s cluster %s plugin deployment failed", cluster_id)

    if active_op:
        req_id = get_request_id() or ""
        await operations.update_operation_status(None, active_op.id, "RUNNING")
        await operations.append_operation_event(
            None,
            active_op.id,
            phase="callback_received",
            message=f"Callback received from server VM {req.server_ip}",
            payload_json={"request_id": req_id, "source_ip": source_ip, "server_ip": req.server_ip},
        )
    cluster_info = await k3s_cluster.get_cluster(project_id, cluster_id)
    master_count = int((cluster_info or {}).get("master_count") or 1)
    lb_pool_id = (cluster_info or {}).get("api_lb_pool_id") or ""
    lb_fip_address = (cluster_info or {}).get("api_fip_address") or ""

    if master_count >= 3:
        _logger.info("k3s cluster %s HA mode: queuing bootstrap_ha_servers job", cluster_id)
        enqueue_kwargs = {
            "cluster_id": cluster_id,
            "project_id": project_id,
            "kind": "bootstrap_ha",
            "payload": {
                "server_ip": req.server_ip,
                "node_token": req.node_token,
                "master_count": master_count,
                "lb_pool_id": lb_pool_id,
                "lb_fip_address": lb_fip_address,
            },
        }
        if active_op:
            enqueue_kwargs["operation_id"] = active_op.id
            enqueue_kwargs["delegation_id"] = await delegation.active_delegation_for_operation(None, active_op.id)
        await _jobs_svc.enqueue_job(**enqueue_kwargs)
    else:
        _logger.info("k3s cluster %s server ready, queuing provision_agents job", cluster_id)
        enqueue_kwargs = {
            "cluster_id": cluster_id,
            "project_id": project_id,
            "kind": "provision_agents",
            "payload": {
                "server_ip": req.server_ip,
                "node_token": req.node_token,
            },
        }
        if active_op:
            enqueue_kwargs["operation_id"] = active_op.id
            enqueue_kwargs["delegation_id"] = await delegation.active_delegation_for_operation(None, active_op.id)
        await _jobs_svc.enqueue_job(**enqueue_kwargs)
    return {"ok": True}


async def _handle_ha_joiner(
    project_id: str,
    cluster_id: str,
    server_index: int,
    req: K3sCallbackRequest,
    source_ip: str = "unknown",
) -> dict:
    from drover.services import execution, octavia

    cluster_info = await k3s_cluster.get_cluster(project_id, cluster_id)
    if not cluster_info:
        _logger.error("HA joiner: cluster %s not found", cluster_id)
        return {"ok": True}

    master_count = int(cluster_info.get("master_count") or 3)
    lb_pool_id = cluster_info.get("api_lb_pool_id") or ""
    network_id = cluster_info.get("network_id") or ""

    if lb_pool_id and req.server_ip:
        try:
            # The joiner only continues the admitted create operation; it never gains other authority.
            create_op = await operations.get_active_operation(None, cluster_id, kind="create")
            delegation_id = await delegation.active_delegation_for_operation(None, create_op.id if create_op else None)
            if not delegation_id:
                raise execution.AuthorityRevoked("No admitted create delegation remains for this HA joiner")
            authority = execution.OperationAuthority(delegation_id, project_id, cluster_id, "bootstrap_ha")
            with execution.bound(authority):
                async with execution.connection(project_id) as conn:
                    subnets = await asyncio.to_thread(lambda: list(conn.network.subnets(network_id=network_id)))
                    subnet_id = subnets[0].id if subnets else None
                    cluster_name = cluster_info.get("name") or cluster_id
                    member = await asyncio.to_thread(
                        octavia.add_member,
                        conn,
                        lb_pool_id,
                        req.server_ip,
                        6443,
                        subnet_id=subnet_id,
                        name=f"{cluster_name}-server{server_index}",
                    )
            _logger.info("HA: server#%d %s added to LB pool %s", server_index, req.server_ip, lb_pool_id)
            if member and isinstance(member, dict) and "id" in member:
                from drover.services import inventory

                await inventory.record_resource(
                    None,
                    cluster_id=cluster_id,
                    service="octavia",
                    resource_type="member",
                    resource_id=member["id"],
                    operation_id=create_op.id if create_op else None,
                    name=f"{cluster_name}-server{server_index}",
                    metadata={"pool_id": lb_pool_id, "role": "ha_server_member", "server_index": server_index},
                )
        except Exception as e:
            _logger.warning("HA: failed to add server#%d to LB pool: %s", server_index, e)
    join_count = await k3s_cluster.incr_ha_join_count(cluster_id)
    _logger.info("HA: cluster %s join count: %d / %d", cluster_id, join_count, master_count - 1)

    active_op = await operations.get_active_operation(None, cluster_id, kind="create")
    if active_op:
        req_id = get_request_id() or ""
        await operations.append_operation_event(
            None,
            active_op.id,
            phase="ha_joiner_callback",
            message=f"Received HA server#{server_index} callback from {req.server_ip or source_ip}",
            payload_json={
                "request_id": req_id,
                "source_ip": source_ip,
                "server_index": server_index,
                "server_ip": req.server_ip,
            },
        )

    if join_count >= master_count - 1:
        server_ip = cluster_info.get("server_ip") or ""
        node_token = await k3s_cluster.get_cluster_node_token(project_id, cluster_id) or ""
        if server_ip and node_token:
            _logger.info("HA: all servers joined for cluster %s, queuing provision_agents job", cluster_id)
            active_op = await operations.get_active_operation(None, cluster_id, kind="create")
            enqueue_kwargs = {
                "cluster_id": cluster_id,
                "project_id": project_id,
                "kind": "provision_agents",
                "payload": {
                    "server_ip": server_ip,
                    "node_token": node_token,
                },
            }
            if active_op:
                enqueue_kwargs["operation_id"] = active_op.id
                enqueue_kwargs["delegation_id"] = await delegation.active_delegation_for_operation(None, active_op.id)
            await _jobs_svc.enqueue_job(**enqueue_kwargs)
        else:
            _logger.error("HA: cluster %s missing server_ip/node_token after HA join", cluster_id)

    return {"ok": True}
