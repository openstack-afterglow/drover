"""Drover standalone FastAPI application."""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager

import uvicorn
from fastapi import Depends, FastAPI, Request
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from slowapi import _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.middleware import SlowAPIMiddleware
from sqlalchemy import text

from drover.api import (
    admin,
    applications,
    authorization,
    callback,
    certificates,
    clusters,
    configmaps,
    health,
    k3s_services,
    nodegroups,
    operations,
    pods,
    resource_policies,
    secrets,
    shell,
    stats,
    templates,
    workloads,
)
from drover.auth import require_token
from drover.config import get_settings, validate_config
from drover.db import check_db, close_db, get_session_factory, init_db
from drover.logging import configure_logging
from drover.middleware import CorrelationMiddleware, TrustedProxySchemeMiddleware
from drover.models.schemas import (
    HealthResponse,
    ReadinessResponse,
    RootDiscoveryResponse,
    VersionDiscoveryResponse,
)
from drover.policy import capabilities
from drover.rate_limit import limiter
from drover.scripts.migrate import check_runtime_compatibility, load_manifest
from drover.services import cache, keystone
from drover.services.errors import K3sApiError

_logger = logging.getLogger(__name__)


async def _check_redis() -> bool:
    await cache._get_client().ping()
    return True


async def _check_migration_ledger() -> bool:
    session_factory = get_session_factory()
    if session_factory is None:
        return False

    try:
        manifest = load_manifest()
        async with session_factory() as session:
            rows = (await session.execute(text("SELECT logical_id, sha256 FROM schema_migrations"))).all()
            await check_runtime_compatibility(session)
    except Exception:
        _logger.warning("Drover migration ledger readiness check failed", exc_info=True)
        return False

    applied = {row.logical_id: row.sha256 for row in rows}
    return all(applied.get(migration.logical_id) == migration.sha256 for migration in manifest)


async def _check_keystone_service_credentials() -> bool:
    try:
        connection = await asyncio.to_thread(keystone.get_service_project_connection)
        return bool(await asyncio.to_thread(connection.authorize))
    except Exception:
        _logger.warning("Drover Keystone readiness check failed", exc_info=True)
        return False


async def readiness_checks() -> dict[str, str]:
    results = await asyncio.gather(
        check_db(),
        _check_redis(),
        _check_migration_ledger(),
        _check_keystone_service_credentials(),
        return_exceptions=True,
    )
    names = ("database", "redis", "migrations", "keystone")
    return {name: "ok" if result is True else "unavailable" for name, result in zip(names, results, strict=True)}


@asynccontextmanager
async def lifespan(_app: FastAPI):
    configure_logging()
    settings = get_settings()
    validate_config(settings)
    init_db(
        settings.database_url,
        pool_size=settings.database_pool_size,
        max_overflow=settings.database_max_overflow,
        connect_timeout=settings.database_connect_timeout,
        pool_timeout=settings.database_pool_timeout,
    )
    try:
        async with get_session_factory()() as session:
            await check_runtime_compatibility(session)
        yield
    finally:
        await cache.get_backend().close()
        await close_db()


app = FastAPI(title="Drover", version="1.0", lifespan=lifespan)
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)


@app.exception_handler(K3sApiError)
async def k3s_api_error_handler(request: Request, exc: K3sApiError):
    return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})


@app.exception_handler(RequestValidationError)
async def request_validation_handler(request: Request, exc: RequestValidationError):
    # FastAPI normally echoes invalid input; application requests can carry write-only data.
    route = getattr(request.scope.get("route"), "name", None)
    if route == "install_application" or (
        route == "create_k3s_cluster_async" and (
            (isinstance(exc.body, dict) and "application_template" in exc.body)
            or any("application_template" in error["loc"] for error in exc.errors())
        )
    ):
        return JSONResponse(status_code=422, content={"detail": "invalid_application_request"})
    return await request_validation_exception_handler(request, exc)


app.add_middleware(SlowAPIMiddleware)
# Keep the socket peer intact for trusted client-IP resolution; Uvicorn parsing is disabled.
app.add_middleware(TrustedProxySchemeMiddleware)
app.add_middleware(CorrelationMiddleware)

# Routers mounted under /v1 (health router included BEFORE clusters router so /v1/clusters/health matches before /{cluster_id})
app.include_router(health.router, prefix="/v1/clusters", tags=["health"])
app.include_router(clusters.router, prefix="/v1/clusters", tags=["clusters"])
app.include_router(authorization.router, prefix="/v1/clusters", tags=["authorization"])
app.include_router(callback.router, prefix="/v1", tags=["callback"])
app.include_router(configmaps.router, prefix="/v1/clusters", tags=["configmaps"])
app.include_router(secrets.router, prefix="/v1/clusters", tags=["secrets"])
app.include_router(pods.router, prefix="/v1/clusters", tags=["pods"])
app.include_router(k3s_services.router, prefix="/v1/clusters", tags=["services"])
app.include_router(workloads.router, prefix="/v1/clusters", tags=["workloads"])
app.include_router(nodegroups.router, prefix="/v1/clusters", tags=["nodegroups"])
app.include_router(certificates.router, prefix="/v1/clusters", tags=["certificates"])
app.include_router(shell.router, prefix="/v1/clusters", tags=["shell"])
app.include_router(applications.router, prefix="/v1", tags=["application-templates"])
app.include_router(templates.router, prefix="/v1/cluster-templates", tags=["templates"])
app.include_router(operations.router, prefix="/v1/operations", tags=["operations"])
app.include_router(admin.router, prefix="/v1/admin", tags=["admin"])
app.include_router(resource_policies.router, prefix="/v1/admin", tags=["admin"])
app.include_router(stats.router, prefix="/v1/stats", tags=["stats"])


@app.get("/v1/policy/capabilities", tags=["policy"])
async def policy_capabilities(token_info: dict = Depends(require_token)):
    """Project capabilities from the native action engine; never an IAM grant."""
    return capabilities(token_info)


def _version_document(request: Request) -> dict:
    href = f"{str(request.base_url).rstrip('/')}/v1/"
    return {
        "id": "v1.0",
        "status": "CURRENT",
        "min_version": "1.0",
        "version": "1.0",
        "links": [{"rel": "self", "href": href}],
    }


@app.get(
    "/",
    response_model=RootDiscoveryResponse,
    summary="Root version discovery",
    description="Get available API versions.",
)
async def root_discovery(request: Request):
    return {"versions": [_version_document(request)]}


@app.get(
    "/v1/",
    response_model=VersionDiscoveryResponse,
    summary="V1 version discovery",
    description="Get API v1 version document.",
)
async def version_discovery(request: Request):
    return {"version": _version_document(request)}


@app.get(
    "/v1/health",
    response_model=HealthResponse,
    summary="Service health check",
    description="Get service health status.",
)
async def health_check():
    return {"status": "ok"}


@app.get(
    "/v1/health/live",
    response_model=HealthResponse,
    summary="Process liveness check",
    description="Returns success while the API process can serve requests.",
)
async def liveness_check():
    return {"status": "ok"}


@app.get(
    "/v1/health/ready",
    response_model=ReadinessResponse,
    summary="Service readiness check",
    description="Checks database, Redis, schema migration ledger, and Keystone service credentials.",
)
async def readiness_check():
    checks = await readiness_checks()
    if all(status == "ok" for status in checks.values()):
        return {"status": "ok", "checks": checks}
    return JSONResponse(
        status_code=503,
        content={"status": "unavailable", "checks": checks},
    )


def run() -> None:
    uvicorn.run("drover.main:app", host="0.0.0.0", port=8011, proxy_headers=False)
