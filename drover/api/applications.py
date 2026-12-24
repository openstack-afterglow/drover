"""Project-scoped application template endpoints."""

from datetime import UTC, datetime
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, field_validator

from drover import auth
from drover.db import get_session_factory
from drover.models.orm import K3sCluster
from drover.models.schemas import ApplicationTemplateRequest
from drover.policy import authorize
from drover.services import application_installations as installs
from drover.services.application_catalogue import catalogue, validate_inputs

router = APIRouter()
_PATH = "/clusters/{cluster_id}/applications/{template_id}"


class ApplicationStatus(BaseModel):
    id: str
    cluster_id: str
    template_id: str
    template_version: str
    state: Literal["PENDING", "INSTALLING", "VERIFYING", "READY", "FAILED", "REMOVING", "REMOVED"]
    action: Literal["install", "remove"]
    step: str
    error_code: str | None
    operation_id: str
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None


    @field_validator("created_at", "updated_at", "finished_at")
    @classmethod
    def utc_timestamp(cls, value: datetime | None) -> datetime | None:
        if value is not None:
            return value.astimezone(UTC) if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return None


class ApplicationInputs(BaseModel):
    model_config = ConfigDict(extra="forbid")
    inputs: dict = Field(repr=False)


def checked_template(template_id):
    template = catalogue().get(template_id)
    if template is None:
        raise HTTPException(404, "application_template_not_found")
    return template


def checked_inputs(template, raw):
    try:
        return validate_inputs(template, raw)
    except ValueError:
        raise HTTPException(422, "invalid_application_inputs") from None


def prepare_for_creation(body: ApplicationTemplateRequest, *, servers, agents):
    template = checked_template(body.id)
    if servers < template["minimum"]["servers"] or agents < template["minimum"]["agents"]:
        raise HTTPException(422, "application_minimum_nodes")
    return template, checked_inputs(template, body.inputs)


@router.get("/application-templates")
async def list_application_templates(conn=Depends(auth.get_os_conn)) -> list[dict]:
    return list(catalogue().values())


@router.get("/application-templates/{template_id}")
async def get_application_template(template_id: str, conn=Depends(auth.get_os_conn)) -> dict:
    return checked_template(template_id)


async def _access(cluster_id, project_id, token_context, *, action, template_id, request_id=None, raw=None, delete_data=False):
    mutation = action != "get"
    authorize("drover:clusters:scale" if mutation else "drover:clusters:get", {"project_id": project_id}, token_context)
    factory = get_session_factory()
    if factory is None:
        raise HTTPException(503, "application_storage_unavailable")
    async with factory() as session, session.begin():
        cluster = await session.get(K3sCluster, cluster_id, with_for_update=mutation)
        if cluster is None or cluster.project_id != project_id or cluster.deleted_at is not None:
            raise HTTPException(404, "cluster_not_found")
        if mutation and cluster.status != "ACTIVE":
            raise HTTPException(409, "cluster_not_active")
        if action == "install":
            template = checked_template(template_id)
            if cluster.master_count < template["minimum"]["servers"] or cluster.agent_count < template["minimum"]["agents"]:
                raise HTTPException(422, "application_minimum_nodes")
            row = await installs.admit_install(
                session, cluster_id, project_id, template, checked_inputs(template, raw), request_id=request_id,
            )
            if row is None:
                raise HTTPException(409, "application_already_installed")
        elif (row := await installs.find_installation(session, cluster_id, template_id)) is None:
            raise HTTPException(404, "application_installation_not_found")
        elif action == "retry":
            if row.state == "FAILED":
                await installs.queue(session, cluster_id, project_id, row, row.action, request_id=request_id,
                                     delete_data=await installs.removal_deletes_data(session, row))
            elif row.state not in installs.BUSY:
                raise HTTPException(409, "application_not_failed")
        elif action == "remove":
            if row.state in installs.BUSY and row.action != "remove":
                raise HTTPException(409, "application_installation_busy")
            if row.state not in {"REMOVING", "REMOVED"}:
                await installs.queue(session, cluster_id, project_id, row, "remove", request_id=request_id,
                                     delete_data=delete_data)
        await session.flush()
        return ApplicationStatus.model_validate(row, from_attributes=True)


@router.get(_PATH, response_model=ApplicationStatus)
async def get_installation(cluster_id: str, template_id: str, conn=Depends(auth.get_os_conn), context=Depends(auth.get_token_info)):
    return await _access(cluster_id, conn._afterglow_project_id, context, action="get", template_id=template_id)


@router.post(_PATH, status_code=202, response_model=ApplicationStatus)
async def install_application(cluster_id: str, template_id: str, body: ApplicationInputs, request: Request,
                              conn=Depends(auth.get_os_conn), context=Depends(auth.get_token_info)):
    return await _access(cluster_id, conn._afterglow_project_id, context, action="install", template_id=template_id,
                         request_id=getattr(request.state, "correlation_id", None), raw=body.inputs)


@router.post(_PATH + "/retry", status_code=202, response_model=ApplicationStatus)
async def retry_application(cluster_id: str, template_id: str, request: Request,
                            conn=Depends(auth.get_os_conn), context=Depends(auth.get_token_info)):
    return await _access(cluster_id, conn._afterglow_project_id, context, action="retry", template_id=template_id,
                         request_id=getattr(request.state, "correlation_id", None))


@router.delete(_PATH, status_code=202, response_model=ApplicationStatus)
async def remove_application(cluster_id: str, template_id: str, request: Request, delete_data: bool = False,
                             conn=Depends(auth.get_os_conn), context=Depends(auth.get_token_info)):
    return await _access(cluster_id, conn._afterglow_project_id, context, action="remove", template_id=template_id,
                         request_id=getattr(request.state, "correlation_id", None), delete_data=delete_data)
