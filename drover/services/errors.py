"""K3s 서비스 도메인 예외 — FastAPI 의존 없음."""


class K3sApiError(Exception):
    """K8s API 호출 실패. status_code는 HTTP 상태 코드."""

    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


def is_transient_provider_failure(exc: BaseException) -> bool:
    """True only for a 5xx, timeout or connection failure of a provider, never for a definite answer.

    The decision uses exception types and HTTP status, not message text. Wrappers without a status are
    followed to their origin; an explicit status below 500 (except 408) ends the search.
    """
    from keystoneauth1 import exceptions as ks_exc
    from openstack import exceptions as os_exc
    from requests import exceptions as requests_exc

    from drover.services.execution import ExecutionAuthorityUnavailable

    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        status = getattr(current, "http_status" if isinstance(current, ks_exc.HttpError) else "status_code", None)
        if isinstance(status, int):
            return status >= 500 or status == 408
        if isinstance(current, (
            ExecutionAuthorityUnavailable, TimeoutError, ConnectionError, ks_exc.ConnectionError,
            ks_exc.RetriableConnectionFailure, os_exc.ResourceTimeout, requests_exc.ConnectionError,
            requests_exc.Timeout,
        )):
            return True
        current = current.__cause__ or (None if current.__suppress_context__ else current.__context__)
    return False
