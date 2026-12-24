# Drover OpenStack 기술 문서 체계 (Documentation Index)

Drover는 OpenStack 환경에서 K3s Kubernetes 클러스터의 라이프사이클 관리, 노드그룹 오토스케일링, 인프라 동기화(Reconciliation) 및 내구성 오퍼레이션을 제공하는 오픈스택 네이티브(OpenStack Native) 컨테이너 인프라 서비스입니다.

본 문서 집합은 Afterglow 서비스 연동 개발자, 클라우드 운영자 및 플랫폼 엔지위어를 위한 종합 기술 가이드와 Reference 사양을 제공합니다.

---

## 문서 목록 및 상호 참조

0. **[현재 아키텍처 정본](../ARCHITECTURE.md)**
   - 현재 소스 기준의 책임 경계, MariaDB 정본/Redis 보조 저장소 분리, runtime flow, 운영 한계
   - 코드·설정·schema·배포·테스트 변경 때 함께 갱신해야 하는 maintenance 절차

**기여자 계약:** [architecture maintenance OpenSpec](../openspec/specs/architecture-maintenance/spec.md), [CI OpenSpec](../openspec/specs/ci-governance/spec.md), [CI 기준선·미해결 위험 evidence](../openspec/specs/ci-governance/evidence.md). 구현·배포 증거는 현재 source 및 각 릴리스 노트와 구분한다.

**[Application templates](application-templates.md)** — source-controlled Helm applications (GitHub Actions, Argo CD, Ray, Slurm, Kubeflow Trainer), their requirements, installation progress, removal, and egress/Secret boundaries.

1. **[Afterglow 서비스 통합 및 엔드포인트 디스커버리 마이그레이션 가이드](afterglow-service-integration.md)**
   - Afterglow 서비스의 Keystone 카탈로그 기반 엔드포인트 자동 탐색(Discovery) 전환 계획과 운영 체크리스트
   - 배포 및 카탈로그 검증 체크리스트 (`openstack catalog show drover`, `openstack endpoint list --service drover`)
   - 계획으로 명시된 3단계 안전 전환 전략 (Shadow Discovery ➔ Service Proxy ➔ Direct Override Removal)
   - Python Afterglow 통합 코드 샘플 (`openstacksdk` Connection + `drover_sdk.register`)
   - 멱동성(`Idempotency-Key`), SSE 스트리밍 비동기 처리, 오퍼레이션 폴링 및 장애 대응 매트릭스

2. **[Drover Native v1 API 기술 Reference](drover-api-v1-reference.md)**
   - Drover 네이티브 REST, SSE, WebSocket API 전체 엔드포인트 카탈로그 (기계 읽기용 `/openapi.json` 안내 포함)
   - 헬스 체크, 테넌트 클러스터, 노드그룹, 템플릿, K8s 리소스 프록시, 인증서/웹셸, 오퍼레이션, 관리자 API, GPU quota 이관 안내
   - 요청/응답 Key 스키마, HTTP 헤더(`X-Auth-Token`, `X-Project-Id`, `X-Openstack-Request-Id`, `Idempotency-Key`), SSE 이벤트 형식 및 에러 처리 모델

3. **[Drover 레거시 기능 커버리지 및 오픈스택 통합 사양서](drover-feature-coverage.md)**
   - 기능 그룹별 교체 및 마이그레이션 매핑 서열
   - OpenStack 연동 사양 (Nova, Neutron, Cinder, Octavia, Keystone, Barbican, Manila)
   - 보안 아키텍처 (비밀번호 미노출, 최소권한 Application Credentials, Callback CIDR 제한)
   - 동기화(Reconciliation), Stampede 오토스케일링 및 의도적 설계 제약사항 (Magnum Wire 호환성, Placement allocation 미지원)

4. **[Drover `gpu_quotas` 테이블 은퇴 및 데이터 마이그레이션 운영 지침 (Runbook)](gpu-quota-table-retirement-runbook.md)**
   - Active GPU quota 소유권의 Afterglow 단독 이관에 따른 Drover legacy `gpu_quotas` 테이블의 소스 은퇴(Source Table Retirement) 절차
   - 마이그레이션 데이터 감사(Audit), Afterglow 권한 롤아웃 검증 및 물리적 `DROP TABLE` 전제 조건 체크리스트

5. **[Drover 0.4.0–0.4.20 릴리스 노트](release-0.4.0.md)**
   - Pod 요청/Node allocatable 계산, GPU 준비성, 원자적 예약/fencing, 300–600초 안정화 및 drain 축소
   - Afterglow 상태/이벤트 API, 부분 삭제 재시도와 실제 배포 검증 범위
   - 0.4.1 patch: project에 공유된 private(GPU) flavor를 nodegroup flavor로 허용
   - 0.4.2 patch: runc가 PATH에 없는 신규 GPU worker의 join 실패(`nvidia-container-runtime --version`) 수정
   - 0.4.3 patch: 남은 boot volume 안전 정리, 미등록 worker Node 예약과 join/GPU 실패 구분
   - [v0.4.3 실제 발행·Kolla 배포·외부 연결 검증](release-0.4.0.md#tagged-043-verification-2026-10-06): 세 controller, 공개 HTTPS/인증/Swagger, 격리 자원 정리와 검증 한계
   - [0.4.4 patch(발행 완료, 운영 cutover 보류)](release-0.4.0.md#044-patch): scoped service grade, requester trust·restricted control/guest credential 실행 권한, migration 004, provisioning intent 제거와 순서 있는 cutover·rollback 전제조건
   - [0.4.6 실제 발행·DMS Lab 배포 기록](release-0.4.0.md#tagged-046-and-dms-lab-evidence-2026-10-10): trust 수명, event ID, reconciliation, 삭제 Operation 복구 및 HTTPS proxy scheme 수정
   - [0.4.7 실제 발행·DMS Lab 배포 기록](release-0.4.0.md#tagged-047-and-dms-lab-evidence): 재인가 kind admission 수정, 세 controller package/source parity와 공개 readiness·events 검증; 실제 재인가·guest rollout은 미검증
   - [0.4.8 source patch와 native 검증 경계](release-0.4.0.md#048-patch--native-all-plugin-and-zero-size-demand-corrections): 전 플러그인 설정·TLS/TokenReview·CSI socket/RBAC 및 zero-size 수요 수정; native Manila export 불일치와 실제 guest/CPU·GPU acceptance를 분리
   - [0.4.9 Sentinel writer routing](release-0.4.0.md#049-patch--sentinel-writer-routing): Kolla discovery 설정, Redis DB 7 보존, 단일 backend와 native callback/event smoke; 실제 guest/CPU·GPU acceptance와 구분
   - [0.4.10 Barbican catalog scope](release-0.4.0.md#0410-patch--configured-barbican-catalog-scope): configured interface·region·versioned endpoint 보존, public order ref의 동일 endpoint polling과 native KEK 발급·재사용 source smoke
   - [0.4.11 ERROR nodegroup cleanup](release-0.4.0.md#0411-patch--error-nodegroup-cleanup-admission): 삭제 전용 lifecycle 복구 admission, requester/project·job/default/in-flight·drain 경계 보존; 실제 all-plugin acceptance와 CPU/GPU 후속 검증 구분
   - [0.4.12 nullable operation event](release-0.4.0.md#0412-patch--nullable-durable-event-messages): 실제 payload-only GPU readiness 이벤트의 null message를 phase/sequence/payload와 보존하며 조회500을 수정; DB rewrite·fake message·이벤트 누락 없이 정상 replay
   - [0.4.12 GPU 자연축소·최종 정리 경계](release-0.4.0.md#native-gpu-natural-scale-in-and-final-cleanup-boundary): VM/Node404 뒤 Cinder `error_deleting` boot volume으로 실패한 축소, force/reset 없는 보존과 정확한 ID 정리·보존 확인
   - [0.4.13 Stampede 기본 활성화·가속기 label](release-0.4.0.md#0413-patch--default-on-stampede-and-accelerator-labels): 새 클러스터·flavor nodegroup 기본 활성화와 명시적 opt-out, 초기 worker 보존, Afterglow 정규화 GPU 타입의 `accelerator`/`afterglow.io/gpu-type` 자동 label과 Pod selector·resources 예제([사용 예제](drover-api-v1-reference.md#gpu-타입-기반-스케줄링))
   - [0.4.13 발행·배포·live 검증](release-0.4.0.md#live-default-on-and-accelerator-acceptance): 생략 필드 기본값, GPU0→1 `accelerator` nodeSelector Pod 실행·자동 label, 정리·보존 확인과 taint 없는 GPU worker의 축소 차단 경계([발행·rollout receipt](release-0.4.0.md#tagged-0413-publication-and-canonical-rollout))
   - [0.4.14 GPU API·CSI 호환](release-0.4.0.md#0414-patch--fail-closed-flavor-metadata-and-gpu-csi-tolerations): flavor metadata fail-closed, GPU NoSchedule CSI toleration, API 전용 image/taint·Pod resources/mount/scale-in과 Afterglow 별도 인계
   - [0.4.14 실제 GPU·CSI·자연축소 receipt](release-0.4.0.md#live-0414-gpu-csi-and-natural-scale-in-acceptance): GPU NoSchedule 격리, RTX3060 실행, native Cinder RWO/Manila NFS RWX I/O, 기존 600초 idle/300초 cooldown의1→0 SUCCEEDED와 실제 VM/Node/volume404·시험 자원 정리·보존
   - [0.4.15 qualification·발행·production receipt](release-0.4.0.md#0415-patch--latest-dev-wip-integration-and-distributed-worker-cutover): 로컬 service1560/3skip·SDK114·Ruff, amd64/arm64 API/Worker 실행·arm64 ownership smoke exit0·wheel; source314c7a6a + pin977a1cad, exact-SHA CI·v0.4.15 Release/Docker 성공·amd64 digests. API3·worker3 전원 exit0 후 cold restore16 tables/75,225 rows·migration 없음(4/4)·genconfig 불변·6 replicas pinned/0 restarts·API healthy·readiness200×3+public. REDIS_URL은 c1 read-only Valkey replica(c3 Sentinel master), cutover 후 Drover error 관측 없음; mixed cohort 금지·guest/failover 검증 경계 유지
   - [0.4.18 Kolla 2026.1 auth-cloud selector](release-0.4.18.md): explicit Kolla cloud selection for Drover service-project lookup; no Drover runtime or schema change
   - [0.4.19 durable delete-async SSE](release-0.4.19.md): requester-trusted durable job, operation-event replay, disconnect-safe cleanup
   - [0.4.20 sandbox-ready cluster profile and connection](release-0.4.20.md): admin network profile, self-group API access, recoverable agent-join observation, least-privilege sandbox connection endpoint

6. **[Drover 0.3.0 및 0.3.1 준비 기록](release-0.3.0.md)**
   - 구조화 요청/job 로그, opt-in `LOG_LEVEL=DEBUG`, Redis 5 종료 API 수정과 당시 검증 기록

7. **[Drover 0.2.23 릴리스 노트](release-0.2.23.md)**
   - v0.2.21 이후 패키지 통합, 인증서 회전 및 CI 개선, FastAPI/Starlette 보안 갱신
   - root wheel·Kolla 이미지 태그와 미실행 빌드·배포 검증 경계
---

**[K3s node bootstrap and VM image preparation](k3s-node-bootstrap.md):** Ubuntu patch baseline, verified K3s cache layout, and existing callback/readiness semantics.

## Drover 핵심 아키텍처 요약

```mermaid
graph TD
    Client[Afterglow / OpenStack SDK] -->|Keystone Token Auth & Catalog Discovery| API[Drover API FastAPI /v1]
    API -->|durable cluster, operation, job records| DB[(MariaDB / MySQL)]
    API -->|auxiliary cache, callback token, lock| Redis[(Redis)]
    Worker[Drover Worker Engine] -->|lease and status| DB
    Worker -->|health/cache/token helpers| Redis
    Worker -->|openstacksdk| OpenStack[Nova / Neutron / Cinder / Octavia / Keystone]
    K3sServer[K3s Server VM] -->|cloud-init Callback /v1/callback| API
```

* **Keystone Catalog Service**: service name/type `drover`; `container-infra`는 `drover-sdk`의 SDK alias일 뿐이다.
* **인증 및 권한**: 프로젝트 범위 Keystone 토큰 (`X-Auth-Token`) 및 `oslo.policy` 기반 RBAC (`drover:clusters:*`, `drover:operations:*`, `drover:admin` 등). 토큰 검증·관리자 역할 조회는 catalog의 `identity` internal endpoint만 사용하며 external/public fallback 없이 fail closed 합니다.
* **SDK 패키지**: `drover-sdk` Python 라이브러리를 통해 `conn.drover` 바인딩 및 카탈로그 자동 인지 사용

---

## 관련 링크 및 공식 참조
* [OpenStack SDK 공식 문서](https://docs.openstack.org/openstacksdk/latest/)
* [OpenStackClient CLI 공식 문서](https://docs.openstack.org/python-openstackclient/latest/)
