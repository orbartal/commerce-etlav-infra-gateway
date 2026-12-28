# CommerceETLAV InfraGate

[← CommerceETLAV Manager](https://github.com/orbartal/commerce-etlav-manager)

InfraGate provides [CommerceETLAV Tester](https://github.com/orbartal/commerce-etlav-tester) with a consistent REST interface to infrastructure services.

It allows Tester to inspect, clean, index, and retrieve the same commerce events at different stages of the event pipeline.

InfraGate is one Java/Spring Boot microservice with independent infrastructure adapters and a shared execution framework.

> **Design status:** Approved shared MVP design for Kafka and MinIO. This is an implementation specification, not implemented software.

## Table of Contents

- [1. Purpose](#1-purpose)
- [2. Documentation](#2-documentation)
- [3. Architecture](#3-architecture)
  - [3.1 Event subsystem](#31-event-subsystem)
  - [3.2 Domain concepts](#32-domain-concepts)
  - [3.3 Shared infrastructure](#33-shared-infrastructure)
  - [3.4 Resource scopes](#34-resource-scopes)
  - [3.5 SQL persistence](#35-sql-persistence)
- [4. MVP Boundaries](#4-mvp-boundaries)
- [5. REST API Standards](#5-rest-api-standards)
  - [5.1 API organization](#51-api-organization)
  - [5.2 HTTP conventions](#52-http-conventions)
  - [5.3 Configuration, settings, state, and status](#53-configuration-settings-state-and-status)
- [6. General REST APIs](#6-general-rest-apis)
  - [6.1 GG1A1 — Health](#61-gg1a1--health)
  - [6.2 GG1A2 — State](#62-gg1a2--state)
- [7. Global Validity](#7-global-validity)
  - [7.1 Startup](#71-startup)
  - [7.2 Runtime](#72-runtime)
- [8. Job Execution](#8-job-execution)
  - [8.1 Job types](#81-job-types)
  - [8.2 Execution roles](#82-execution-roles)
  - [8.3 Execution sequence](#83-execution-sequence)
  - [8.4 Timeouts](#84-timeouts)
  - [8.5 Build Job pattern](#85-build-job-pattern)
  - [8.6 Clean Job pattern](#86-clean-job-pattern)
- [9. Enrichment Status](#9-enrichment-status)
  - [9.1 Status enum](#91-status-enum)
  - [9.2 Lifecycle](#92-lifecycle)
  - [9.3 Status response](#93-status-response)
- [10. Event Retrieval](#10-event-retrieval)
  - [10.1 Shared operations](#101-shared-operations)
  - [10.2 Pagination](#102-pagination)
  - [10.3 Normalized event](#103-normalized-event)
  - [10.4 Duplicate events](#104-duplicate-events)
  - [10.5 Source access and ordering](#105-source-access-and-ordering)
- [11. Failure Handling](#11-failure-handling)
  - [11.1 REST errors](#111-rest-errors)
  - [11.2 Job failures](#112-job-failures)
  - [11.3 Cleanup and recovery](#113-cleanup-and-recovery)
  - [11.4 Consistency limitations](#114-consistency-limitations)
  - [11.5 Logs and diagnostics](#115-logs-and-diagnostics)
- [12. Tester Integration](#12-tester-integration)
  - [12.1 First Test lifecycle](#121-first-test-lifecycle)
  - [12.2 InfraGate Steps](#122-infragate-steps)
  - [12.3 Execution and validation rules](#123-execution-and-validation-rules)
- [13. Implementation](#13-implementation)
  - [13.1 Technology stack](#131-technology-stack)
  - [13.2 Application structure](#132-application-structure)
  - [13.3 Verification](#133-verification)
  - [13.4 Development and deployment](#134-development-and-deployment)
  - [13.5 Future extensions](#135-future-extensions)
  - [13.6 References](#136-references)

## 1. Purpose

CommerceETLAV is a local, Docker-based Big Data and AI/ML demonstration project.

The event subsystem uses Generator to publish commerce events to Kafka. Ingestor consumes those events and stores them in MinIO.

Tester controls the different services and verifies the results. It does not communicate directly with Kafka or MinIO.

InfraGate hides infrastructure-specific clients, offsets, object keys, and SQL lookup indexes behind standard REST APIs.

Its responsibilities are:

- Inspect selected infrastructure resources.
- Clean test data within the selected resource.
- Build lightweight SQL indexes for event retrieval.
- Provide paginated event IDs and original event data.
- Report operation status and failures.

InfraGate does not generate events, consume events on behalf of Ingestor, or decide whether a Test succeeds.

## 2. Documentation

This README is the shared specification for all InfraGate adapters. Read it before reading an adapter document.

| Document | Responsibility | Design status |
|---|---|---|
| [Kafka adapter](docs/infra-gate-kafka.md) | Kafka topic operations, enrichment, event retrieval, SQL entities, and specific failures | Approved MVP design |
| [MinIO adapter](docs/infra-gate-minio.md) | MinIO storage operations, enrichment, event retrieval, SQL entities, and specific failures | Approved MVP design |

An adapter document defines its own resource scope, detailed REST contracts, SQL schema, and operation algorithms.

This README is authoritative for the shared InfraGate contracts.

The adapter documents repeat selected shared information to provide sufficient context when read independently.

Repeated information must remain consistent with this README and the other adapter specifications.

Read this README first; the two adapter documents can then be read in either order.

To add another infrastructure adapter, add its document under `docs/` and update the documentation index and shared API inventory.

Related repositories:

| Repository | Responsibility |
|---|---|
| [Manager](https://github.com/orbartal/commerce-etlav-manager) | Overall project architecture and Docker Compose |
| [Tester](https://github.com/orbartal/commerce-etlav-tester) | Test scenarios, Task execution, validation, and reports |
| [Generator](https://github.com/orbartal/commerce-etlav-generator) | Original commerce events and Kafka publication |
| [Ingestor](https://github.com/orbartal/commerce-etlav-ingestor) | Kafka consumption and MinIO persistence |

The [Tester README](https://github.com/orbartal/commerce-etlav-tester/blob/main/README.md) owns the detailed E2E Test plan.

Section 12 records the agreed integration changes for the first Test. Tester will be synchronized with them after InfraGate is finalized.

## 3. Architecture

### 3.1 Event subsystem

Kafka contains the original events before ingestion. MinIO contains the events persisted by Ingestor.

InfraGate exposes both sources through a shared REST interface.

```mermaid
flowchart TB
    T[Tester]
    G[Generator]
    K[(Kafka)]
    I[Ingestor]
    M[(MinIO)]

    subgraph F["InfraGate — one microservice"]
        direction TB
        R["REST APIs"]
        W["Shared job executor<br/>Global validity"]
        KA["Kafka adapter"]
        MA["MinIO adapter"]
        DB[("PostgreSQL<br/>Independent adapter tables")]
        R --> W
        R --> KA
        R --> MA
        W --> KA
        W --> MA
        KA --- DB
        MA --- DB
    end

    T -->|REST command| R
    T -.->|REST query| R
    G -->|Publish| K
    K -.->|Consume| I
    I -->|S3 PUT| M
    K -.->|Consume| KA
    KA -->|Kafka Admin commands| K
    KA -.->|Kafka Admin queries| K
    MA -->|S3 DELETE| M
    MA -.->|S3 GET / LIST| M

    classDef service fill:#e8f0fe,stroke:#2563eb,color:#172554;
    classDef infra fill:#f1f5f9,stroke:#64748b,color:#0f172a;
    class T,G,I,R,W,KA,MA service;
    class K,M,DB infra;
    linkStyle 7,8 stroke:#2563eb,stroke-width:2px;
    linkStyle 9,10,12,13,14 stroke:#ea580c,stroke-width:2px;
    linkStyle 11,15,16 stroke:#16a34a,stroke-width:2px;
```

External communication conventions:

| Color | Communication |
|---|---|
| Blue | HTTP REST, from caller to receiver |
| Orange | Kafka publication, consumption, and Admin API |
| Green | MinIO S3 API, from caller to receiver |
| Gray | Internal application or database interaction |

Solid arrows represent commands or publication. Dashed arrows represent queries or consumption.

The Kafka consume arrows follow the direction of the event data. Kafka Admin arrows follow the direction of the request.

The diagram describes InfraGate's interfaces, not every communication channel in the complete Tester scenario.

### 3.2 Domain concepts

The following four concepts have cross-service meaning in the CommerceETLAV event subsystem.

| Concept | Definition |
|---|---|
| Scenario | A static definition of data or execution logic. Tester and Generator own separate Scenario entities. |
| Task / Test | One execution of a Tester Scenario, with its own Task UUID and report. |
| Dataset | A logical collection of original events defined by Generator. |
| Event | An original commerce event identified by an event UUID and belonging to a dataset. |

In the MVP, one Tester Scenario references one Generator Scenario. A Test processes and validates one dataset.

Repeated executions of a Scenario create new Task UUIDs but may reuse the original dataset and event UUIDs.

InfraGate operates on infrastructure resources and event identifiers. It does not own Tester Tasks or Scenarios.

Scenario and Task identities are transparent to InfraGate. Its APIs do not accept their IDs.

Kafka operations target a topic and its events. The dataset ID is part of the original event, not a Kafka query filter.

MinIO operations target a bucket, a dataset UUID prefix, and its event objects.

A MinIO dataset ID is a storage scope. InfraGate does not interpret it as a business dataset or Test definition.

InfraGate validates only technical requirements for locating, indexing, and retrieving stored events.

It does not validate Scenario-specific fields, compare expected datasets, perform analytics, or determine Test success.

Tester owns business assertions and comparisons across Generator, Kafka, Ingestor, and MinIO.

### 3.3 Shared infrastructure

InfraGate has one application process and one PostgreSQL database instance for its data.

Each adapter owns independent resource-specific Java logic, SQL tables, repository access, and infrastructure clients.

Reuse shared Java classes for common executor, validity, REST DTO, pagination, status, and error-handling logic where practical.

The design does not require a particular Java class hierarchy.

The adapters share:

- REST conventions and general APIs.
- Global validity state.
- One background job executor and its admission restriction.
- Enrichment status enum.
- Pagination and error contracts.
- Configuration and application logging.

PostgreSQL stores lookup indexes, enrichment status, and diagnostic information.

The original event payload remains in the corresponding infrastructure service, not in the InfraGate SQL index.

### 3.4 Resource scopes

| Property | Kafka | MinIO |
|---|---|---|
| Infrastructure resource | Topic | Bucket and dataset UUID prefix |
| Event locator | Partition and offset | Canonical object key |
| Event storage | Original Kafka record | Ingestor JSON envelope |
| Duplicate event ID | Multiple records may share the same ID | One current object per dataset and event ID |
| Emptiness check | Actual partition beginning and end offsets | Exact dataset prefix listing |
| Enrichment source | Read Kafka records in offset order | List MinIO object keys in lexicographic order |

Kafka topic names and the MinIO event bucket are configured by Manager.

For MinIO, a dataset is identified by the pair (bucket, datasetId). Events use the key `{datasetId}/{eventId}.json`.

An empty dataset and a nonexistent dataset are equivalent in an existing bucket.

A nonexistent bucket or Kafka topic is a missing infrastructure resource, not an empty one.

The Manager deployment ensures the required topics and buckets exist. InfraGate does not create or delete topics or buckets.

### 3.5 SQL persistence

The shared InfraGate PostgreSQL instance contains four adapter-specific tables.

| Adapter | Enrichment parent | Event-index child | Unique resource identity |
|---|---|---|---|
| Kafka | kafka_topic_enrichment | kafka_event_offset | topic |
| MinIO | minio_dataset_enrichment | minio_event_index | bucket_name, dataset_id |

Both adapters use the same parent-child persistence pattern.

- Every table has a random UUIDv4 primary key named id.
- One parent represents the current enrichment of one selected resource.
- Each child references its parent using the adapter-specific foreign key.
- The parent stores status, exact indexed count when enabled, diagnostic message, and update and enrichment times.
- Each child stores the original event ID and its continuous, zero-based SQL position.
- Each adapter enforces uniqueness of the parent ID and position pair.
- Kafka also stores actual partition and message offset; the event ID is non-unique.
- MinIO enforces uniqueness of the parent ID and event ID pair and reconstructs object keys from UUIDs.

The SQL position is independent of Kafka offsets or Generator's eventSequence.

Do not store event payloads or redundant source locator fields in the index.

Read a usable parent, its count, and the selected child rows in a consistent SQL observation.

The adapter documents define all columns, SQL data types, constraints, and entity relationship diagrams.

## 4. MVP Boundaries

- One local InfraGate instance.
- One Tester Task at a time.
- At most one active InfraGate background job across all adapters.
- No parallel jobs, durable job queue, or distributed coordination.
- Tester is the primary application client. A human may use the same APIs for investigation and manual cleanup.
- Tester ensures that data is stable before cleanup, during enrichment, and during validation.
- InfraGate detects unexpected changes it can observe. It does not guarantee a transactional snapshot of infrastructure data.
- No automatic job retries, resume, or service recovery.
- No callback, notification, or cancellation API.
- Kafka uses one target topic, one partition, and one dataset per Test/topic in MVP.
- MinIO uses one configured event bucket, with bucket versioning disabled and canonical dataset and event UUID keys.
- MinIO supports multiple datasets in that bucket, while a Test operates on only its selected dataset.

Different Kafka records can carry the same event ID. InfraGate must preserve these duplicate records.

Repeated MinIO writes to the same event object's key overwrite the previous object in the MVP.

MinIO bucket and dataset listing do not require event enrichment. They use direct S3 requests and temporary in-memory lists.

The expected small storage-resource population justifies this design.

| Assumption | MVP | Future planning |
|---|---|---|
| Event buckets | One | One can still serve all Tests; a small number of additional buckets may be added |
| Concurrent Tests | One | No more than 1,000 |
| Retained nonempty datasets | Normally fewer than 1,000 | No more than 10,000 |
| Kafka enrichment partitions | One | Multiple partitions may be supported later |
| Active InfraGate jobs | One globally | Parallel execution may be supported later |

The future numbers are planning assumptions, not additional runtime limits.

See the adapter documents for detailed scope, assumptions, and limitations.

## 5. REST API Standards

### 5.1 API organization

| Group ID | Group | Number of approved APIs |
|---|---|---:|
| GG1 | General | 2 |
| KG1 | Kafka — Topics | 3 |
| KG2 | Kafka — Enrichment | 2 |
| KG3 | Kafka — Events | 2 |
| MG1 | MinIO — Storage | 4 |
| MG2 | MinIO — Enrichment | 2 |
| MG3 | MinIO — Events | 2 |
| **Total** | | **17** |

There are two General APIs, seven Kafka APIs, and eight MinIO APIs.

There are four asynchronous job admission endpoints. All remaining endpoints are synchronous queries.

API IDs are permanent documentation identifiers. An API keeps its ID if its HTTP method, path, request, or response changes.

The complete API inventory is below. See the adapter documents for request parameters, response examples, and native operations.

| API ID | Method | Path | Success | Purpose |
|---|---|---|---:|---|
| GG1A1 | GET | `/actuator/health` | 200 | Process health |
| GG1A2 | GET | `/api/v1/state` | 200 | Global validity |
| KG1A1 | GET | `/api/v1/kafka/topic/topics/{topic}/offsets` | 200 | Current Kafka offsets |
| KG1A2 | GET | `/api/v1/kafka/topic/topics/{topic}/empty` | 200 | Check topic emptiness |
| KG1A3 | DELETE | `/api/v1/kafka/topic/topics/{topic}/events` | 202 | Submit Kafka Clean Job |
| KG2A1 | POST | `/api/v1/kafka/enrichment/topics/{topic}/prepare` | 202 | Submit Kafka Build Job |
| KG2A2 | GET | `/api/v1/kafka/enrichment/topics/{topic}/status` | 200 | Kafka enrichment status |
| KG3A1 | GET | `/api/v1/kafka/event/summary/topics/{topic}/events` | 200 | Paginated Kafka event IDs |
| KG3A2 | GET | `/api/v1/kafka/event/details/topics/{topic}/events/{eventId}` | 200 | Paginated matching Kafka records |
| MG1A1 | GET | `/api/v1/minio/storage/buckets` | 200 | Paginated bucket names |
| MG1A2 | GET | `/api/v1/minio/storage/buckets/{bucket}/datasets` | 200 | Paginated dataset UUIDs |
| MG1A3 | GET | `/api/v1/minio/storage/buckets/{bucket}/datasets/{datasetId}/empty` | 200 | Check dataset emptiness |
| MG1A4 | DELETE | `/api/v1/minio/storage/buckets/{bucket}/datasets/{datasetId}/events` | 202 | Submit MinIO Clean Job |
| MG2A1 | POST | `/api/v1/minio/enrichment/buckets/{bucket}/datasets/{datasetId}/prepare` | 202 | Submit MinIO Build Job |
| MG2A2 | GET | `/api/v1/minio/enrichment/buckets/{bucket}/datasets/{datasetId}/status` | 200 | MinIO enrichment status |
| MG3A1 | GET | `/api/v1/minio/event/summary/buckets/{bucket}/datasets/{datasetId}/events` | 200 | Paginated MinIO event IDs |
| MG3A2 | GET | `/api/v1/minio/event/details/buckets/{bucket}/datasets/{datasetId}/events/{eventId}` | 200 | Paginated matching MinIO event |

No request body is required by the MVP APIs.

Only KG3A1, KG3A2, MG1A1, MG1A2, MG3A1, and MG3A2 accept the standard pagination query parameters.

Resource and enrichment queries do not require READY. Event queries require an enabled enrichment and global validity.

The first Test does not use GG1A1, KG1A1, MG1A1, or MG1A2. These APIs remain available for manual diagnostics and exploration.

### 5.2 HTTP conventions

- Application REST paths begin with `/api/v1`.
- Adapter paths begin with `/api/v1/{adapter}`, followed by the operation group and resource path.
- Do not include an application-level `/infragate` prefix. Manager can configure an external routing prefix separately.
- `GET` queries existing information.
- `POST` starts an operation, while `DELETE` requests scoped cleanup.
- Use HTTP 200 for a successful synchronous query.
- Use HTTP 202 Accepted for successful admission of an asynchronous job, with no response body.
- JSON is used for structured request and response bodies.
- UUIDs are represented as UUID strings.
- Technical timestamps use ISO-8601 UTC.
- Error responses follow Section 11.

The Spring Boot Actuator endpoint is outside the versioned application API prefix.

### 5.3 Configuration, settings, state, and status

| Term | Meaning |
|---|---|
| Configuration | Static Spring Boot and environment values provided before startup. |
| Settings | Runtime values that a caller may modify through an explicit API. |
| State | Actual internal operational information, such as the global validity flag. |
| Status | A reported outcome or lifecycle enum for a particular enrichment. |

InfraGate exposes no configuration or runtime setting modification APIs in MVP.

State and enrichment status cannot be changed directly by a caller.

## 6. General REST APIs

The General APIs are shared by all adapters and have the group ID GG1.

| API ID | HTTP method | Path | Purpose |
|---|---|---|---|
| GG1A1 | GET | `/actuator/health` | Query service health |
| GG1A2 | GET | `/api/v1/state` | Query InfraGate operational state |

Both APIs remain accessible while InfraGate's global validity is false.

### 6.1 GG1A1 — Health

```http
GET /actuator/health
```

| Property | Contract |
|---|---|
| Request path parameters | None |
| Request query parameters | None |
| Request body | None |
| Success | HTTP 200 |

Example response:

```json
{
  "status": "UP"
}
```

Use the Spring Boot Actuator health endpoint for process-level health.
Configure it independently of the global validity flag and adapter readiness checks.

Health answers whether the microservice is running and responsive. It is independent of operational validity.

A running but invalid InfraGate can report `UP`. The health endpoint does not certify that its adapters can process requests.

### 6.2 GG1A2 — State

```http
GET /api/v1/state
```

| Property | Contract |
|---|---|
| Request path parameters | None |
| Request query parameters | None |
| Request body | None |
| Success | HTTP 200 |

Example when InfraGate is valid:

```json
{
  "valid": true
}
```

Example when InfraGate is invalid:

```json
{
  "valid": false
}
```

Return the current in-memory validity flag. This query does not modify the flag or initiate recovery.

Return HTTP 200 in both cases, because the state query itself succeeded.

## 7. Global Validity

### 7.1 Startup

InfraGate owns one in-memory Boolean flag named `valid`.

1. Initialize `valid=false`.
2. Perform basic startup checks for the configured adapters, their dependencies, and required SQL schema.
3. Reconcile interrupted ENRICHING and DELETING rows for both adapters to FAILED, retaining their data.
4. Set `valid=true` only after successful checks and reconciliation.

Until startup completes successfully, reject operational REST requests and job admission.

### 7.2 Runtime

An error that prevents InfraGate from maintaining consistent internal state sets `valid=false` for the entire microservice.

For example, a worker may lose access to PostgreSQL before recording an operation failure.

| Validity | Operational APIs | Job admission | General APIs |
|---|---|---|---|
| true | Allowed subject to resource and operation checks | Allowed subject to the global execution restriction | Accessible |
| false | Rejected | Rejected | Accessible |

An ordinary failed job does not invalidate the entire service if its failure can be recorded consistently.

An invalid InfraGate remains running to allow human investigation. It must not automatically restart or restore its validity.

Reject new operational requests and job admissions. The worker must not begin a new job while global validity is false.

Keep GG1A1 and GG1A2 accessible. A process may be healthy but operationally invalid.

There is no API to change validity. Only a successful user-initiated restart restores it after investigation.

## 8. Job Execution

### 8.1 Job types

| Job | Purpose |
|---|---|
| Build Job | Create a complete SQL enrichment index for the selected resource. |
| Clean Job | Delete data in the selected infrastructure resource and remove its associated SQL enrichment. |

Each adapter defines its own resource-specific implementation of these operations.

Build and Clean Jobs run asynchronously, using one shared executor across all adapters.

### 8.2 Execution roles

| Role | Responsibility |
|---|---|
| HTTP request handler | Check immediate admission conditions, submit the job, and return HTTP 202. |
| Background worker | Persist the operation status, perform infrastructure and SQL operations, and record completion or failure. |

The HTTP request handler does not wait for the job to start or finish.

It does not persist the job's running status or perform blocking infrastructure or SQL calls during job admission.

Infrastructure-dependent validation takes place in the worker after admission.

Use a single-thread `ExecutorService` with a reusable worker. This does not limit the entire web server to two physical threads.

Reject conflicting job admission with HTTP 409. Do not queue another accepted job behind an active one.

Release the execution slot only after the worker has actually stopped, including after a timeout or failure.

The global execution slot applies equally to all four job-admission APIs.

A job for one adapter conflicts with an active job for the other adapter.

Reject concurrent submissions without introducing a durable queue or separate in-memory enrichment status reservation.

An accepted job is independent of the HTTP request. Caller timeout or disconnection does not cancel it.

### 8.3 Execution sequence

```mermaid
sequenceDiagram
    participant T as Tester
    participant H as InfraGate REST handler
    participant W as Shared worker
    participant DB as PostgreSQL
    participant S as Infrastructure service

    T->>H: Submit Build or Clean Job
    H->>W: Admit job
    H-->>T: HTTP 202 Accepted
    par Background operation
        W->>DB: Set ENRICHING or DELETING
        W->>S: Perform adapter operations
        W->>DB: Write result or remove completed cleanup index
    and Separate polling Step
        loop Until expected terminal status
            T->>H: Query enrichment status
            H->>DB: Read persisted status
            DB-->>H: Status
            H-->>T: HTTP 200 with status
        end
    end
```

The worker records the running status as its first job action. It can begin before HTTP 202 reaches the caller.

No separate in-memory enrichment status reservation or status overlay is used in MVP.

A status query may briefly return the previous persisted state before the worker starts. This is an accepted MVP limitation.

### 8.4 Timeouts

| Timeout | Default | Scope |
|---|---|---|
| REST operation timeout | 20 seconds | Synchronous API operations |
| Background job timeout | 5 minutes (300 seconds) | Each Build or Clean Job |

Both values are configurable through static application configuration.

The background job timer starts when the worker begins execution.

A timed-out job fails. Stop starting new actions, terminate the operation safely, and record the failure where possible.

Do not release the worker slot until the job has actually stopped.

### 8.5 Build Job pattern

Both adapters follow the same basic sequence:

1. Persist ENRICHING, creating the resource's parent row if necessary.
2. Remove the old child index so it cannot be served during rebuilding.
3. Enumerate the complete source scope in its defined order.
4. Validate the technical information needed for each entry.
5. Assign continuous zero-based positions and persist rows in bounded batches.
6. Verify completion and adapter-specific consistency.
7. Commit READY and the exact total count.

An existing READY or FAILED enrichment can be explicitly rebuilt. The previous index is not retained as a fallback.

Kafka scans the readable records in offset order and validates the original event and dataset UUIDs.

MinIO lists canonical event object keys and extracts the event UUID without retrieving JSON payloads.

Both process the source in one forward enumeration. SQL index maintenance has additional cost.

For an existing empty resource, a successful Build Job returns READY with totalCount=0.

Failure stops the Build and preserves committed partial rows. It never exposes an incomplete index as usable.

### 8.6 Clean Job pattern

Cleanup removes both source event data and its associated SQL enrichment in one asynchronous operation.

Both adapters use the following order:

1. Persist DELETING, creating a parent row if necessary.
2. Delete the selected Kafka records or MinIO dataset objects.
3. Verify actual source emptiness.
4. Delete the associated event-index child rows.
5. Delete the associated enrichment parent.

Only after the final SQL cleanup does the operation complete successfully.

Kafka deletes records using the Admin API without deleting or recreating the topic.

MinIO deletes objects under the exact dataset UUID prefix in bounded batches without deleting the bucket.

The parent remains in DELETING while the source operation runs. This identifies an interrupted cleanup after a restart.

If source deletion or verification fails, retain SQL data and record FAILED where possible.

Successful cleanup reports NOT_ENRICHED. Tester must still perform an independent emptiness query before continuing.

See the adapter specifications for the native deletion algorithms and resource-specific verification.

## 9. Enrichment Status

### 9.1 Status enum

Every adapter uses the same five enrichment statuses.

| Status | `isEnable` | totalCount | Meaning |
|---|---|---|---|
| NOT_ENRICHED | false | null | No current usable enrichment |
| ENRICHING | false | null | Build Job in progress |
| READY | true | Exact count | Complete and usable index |
| DELETING | false | null | Clean Job in progress; old index is unusable |
| FAILED | false | null | Operation failed or the enrichment became invalid |

The enum contains an immutable Boolean attribute named `isEnable`.

Event retrieval checks this attribute to determine enrichment usability.
It does not hard-code a comparison to one enum value.

Only READY has isEnable=true in MVP.

The status flag is internal and is not an additional REST response property or SQL Boolean column.

Global validity and enrichment usability are separate checks. Both must permit event retrieval.

Status queries and resource inspection do not require `isEnable=true`.

### 9.2 Lifecycle

```mermaid
stateDiagram-v2
    [*] --> NOT_ENRICHED
    NOT_ENRICHED --> ENRICHING: Build starts
    READY --> ENRICHING: Rebuild starts
    FAILED --> ENRICHING: Explicit new Build
    ENRICHING --> READY: Build succeeds
    ENRICHING --> FAILED: Build fails or is interrupted
    READY --> FAILED: Detected inconsistent data
    NOT_ENRICHED --> DELETING: Clean starts
    READY --> DELETING: Clean starts
    FAILED --> DELETING: Explicit Clean
    DELETING --> NOT_ENRICHED: Clean succeeds
    DELETING --> FAILED: Clean fails or is interrupted
```

The running status is persisted when the worker starts, not during the HTTP request.

A successful Build Job creates a usable index. A successful Clean Job removes the enrichment and its associated data.

An existing resource without a current enrichment record reports `NOT_ENRICHED`.

This status alone does not prove that the underlying resource is empty. A resource-specific emptiness check provides that confirmation.

An unsuccessful or interrupted operation never becomes `READY`.

### 9.3 Status response

Each adapter's status query returns its resource identity and the following shared fields.

Kafka returns topic; MinIO returns bucket and datasetId.

| Field | Meaning |
|---|---|
| status | Current persisted enrichment status |
| totalCount | Exact number of indexed records when enabled, including zero; otherwise null |
| message | Optional short explanation of current status or failure |

The status API is a synchronous query. It does not wait for the background operation.

Example Kafka status:

```json
{
  "topic": "stores.commerce.events",
  "status": "READY",
  "totalCount": 1000
}
```

Example MinIO status:

```json
{
  "bucket": "stores.commerce.events",
  "datasetId": "550e8400-e29b-41d4-a716-446655440000",
  "status": "FAILED",
  "totalCount": null,
  "message": "Invalid event object key."
}
```

A successful status query returns HTTP 200 even if the job status is FAILED.

If the status query itself fails, return the applicable REST error.

## 10. Event Retrieval

### 10.1 Shared operations

Each adapter provides two event retrieval APIs.

| Operation | Response items | Default page size |
|---|---|---:|
| Event summaries | Event ID UUID strings only | 100 |
| Event details by ID | Complete normalized event objects matching the requested event ID | 10 |

Both require usable enrichment and global validity.

Both APIs use deterministic adapter-specific ordering. The adapter document defines the ordering and storage lookup strategy.

Kafka summaries preserve actual record order, including duplicates. MinIO summaries preserve lexicographic object-key order.

These summary responses contain only original event IDs, not complete events.

The details query targets one event ID and reads the selected matching records or object from the original source.

### 10.2 Pagination

| Request query parameter | Default | Constraint |
|---|---:|---|
| index | 0 | Zero-based page index; nonnegative integer |
| size | 100 or 10 | Integer from 1 through 1000 |

The default size depends on the operation:

- size=100 for KG3A1 and MG3A1 event summaries, and MG1A1 and MG1A2 resource listings.
- size=10 for KG3A2 and MG3A2 event details.

All six paginated APIs use the same response envelope.

Example summary page:

```json
{
  "index": 0,
  "size": 100,
  "totalCount": 3,
  "responseCount": 3,
  "items": [
    "a7f00000-0000-4000-8000-000000000001",
    "a7f00000-0000-4000-8000-000000000002",
    "a7f00000-0000-4000-8000-000000000001"
  ]
}
```

- `totalCount`: Exact number of matching indexed records across all pages.
- `responseCount`: Number of results in the response; exactly the length of `items`.
- `items`: The results of the current page.
- Preserve duplicate event IDs in event pages. Event counts refer to records or objects, not distinct event IDs.
- A valid page beyond the last result returns HTTP 200, the unchanged total count, and an empty items array.
- An unknown event ID on the details API returns HTTP 404, not a successful empty collection.

For a successful empty collection, both counts are zero. A known event ID may have no results on an out-of-range details page.

Compute page bounds with checked integer arithmetic:

```text
startPosition = index * size
endPosition = startPosition + size
```

The upper bound is exclusive. Reject invalid parameters or arithmetic overflow with HTTP 400 INVALID_REQUEST.

**Event-summary pagination**

Both adapters use their continuous SQL index positions for direct numeric page access.

For index=5000 and size=100, select positions 500000 through 500099 using the parent ID and indexed range.

The B-tree index on (parent foreign key, position) supports approximate O(log N + K) index access.

N is the number of indexed records and K is the number of rows returned. This is not strictly constant-time retrieval.

Actual database access depends on the combined index size, query plan, storage, and caching.

Use the exact count stored in the READY parent. Do not scan or skip all previous pages with SQL OFFSET.

Both adapters return summary IDs from SQL without downloading the selected original event payloads.

Kafka still performs its required native offset consistency checks.

**Details pagination**

Filter the current index by the requested event UUID before applying pagination.

Kafka may have multiple matches, so pagination applies to the filtered, position-ordered collection.

MinIO has at most one match in the selected dataset but uses the same response envelope.

Do not apply an absolute summary-position range to the filtered detail results.

**MinIO Storage pagination**

MG1A1 and MG1A2 do not use enrichment or SQL. They collect the complete native bucket or dataset listing.

Sort the result in memory, calculate its exact size, and select the requested range.

ListObjectsV2 uses continuation tokens rather than arbitrary numeric page access.

An exact totalCount requires reading the complete relevant listing, including all continuation pages.

The expected limited bucket and dataset population makes this sufficient for the MVP.

These live listings are not persistent snapshots across requests.

### 10.3 Normalized event

Each event details item contains exactly four top-level fields.

| Field | Type | Meaning |
|---|---|---|
| eventId | UUID string | Identity of the original Generator event |
| datasetId | UUID string | Identity of its original dataset |
| payload | JSON object | Complete original Generator event |
| metadata | JSON object | Adapter-specific infrastructure information |

Both adapters preserve the same original event payload. Infrastructure and Ingestor storage metadata must not be mixed into it.

The original payload follows the [Manager event specification](https://github.com/orbartal/commerce-etlav-manager/blob/main/docs/events.md) and Generator's contract.

The adapter documents define the exact metadata fields and the extraction of the original event from its source.

Tester compares selected original event fields in MVP. InfraGate still returns the full payload.

The metadata describes the source and is separate from original Generator data.

| Adapter | Metadata fields |
|---|---|
| Kafka | topic, partition, offset, key, timestamp, headers |
| MinIO | bucket, objectKey, ingestedAt, storedAt |

The exact metadata types and validation rules are defined in the adapter documents.

For MinIO, both Ingestor timestamps are required and must be valid ISO-8601 UTC values.

MinIO Build does not read them. Validate them when retrieving the actual event object.

### 10.4 Duplicate events

The event ID is not necessarily unique among stored infrastructure records.

Kafka preserves one index entry per actual record. Summary pages may contain the same event ID multiple times.

The details API also paginates all matching records. It does not silently select only one match.

The same pagination contract is used for MinIO, which has at most one current object per event ID within a dataset.

### 10.5 Source access and ordering

| Behavior | Kafka | MinIO |
|---|---|---|
| Build source | Readable records, with UUID extraction | Object keys only |
| Summary data source | SQL event index | SQL event index |
| Summary order | Actual Kafka offset order | Lexicographic object-key order |
| Detail retrieval | Exact partition and offset | GetObject for the reconstructed object key |
| Source consistency | Offset boundary checks and exact-record verification | Selected object, IDs, and required metadata checks |

MinIO's logical eventSequence order is not the same as the order of its randomly generated UUID object keys.

Tester sorts retrieved MinIO details by eventSequence before comparing the logical sequence with Generator.

Kafka records remain in actual offset order.

The original MinIO object payload requires one native GetObject operation per selected object.

For a summary page with 100 distinct IDs, Tester makes 100 details requests and InfraGate makes 100 GetObject calls.

The MVP has no multi-ID details API, batch retrieval API, or parallel object retrieval requirement.

Later versions may improve communication overhead or ordering. They must preserve the approved MVP contracts until redesigned.

## 11. Failure Handling

### 11.1 REST errors

Use the same common error envelope as Tester.

```json
{
  "errorCode": "ENRICHMENT_NOT_READY",
  "message": "The requested resource has no usable enrichment."
}
```

The HTTP status belongs to the HTTP response itself.

`errorCode` is machine-readable. `message` is a short human-readable description.

| HTTP status | Error code | Condition |
|---:|---|---|
| 400 | INVALID_REQUEST | Invalid request, identifier, or pagination parameter |
| 404 | TOPIC_NOT_FOUND | Selected Kafka topic does not exist during an applicable synchronous query |
| 404 | BUCKET_NOT_FOUND | Selected MinIO bucket does not exist during an applicable synchronous query |
| 404 | EVENT_NOT_FOUND | No records match the requested event ID |
| 409 | ENRICHMENT_NOT_READY | Event retrieval requires a usable enrichment |
| 409 | OPERATION_CONFLICT | Another conflicting operation is active |
| 500 | INTERNAL_ERROR | Unexpected service or infrastructure failure; service is invalid |
| 500 | OPERATION_TIMEOUT | Synchronous operation exceeded its configured timeout |

The resource-not-found codes apply to the corresponding adapters.

An asynchronous job accepted before resource-dependent validation may subsequently report FAILED instead of a synchronous resource-not-found error.

No new common error categories are required for MVP.

For global invalidity, reuse HTTP 500 with `INTERNAL_ERROR` and a short explanation that InfraGate is invalid.

Do not expose stack traces or sensitive internal details in REST responses.

### 11.2 Job failures

An HTTP 202 response confirms admission only. It does not confirm job execution or success.

When a job fails after admission, persist `FAILED` and a short diagnostic message where possible.

A successful status query of a failed job returns HTTP 200 with status `FAILED`.

An unsuccessful status query returns the applicable REST error instead.

A Build Job stops at the first technical error.

Kafka fails Build on malformed record JSON or missing or invalid required UUIDs.

MinIO fails Build on invalid canonical object keys. The Build does not download and validate event payloads.

Preserve partially populated SQL rows for manual investigation. Do not expose partial data through event retrieval.

Do not automatically delete failure evidence, retry, or rebuild the affected index.

### 11.3 Cleanup and recovery

A Clean Job marks its index unusable before deleting infrastructure data.

If cleanup fails, do not report a successful final status. Preserve whatever diagnostic data remains.

Set global `valid=false` if PostgreSQL failure prevents reliable outcome recording or consistent SQL cleanup.

A detected unexpected source change or invalid indexed source record invalidates the affected enrichment.

Record FAILED when possible and reject retrieval with HTTP 409 ENRICHMENT_NOT_READY.

MinIO also rejects an invalid stored JSON envelope, identifier mismatch, or missing or malformed required Ingestor metadata.

InfraGate must not serve a successful partial page.

An ordinary transient request or dependency failure does not itself prove that the index is stale.

On startup, reconcile interrupted ENRICHING and DELETING jobs to FAILED and preserve remaining data for investigation.

Do not automatically resume interrupted Build or Clean Jobs.
MVP recovery requires manual investigation and an explicit subsequent operation.

Only a successful manual restart restores global validity after a service-wide failure.

### 11.4 Consistency limitations

Tester is responsible for stabilizing data before cleanup, and from Build through validation.

Neither adapter provides a transactional snapshot spanning its source and PostgreSQL.

Kafka checks current partition and offset boundaries before and after retrieval and validates selected records.

MinIO summaries read only SQL. Details validate only the selected object, its identifiers, and required metadata.

New MinIO objects or an overwrite may not be detected by an unrelated summary or details request.

Do not introduce additional full-dataset scans, object versioning, or fingerprints to improve the MVP detection guarantees.

See the adapter-specific failure and recovery sections for detailed rules.

### 11.5 Logs and diagnostics

Record resource identity, operation, relevant status transitions, timings, failures, and technical context in application logs.

Persist a short diagnostic message in the enrichment parent when possible.

Do not expose credentials, complete event payloads, or raw stack traces in REST error responses.

Keep failure evidence available for investigation rather than automatically deleting it.

## 12. Tester Integration

The complete Test implementation contract belongs to the [Tester repository](https://github.com/orbartal/commerce-etlav-tester).

This section records the approved integration target for the upcoming Tester README update.

### 12.1 First Test lifecycle

The first event-only E2E Test validates the events at Generator, Kafka, Ingestor, and MinIO.

It contains 42 logical Steps.

| Phase | First Step | Last Step | Count | Execution policy |
|---|---:|---:|---:|---|
| SETUP | 1 | 20 | 20 | ON_SUCCESS |
| SCENARIO | 21 | 36 | 16 | ON_SUCCESS |
| TEARDOWN | 37 | 42 | 6 | ALWAYS |
| Total | 1 | 42 | 42 | |

The inclusive SCENARIO boundaries are represented by `new TestPhases(21, 36)`.

The [complete Step list](docs/infra-gate-minio.md#93-complete-logical-step-list) is recorded in the MinIO adapter document.

The [Kafka E2E diagram](docs/infra-gate-kafka.md#157-e2e-sequence-diagram) illustrates the approved interaction order.

### 12.2 InfraGate Steps

| Step | Phase | API ID | Purpose |
|---:|---|---|---|
| 3 | SETUP | GG1A2 | Require global valid=true |
| 12 | SETUP | KG1A3 | Submit Kafka Clean Job |
| 13 | SETUP | KG2A2 | Wait for Kafka NOT_ENRICHED |
| 14 | SETUP | KG1A2 | Require Kafka empty=true |
| 15 | SETUP | MG1A4 | Submit MinIO Clean Job |
| 16 | SETUP | MG2A2 | Wait for MinIO NOT_ENRICHED |
| 17 | SETUP | MG1A3 | Require MinIO empty=true |
| 27 | SCENARIO | KG2A1 | Submit Kafka Build Job |
| 28 | SCENARIO | KG2A2 | Wait for Kafka READY |
| 29 | SCENARIO | MG2A1 | Submit MinIO Build Job |
| 30 | SCENARIO | MG2A2 | Wait for MinIO READY |
| 31 | SCENARIO | KG3A1 | Retrieve and validate Kafka summary pages |
| 32 | SCENARIO | KG3A2 | Retrieve and validate Kafka event details |
| 34 | SCENARIO | MG3A1 | Retrieve and validate MinIO summary pages |
| 35 | SCENARIO | MG3A2 | Retrieve and validate MinIO event details |
| 40 | TEARDOWN | KG2A2 | Verify no attempted Kafka job remains active |
| 41 | TEARDOWN | MG2A2 | Verify no attempted MinIO job remains active |

Steps 33 and 36 validate Kafka ordering and MinIO logical ordering locally in Tester.

Step 42 generates and persists the final report.

The first Test does not require a separate GG1A1 health Step, KG1A1 offset Step, or the two MinIO resource-listing APIs.

Those APIs support manual testing and investigation.

### 12.3 Execution and validation rules

Establish quiescence before submitting either cleanup.

Complete the Kafka cleanup and independent emptiness query before starting MinIO cleanup.

Enable Ingestor and verify its state before enabling Generator.

After publication and processing finish, disable both and establish stable source data before enrichment.

Submit and poll Kafka Build before submitting and polling MinIO Build.

Each submitting Step records the attempt before sending its request, requires HTTP 202, and does not wait for the job.

Separate polling Steps use Tester's REPEAT_DELAY behavior and its existing Step limits.

| Job | Active status | Successful terminal status |
|---|---|---|
| Build | ENRICHING | READY |
| Clean | DELETING | NOT_ENRICHED |

After cleanup, the independent emptiness query is required. NOT_ENRICHED alone is insufficient.

No extra callbacks, notification mechanisms, or changes to the generic Task executor are needed.

Tester validates the expected and actual event counts and IDs, together with these five original payload fields:

- eventId
- datasetId
- eventSequence
- eventType
- retailClientId

Compare Kafka in offset order. Sort MinIO details by eventSequence before validating the logical sequence.

MinIO's strict technical timestamp validation is an InfraGate responsibility, not a new Tester business assertion.

Tester may include all Ingestor counters in its report without requiring equality for every counter.

The MVP stops validation at the first discrepancy.

A failed job, failed query, timeout, or validation mismatch fails the Test through Tester's execution policy.

During Teardown, check both types of job for each adapter if the Test attempted a relevant operation.

An admission timeout or lost response does not establish that the background job failed to start.

Retain failure evidence. The Tester manual review policy remains unchanged.

InfraGate does not update Tester Task or Report tables.

## 13. Implementation

### 13.1 Technology stack

| Technology | Responsibility |
|---|---|
| Java 27 | Application implementation |
| Spring Boot 4 | REST services, dependency injection, configuration, Actuator |
| Maven | Build and test |
| PostgreSQL | Persistence of adapter enrichment indexes and status |
| Lightweight SQL access | Adapter-specific SQL operations |
| Apache Kafka Java clients | Kafka record and Admin API access |
| AWS SDK for Java v2 S3 APIs | MinIO listing, object retrieval, and cleanup |
| OpenAPI | REST API contracts and DTO documentation |
| Docker and Docker Compose | Local deployment through Manager |

SQL schema initialization and migrations must be reproducible.

This is the planned stack. The repository documentation specifies the system before its implementation.

### 13.2 Application structure

Implement the following responsibilities independently:

- General REST controllers and shared error handling.
- Global validity and startup reconciliation.
- Shared job executor and timeouts.
- Kafka adapter controllers, job logic, SQL access, and Kafka client operations.
- MinIO adapter controllers, job logic, SQL access, and S3 client operations.

Do not create a separate application or database instance for every adapter.

Implement the shared patterns once where practical and keep infrastructure-specific logic in its respective adapter.

### 13.3 Verification

Test General API behavior for both valid and invalid service states.

Test that admission rejects conflicting jobs and returns before infrastructure work completes.

Test the shared pagination, status transitions, timeouts, and error envelopes.

Adapter-specific tests cover actual infrastructure cleanup, enrichment, retrieval, and failure scenarios.

Verify direct summary position-range queries and the filtered details pagination contract.

Verify that Kafka duplicate records are preserved and MinIO writes use one current object per canonical key.

Verify that MinIO Build and summary retrieval do not download event payloads.

Verify that failures are scoped to the affected enrichment whenever a reliable outcome can be persisted.

Verify both adapters share the same global execution slot and validity flag.

The adapter documents contain detailed unit, integration, concurrency, and recovery verification scenarios.

These describe expected behavior, not results of tests that have already run.

### 13.4 Development and deployment

The Manager repository owns Docker Compose, infrastructure provisioning, service names, and network routing.

InfraGate is built and deployed as one microservice. It uses the shared PostgreSQL instance for both adapter data models.

Use the Maven project to compile and test the Java application and package it into its Docker image.

Implement repeatable schema initialization or migrations for the four adapter tables and their indexes.

The Manager deployment ensures the configured Kafka topic exists before operational use.

The planned minio-init service provisions the required MinIO event bucket.

Do not hard-code deployment addresses or credentials in the application.

| Shared configuration | MVP value or responsibility |
|---|---|
| PostgreSQL connection | Deployment-supplied connection settings |
| REST operation timeout | 20 seconds, independently configurable |
| Background job timeout | 300 seconds, independently configurable |
| Global concurrency | One active Build or Clean Job across all adapters |
| Kafka client | Configured broker endpoints and selected test scope |
| MinIO S3 client | Configured endpoint, credentials, region, addressing, and event bucket |
| Logs | Application diagnostics without credentials or unnecessary event payloads |

Configuration is static. No runtime API modifies these values.

Configure native client timeouts within the applicable remaining REST or job budget.

Publish the REST contracts through OpenAPI. Use the API IDs in documentation and integration tests.

Keep General health and state diagnostics accessible while operational requests are disabled.

The exact Maven modules, implementation classes, environment property names, ports, and Compose wiring belong to implementation.

Follow the Manager and adapter specifications rather than inventing competing deployment contracts.

### 13.5 Future extensions

The MVP favors simple, reliable implementation over broad scalability and recovery mechanisms.

Potential later extensions include parallel jobs, completion notifications, automatic recovery, stronger source consistency, and additional adapters.

Possible adapter-specific improvements include Kafka multi-partition indexing and MinIO batch retrieval or logical-sequence indexing.

They are optional future work, not MVP requirements.

### 13.6 References

- [CommerceETLAV Manager architecture](https://github.com/orbartal/commerce-etlav-manager/blob/main/docs/architecture.md)
- [Kafka adapter specification](docs/infra-gate-kafka.md)
- [MinIO adapter specification](docs/infra-gate-minio.md)
- [Apache Kafka documentation](https://kafka.apache.org/documentation/)
- [PostgreSQL documentation](https://www.postgresql.org/docs/)
- [AWS SDK for Java v2 documentation](https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/home.html)
- [Spring Boot documentation](https://docs.spring.io/spring-boot/)
- [Docker Compose documentation](https://docs.docker.com/compose/)
