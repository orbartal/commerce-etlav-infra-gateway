# CommerceETLAV InfraGate

[← CommerceETLAV Manager](https://github.com/orbartal/commerce-etlav-manager)

InfraGate provides [CommerceETLAV Tester](https://github.com/orbartal/commerce-etlav-tester) with a consistent REST interface to infrastructure services.

It allows Tester to inspect, clean, index, and retrieve the same commerce events at different stages of the event pipeline.

InfraGate is one Java/Spring Boot microservice with independent infrastructure adapters and a shared execution framework.

> **Design status:** Shared MVP specification. Kafka design is agreed. MinIO adapter review is TODO.

## Table of Contents

- [1. Purpose](#1-purpose)
- [2. Documentation](#2-documentation)
- [3. Architecture](#3-architecture)
- [4. MVP Boundaries](#4-mvp-boundaries)
- [5. REST API Standards](#5-rest-api-standards)
- [6. General REST APIs](#6-general-rest-apis)
- [7. Global Validity](#7-global-validity)
- [8. Job Execution](#8-job-execution)
- [9. Enrichment Status](#9-enrichment-status)
- [10. Event Retrieval](#10-event-retrieval)
- [11. Failure Handling](#11-failure-handling)
- [12. Tester Integration](#12-tester-integration)
- [13. Implementation](#13-implementation)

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
| [Kafka adapter](docs/infra-gate-kafka.md) | Kafka topic operations, enrichment, event retrieval, SQL entities, and specific failures | Agreed design; companion document to be aligned |
| [MinIO adapter](docs/infra-gate-minio.md) | MinIO resource operations, enrichment, event retrieval, SQL entities, and specific failures | TODO — existing draft pending review against this README |

An adapter document defines its own API paths, infrastructure scope, SQL schema, and operation algorithms.

Shared contracts are defined here and must not be duplicated or redefined independently by each adapter.

To add another infrastructure adapter, add its document under `docs/` and update the documentation index.

Until the MinIO review is complete, its older document is a design draft. Do not implement conflicting legacy contracts.

Related repositories:

| Repository | Responsibility |
|---|---|
| [Manager](https://github.com/orbartal/commerce-etlav-manager) | Overall project architecture and Docker Compose |
| [Tester](https://github.com/orbartal/commerce-etlav-tester) | Test scenarios, Task execution, validation, and reports |
| [Generator](https://github.com/orbartal/commerce-etlav-generator) | Original commerce events and Kafka publication |
| [Ingestor](https://github.com/orbartal/commerce-etlav-ingestor) | Kafka consumption and MinIO persistence |

The [Tester README](https://github.com/orbartal/commerce-etlav-tester/blob/main/README.md) is authoritative for the detailed E2E Test plan.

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
        MA["MinIO adapter — TODO"]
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
    classDef todo fill:#fff3cd,stroke:#b45309,color:#78350f;
    class T,G,I,R,W,KA service;
    class K,M,DB infra;
    class MA todo;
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

| Concept | Definition |
|---|---|
| Scenario | A static definition of data or execution logic. Tester and Generator own separate Scenario entities. |
| Task / Test | One execution of a Tester Scenario, with its own Task UUID and report. |
| Dataset | A logical collection of original events defined by Generator. |
| Event | An original commerce event identified by an event UUID and belonging to a dataset. |

In the MVP, one Tester Scenario references one Generator Scenario. A Test processes and validates one dataset.

Repeated executions of a Scenario create new Task UUIDs but may reuse the original dataset and event UUIDs.

InfraGate operates on infrastructure resources and event identifiers. It does not own Tester Tasks or Scenarios.

### 3.3 Shared infrastructure

InfraGate has one application process and one PostgreSQL database instance for its data.

Each adapter owns independent Java logic, SQL tables, repository access, and infrastructure clients.

The adapters share:

- REST conventions and general APIs.
- Global validity state.
- One background job executor and its admission restriction.
- Enrichment status enum.
- Pagination and error contracts.
- Configuration and application logging.

PostgreSQL stores lookup indexes, enrichment status, and diagnostic information.

The original event payload remains in the corresponding infrastructure service, not in the InfraGate SQL index.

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
- MinIO uses the existing planned role of storing ingested event objects. Its detailed contract is TODO.

Different Kafka records can carry the same event ID. InfraGate must not hide these duplicates.

MinIO's existing MVP model is one object per event ID within a dataset. Its detailed overwrite and retrieval behavior will be reviewed separately.

## 5. REST API Standards

### 5.1 API organization

| Group ID | Group | Number of approved APIs |
|---|---|---:|
| GG1 | General | 2 |
| KG1 | Kafka — Topics | 3 |
| KG2 | Kafka — Enrichment | 2 |
| KG3 | Kafka — Events | 2 |
| TODO | MinIO groups | TODO |

There are nine approved APIs so far: two General APIs and seven Kafka APIs.

API IDs are permanent documentation identifiers. An API keeps its ID if its HTTP method, path, request, or response changes.

Adapter-specific paths and their complete contracts appear in the adapter documents.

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
3. Reconcile interrupted jobs recorded by the adapters.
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

## 9. Enrichment Status

### 9.1 Status enum

Every adapter uses the same five enrichment statuses.

| Status | `isEnable` | Meaning |
|---|---|---|
| NOT_ENRICHED | false | No current usable enrichment |
| ENRICHING | false | Build Job in progress |
| READY | true | Complete and usable index |
| DELETING | false | Clean Job in progress; old index is unusable |
| FAILED | false | Operation failed or the enrichment became invalid |

The enum contains an immutable Boolean attribute named `isEnable`.

Event retrieval checks this attribute to determine enrichment usability.
It does not hard-code a comparison to one enum value.

The status flag is internal and is not an additional REST response property.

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

A successful Build Job creates a usable index. A successful Clean Job removes the enrichment and its associated data.

An existing resource without a current enrichment record reports `NOT_ENRICHED`.

This status alone does not prove that the underlying resource is empty. A resource-specific emptiness check provides that confirmation.

An unsuccessful or interrupted operation never becomes `READY`.

### 9.3 Status response

Each adapter's status query returns its resource identity and the following shared fields:

| Field | Meaning |
|---|---|
| status | Current persisted enrichment status |
| totalCount | Exact number of indexed records when enabled, including zero; otherwise null |
| message | Optional short explanation of current status or failure |

The status API is a synchronous query. It does not wait for the background operation.

## 10. Event Retrieval

### 10.1 Shared operations

Each adapter provides two event retrieval APIs.

| Operation | Response items | Default page size |
|---|---|---:|
| Event summaries | Event ID UUID strings only | 100 |
| Event details by ID | Complete normalized event objects matching the requested event ID | 10 |

Both require usable enrichment and global validity.

Both APIs use deterministic adapter-specific ordering. The adapter document defines the ordering and storage lookup strategy.

### 10.2 Pagination

| Request query parameter | Default | Constraint |
|---|---:|---|
| index | 0 | Zero-based page index; nonnegative integer |
| size | 100 or 10 | Integer from 1 through 1000 |

The default size depends on the requested operation.

Both APIs use the same response envelope.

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
- Preserve duplicates. Counts refer to records, not distinct event IDs.
- A valid page beyond the last result returns HTTP 200, the unchanged total count, and an empty items array.
- An unknown event ID on the details API returns HTTP 404, not a successful empty collection.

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

### 10.4 Duplicate events

The event ID is not necessarily unique among stored infrastructure records.

Kafka preserves one index entry per actual record. Summary pages may contain the same event ID multiple times.

The details API also paginates all matching records. It does not silently select only one match.

The same pagination contract is used for sources that normally have one matching record per event ID.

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
| 404 | EVENT_NOT_FOUND | No records match the requested event ID |
| 409 | ENRICHMENT_NOT_READY | Event retrieval requires a usable enrichment |
| 409 | OPERATION_CONFLICT | Another conflicting operation is active |
| 500 | INTERNAL_ERROR | Unexpected service or infrastructure failure; service is invalid |
| 500 | OPERATION_TIMEOUT | Synchronous operation exceeded its configured timeout |

Adapter documents define additional resource-specific not-found codes, such as Kafka's `TOPIC_NOT_FOUND`.

For global invalidity, reuse HTTP 500 with `INTERNAL_ERROR` and a short explanation that InfraGate is invalid.

Do not expose stack traces or sensitive internal details in REST responses.

### 11.2 Job failures

An HTTP 202 response confirms admission only. It does not confirm job execution or success.

When a job fails after admission, persist `FAILED` and a short diagnostic message where possible.

A successful status query of a failed job returns HTTP 200 with status `FAILED`.

An unsuccessful status query returns the applicable REST error instead.

A Build Job stops at the first error, including malformed JSON or missing or invalid required event identifiers.

Preserve partially populated SQL rows for manual investigation. Do not expose partial data through event retrieval.

Do not automatically delete failure evidence, retry, or rebuild the affected index.

### 11.3 Cleanup and recovery

A Clean Job marks its index unusable before deleting infrastructure data.

If cleanup fails, do not report a successful final status. Preserve whatever diagnostic data remains.

Set global `valid=false` if PostgreSQL failure prevents reliable outcome recording or consistent SQL cleanup.

A detected unexpected source change invalidates the affected enrichment.
InfraGate must not serve a successful partial page.

On startup, reconcile interrupted jobs to a non-usable failed status and preserve remaining data for investigation.

Do not automatically resume interrupted Build or Clean Jobs.
MVP recovery requires manual investigation and an explicit subsequent operation.

Only a successful manual restart restores global validity after a service-wide failure.

## 12. Tester Integration

The complete Test plan is maintained in the Tester repository.

Typical InfraGate usage within the first E2E Test:

1. Check service operational readiness using its General APIs.
2. Ensure Generator and Ingestor cannot modify the selected test data.
3. Submit cleanup and query status in a separate polling Step.
4. Verify actual infrastructure emptiness before beginning the new event flow.
5. After publication and ingestion finish, ensure the data is stable.
6. Submit each adapter's Build Job sequentially.
7. Poll status in a separate Step until the Build Job succeeds.
8. Retrieve event summary and details pages for validation.
9. Record validation outcomes and preserve relevant data for investigation.

A submitting Step requires successful admission. It does not wait for a background job to complete.

A polling Step repeatedly queries status, using the existing Tester task execution mechanism.

A failed job, failed query, timeout, or validation mismatch fails the Test through Tester's own failure-handling rules.

Teardown must account for any attempted background operation, including one whose admission response timed out.

No callbacks or completion notifications are required in MVP.

The Kafka and General API designs are agreed. MinIO-specific steps will be updated after its adapter review.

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
| AWS SDK for Java v2 S3 APIs | Planned MinIO integration |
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
- MinIO adapter controllers, job logic, SQL access, and S3 client operations — TODO.

Do not create a separate application or database instance for every adapter.

### 13.3 Verification

Test General API behavior for both valid and invalid service states.

Test that admission rejects conflicting jobs and returns before infrastructure work completes.

Test the shared pagination, status transitions, timeouts, and error envelopes.

Adapter-specific tests cover actual infrastructure cleanup, enrichment, retrieval, and failure scenarios.

Do not treat the MinIO TODO as a completed or executable adapter specification.
