# InfraGate Kafka

[← CommerceETLAV InfraGate](../README.md) |
[← CommerceETLAV Manager](https://github.com/orbartal/commerce-etlav-manager)

This document specifies the Kafka adapter of the CommerceETLAV InfraGate microservice.

Read the [main InfraGate README](../README.md) first for shared architecture, General APIs, global validity, job execution, and REST standards.

Kafka and [MinIO](infra-gate-minio.md) are adapters within the same InfraGate microservice.

The main README defines the common contracts for both adapters. Shared information is also repeated here for context.

These common contracts include global validity, job execution, enrichment statuses, pagination, errors, and timeouts.

This document defines Kafka-specific behavior, SQL tables, native Kafka operations, and REST contracts.

The Kafka adapter provides topic inspection, asynchronous cleanup and enrichment, and paginated retrieval of Kafka events.

> **Design status:** Approved Kafka MVP design. This is an implementation specification, not an assertion that the application has been implemented.

## Table of Contents

- [1. Context and Goals](#1-context-and-goals)
- [2. MVP Scope and Future Vision](#2-mvp-scope-and-future-vision)
- [3. Technology Stack](#3-technology-stack)
- [4. Architecture and Components](#4-architecture-and-components)
- [5. REST API Organization](#5-rest-api-organization)
- [6. KG1 — Topics](#6-kg1--topics)
- [7. KG2 — Enrichment](#7-kg2--enrichment)
- [8. KG3 — Events](#8-kg3--events)
- [9. PostgreSQL Data Model](#9-postgresql-data-model)
- [10. Build Job](#10-build-job)
- [11. Clean Job](#11-clean-job)
- [12. Error Handling and Validation](#12-error-handling-and-validation)
- [13. Configuration and Timeouts](#13-configuration-and-timeouts)
- [14. Logging and Recovery](#14-logging-and-recovery)
- [15. Tester Integration](#15-tester-integration)
- [16. Verification Scenarios](#16-verification-scenarios)
- [17. Future Extensions](#17-future-extensions)
- [18. References](#18-references)

## Table of Diagrams

- [Diagram D1 — Kafka adapter component architecture](#42-component-diagram)
- [Diagram D2 — Kafka enrichment lifecycle](#75-status-lifecycle)
- [Diagram D3 — Kafka SQL entities](#93-entity-relationship-diagram)
- [Diagram D4 — Asynchronous Build Job](#101-execution-sequence)
- [Diagram D5 — Asynchronous Clean Job](#111-execution-sequence)
- [Diagram D6 — Kafka portion of the first E2E Test](#157-e2e-sequence-diagram)

## Table of Tables

- [Table T1 — MVP and future capabilities](#22-capability-matrix)
- [Table T2 — Kafka technology stack](#3-technology-stack)
- [Table T3 — Kafka component responsibilities](#41-component-responsibilities)
- [Table T4 — Kafka API groups](#51-api-groups)
- [Table T5 — Kafka REST API map](#52-api-summary)
- [Table T6 — Conservative emptiness examples](#62-kg1a2--check-emptiness)
- [Table T7 — Indexed record positions](#71-enrichment-purpose)
- [Table T8 — Kafka enrichment statuses](#74-enrichment-status-enum)
- [Table T9 — Kafka metadata](#83-kafka-metadata)
- [Table T10 — Kafka paging parameters](#88-pagination)
- [Table T11 — kafka_topic_enrichment columns](#91-kafka_topic_enrichment)
- [Table T12 — kafka_event_offset columns](#92-kafka_event_offset)
- [Table T13 — Kafka REST errors](#122-http-errors)
- [Table T14 — Partial failures and required outcomes](#124-partial-failures)
- [Table T15 — Adapter configuration requirements](#131-kafka-configuration)
- [Table T16 — Timeout and concurrency defaults](#133-execution-timeouts)
- [Table T17 — Kafka-related Test interactions](#156-api-call-summary)
- [Table T18 — Integration verification cases](#162-integration-tests)

## 1. Context and Goals

### 1.1 Event Subsystem

CommerceETLAV generates commerce events and processes them through an event pipeline.

Generator publishes original events to Kafka. Ingestor consumes these records and persists the events in MinIO.

Tester orchestrates a Test and checks the corresponding data from these services. It does not embed Kafka or S3 clients.

The project uses Scenario, Task/Test, Dataset, and Event as cross-service domain concepts.

InfraGate does not own Scenarios, Tasks, Tests, or their expected event collections.

The Kafka adapter operates on a selected Kafka topic and the actual event records in it.

A dataset ID is an original event field. It is not a separate Kafka query scope in the MVP.

Scenario selection, event counts expected by a Test, business rule validation, and comparison of datasets belong to Tester.

### 1.2 Kafka Adapter Responsibilities

- Inspect the actual offsets and emptiness of a selected Kafka topic.
- Clean the topic's records without deleting or recreating the topic.
- Build a SQL lookup index over all readable records within the topic.
- Retrieve event IDs and complete original events through synchronous paginated REST queries.
- Preserve the actual record order, duplicate identities, and Kafka metadata.
- Reject unsafe event retrieval when enrichment is incomplete or has become invalid.
- Report operation outcomes and retain evidence for manual investigation.

The original payload remains in Kafka.

The PostgreSQL index stores only locators, original event IDs, enrichment metadata, and diagnostic information.

### 1.3 Non-Goals

InfraGate is not a Kafka broker, producer, generic Kafka REST proxy, or replacement for Ingestor.

It does not manage the Ingestor consumer group, commit its offsets, or change its processing counters.

InfraGate does not perform business analytics, expected-event assertions, or Scenario-specific data validation.

It performs only the technical checks required to build and use its index correctly.

Tester remains responsible for determining whether a Test passes or fails.

## 2. MVP Scope and Future Vision

### 2.1 MVP Assumptions

- One local Kafka broker and one selected test topic with one partition, partition 0.
- One dataset per topic during the first Test. InfraGate does not enforce or filter by dataset ID.
- One Tester Task at a time.
- One InfraGate microservice and one shared PostgreSQL instance.
- At most one active Build or Clean Job across both infrastructure adapters.
- Tester is the primary application client. A human may use the APIs for investigation and manual recovery.
- Tester establishes stable source data before cleanup and from enrichment through validation.
- Kafka retention preserves the test records long enough for the complete validation.
- One SQL index row for each readable Kafka record, including duplicate event IDs.
- No SQL copy of complete Kafka record payloads.
- No cursor API, external Kafka Bridge, broker replacement, or multi-instance job coordination.
- No automatic retry, resume, cancellation, or completion notification.

A topic with no records can be enriched successfully.

InfraGate detects only source changes observable through its inspections and record retrievals. It does not guarantee a transactional Kafka snapshot.

### 2.2 Capability Matrix

**Table T1 — MVP and future capabilities**

| Capability | MVP | Future direction |
|---|---|---|
| Topic partitions | One partition for enrichment | Deterministic ordering across multiple partitions |
| Dataset scope | Whole topic; one dataset during the Test | Dataset-aware filtering if required |
| Job execution | One global reusable worker | Multiple workers and scalable scheduling |
| Index density | One locator per readable record | Sparse offset checkpoints for larger topics |
| Event retrieval | Read the original record from Kafka | Same API, alternative seek/index strategies |
| Page ordering | Continuous positions in Kafka offset order | Defined cross-partition ordering |
| Integrity | Offset boundaries and exact record verification | Stronger snapshot or topic identity checks |
| Recovery | Preserve failure evidence; manual intervention | Automated recovery and resume |
| Notification | Tester polls status | Optional completion notifications |
| Storage | Shared PostgreSQL, isolated adapter tables | Independent scaling if justified |

Future capabilities are not part of the MVP implementation.

## 3. Technology Stack

The shared application stack is defined in the root README.

**Table T2 — Kafka technology stack**

| Layer | Choice | Responsibility |
|---|---|---|
| Language | Java 27 | Application implementation |
| Framework | Spring Boot 4 | REST, configuration, lifecycle, dependency injection |
| Build | Maven | Dependency management, testing, packaging |
| Kafka administration | Apache Kafka Java AdminClient | Topic metadata, partition offsets, record deletion |
| Kafka reads | Apache Kafka Java KafkaConsumer | Assigned-partition scans and exact-offset retrieval |
| Persistence | PostgreSQL | Kafka-specific enrichment state and locators |
| SQL access | Spring JDBC or equivalent lightweight SQL access | Explicit SQL, transactions, batch writes |
| API documentation | Springdoc/OpenAPI compatible with the chosen Spring Boot version | REST contract documentation |
| Runtime | Docker Compose | Local CommerceETLAV environment |

Use client dependency versions compatible with the project runtime.

Build and packaging, Docker services, common schema initialization, and deployment are documented in the root README.

## 4. Architecture and Components

### 4.1 Component Responsibilities

**Table T3 — Kafka component responsibilities**

| Component | Responsibility |
|---|---|
| Kafka REST controller | Request validation, adapter routing, DTOs, and shared error mapping |
| Kafka topic service | Inspect topics and offsets; perform the infrastructure part of cleanup |
| Kafka enrichment service | Build the complete index and record the lifecycle result |
| Kafka event service | Retrieve ordered pages of IDs and original events |
| Kafka repositories | Access Kafka-specific PostgreSQL parent and child tables |
| Shared executor | Admit one active Build or Clean Job globally and execute it on the reusable worker |
| Shared validity service | Guard operational requests and handle unrecoverable service inconsistency |

General diagnostic APIs, global validity, the job executor, and the error envelope belong to InfraGate as a whole.

The Kafka adapter and MinIO adapter do not share adapter-specific SQL tables or client logic.

There is no separate Kafka gateway process.

### 4.2 Component Diagram

**Diagram D1 — Kafka adapter component architecture**

```mermaid
flowchart TB
    T[Tester]
    K[(Kafka broker)]

    subgraph IG["InfraGate — one microservice"]
        direction TB
        R[Kafka REST controller]
        S[Kafka topic service]
        E[Kafka enrichment service]
        P[Kafka event service]
        X["Shared job executor<br/>Build and Clean Jobs"]
        V[Shared validity service]
        RP[Kafka repositories]
        DB[("PostgreSQL<br/>Kafka adapter tables")]
        M["MinIO adapter"]

        R --> V
        R --> S
        R --> E
        R --> P
        E --> X
        R -->|Clean Job admission| X
        X -->|Build| E
        X -->|Clean| S
        E --> RP
        P --> RP
        S --> RP
        RP --> DB
        M --> X
    end

    T -->|REST command| R
    T -.->|REST query| R
    S -->|Admin commands| K
    S -.->|Admin queries| K
    K -.->|Scan records| E
    K -.->|Read exact offsets| P

    classDef service fill:#e8f0fe,stroke:#2563eb,color:#172554;
    classDef infra fill:#f1f5f9,stroke:#64748b,color:#0f172a;
    class T,R,S,E,P,X,V,RP,M service;
    class K,DB infra;
    linkStyle 13,14 stroke:#2563eb,stroke-width:2px;
    linkStyle 15,16,17,18 stroke:#ea580c,stroke-width:2px;
```

Blue denotes REST communication. Orange denotes Kafka Admin or record-consumption communication.

Commands use solid arrows. Queries and Kafka consumption use dashed arrows.

Kafka record-read arrows show the direction of event data. Internal gray arrows represent application or database calls.

The diagram describes responsibilities rather than mandatory Java class names.

### 4.3 Synchronous and Asynchronous Operations

The two job admission endpoints are KG1A3 and KG2A1.

Both return HTTP 202 Accepted without waiting for the worker to start or finish.

The HTTP handler performs fast admission. It does not access Kafka or PostgreSQL for blocking validation, status writes, or cleanup.

A single reusable worker executes both Build and Clean Jobs.

The first job action persists the running status. The worker performs the adapter operations and records the final outcome.

All other Kafka endpoints are synchronous queries that return within the configured REST operation timeout.

Status polling is a separate REST call from job admission.

No job UUID, durable queue, status overlay, callback, or cancellation endpoint is needed in MVP.

The persisted status may briefly show its previous value after HTTP 202 and before the worker starts. This is an accepted MVP limitation.

### 4.4 Resource Scope

Every Kafka API takes a required topic name as a path parameter.

The selected topic is the resource for inspection, cleanup, enrichment, and event retrieval.

Inspection APIs can report actual partitions even though enrichment and paging support only the single-partition MVP topic.

Cleanup operates on the selected test topic, not on a dataset or an individual event ID.

The topic's complete readable record set is indexed.

No API accepts a Tester Task UUID, Tester Scenario UUID, Generator Scenario UUID, or dataset filter.

### 4.5 Kafka Offsets

Offsets identify positions in a Kafka partition.

An offset is not an event sequence number, an event count, or a zero-based SQL page position.

- The beginning offset identifies the lower boundary currently available in the partition.
- The end offset is exclusive for the target read range.
- Offsets can have gaps.
- Retention and record deletion can advance the beginning offset.
- An empty topic can have nonzero beginning and ending offsets.

For an empty partition, beginning and ending offsets are equal under the approved conservative emptiness rule.

The difference between the boundaries is not necessarily the number of readable records.

## 5. REST API Organization

### 5.1 API Groups

**Table T4 — Kafka API groups**

| Group ID | Name | Responsibility | API count |
|---|---|---|---:|
| KG1 | Topics | Inspect offsets, check emptiness, submit cleanup | 3 |
| KG2 | Enrichment | Submit index construction, retrieve operation status | 2 |
| KG3 | Events | Retrieve summary pages and detail pages | 2 |

The Kafka adapter has seven APIs. General APIs GG1A1 and GG1A2 are defined in the root README and are not part of these groups.

The permanent API identifiers do not change when the corresponding REST contracts evolve.

### 5.2 API Summary

**Table T5 — Kafka REST API map**

| API ID | HTTP method | Path | Success |
|---|---|---|---:|
| KG1A1 | GET | `/api/v1/kafka/topic/topics/{topic}/offsets` | 200 |
| KG1A2 | GET | `/api/v1/kafka/topic/topics/{topic}/empty` | 200 |
| KG1A3 | DELETE | `/api/v1/kafka/topic/topics/{topic}/events` | 202 |
| KG2A1 | POST | `/api/v1/kafka/enrichment/topics/{topic}/prepare` | 202 |
| KG2A2 | GET | `/api/v1/kafka/enrichment/topics/{topic}/status` | 200 |
| KG3A1 | GET | `/api/v1/kafka/event/summary/topics/{topic}/events` | 200 |
| KG3A2 | GET | `/api/v1/kafka/event/details/topics/{topic}/events/{eventId}` | 200 |

All paths are relative to the InfraGate microservice base URL. Do not add an application-level `/infragate` prefix.

Every Kafka API has no request body.

Only KG3A1 and KG3A2 accept pagination query parameters.

All operational Kafka requests require global `valid=true`.

The examples use the illustrative topic `stores.commerce.events`. Actual topic names come from project configuration.

## 6. KG1 — Topics

KG1 inspections communicate directly with Kafka.

Offset and emptiness queries do not depend on prepared SQL data, event IDs, or Ingestor's committed offsets.

### 6.1 KG1A1 — Retrieve Offsets

```http
GET /api/v1/kafka/topic/topics/{topic}/offsets
```

- Path parameter: `topic` (Kafka topic name).
- Query parameters: None.
- Request body: None.
- Success: HTTP 200.

Example response:

```json
{
  "topic": "stores.commerce.events",
  "partitionCount": 1,
  "partitions": [
    {
      "partition": 0,
      "beginningOffset": 1050,
      "endOffset": 1052
    }
  ]
}
```

Retrieve the current topic's partition collection and actual offset boundaries.

Return each partition's beginning offset and exclusive end offset.

The response reports all actual partitions, regardless of the single-partition enrichment restriction.

Do not calculate an exact record count from the difference between the boundaries.

An unknown topic returns HTTP 404 with `TOPIC_NOT_FOUND`. A failed infrastructure query returns the applicable REST error.

### 6.2 KG1A2 — Check Emptiness

```http
GET /api/v1/kafka/topic/topics/{topic}/empty
```

- Path parameter: `topic`.
- Query parameters: None.
- Request body: None.
- Success: HTTP 200.

Example response:

```json
{
  "topic": "stores.commerce.events",
  "empty": true
}
```

Query the current beginning and exclusive end offsets for every partition directly from Kafka.

Return `empty=true` only when the beginning offset equals the end offset for every partition.

Otherwise return `empty=false`.

**Table T6 — Conservative emptiness examples**

| Beginning offset | Exclusive end offset | Empty |
|---:|---:|---|
| 0 | 0 | true |
| 1000 | 1000 | true |
| 1000 | 1100 | false |

This is a conservative offset comparison, not a record-counting scan.

An offset gap may contain no readable record. The MVP does not certify emptiness in that case unless the boundaries are equal.

A Kafka connection failure is not an empty topic. Return an error rather than `empty=true`.

The operation does not use PostgreSQL and does not require enrichment.

### 6.3 KG1A3 — Submit Clean Job

```http
DELETE /api/v1/kafka/topic/topics/{topic}/events
```

- Path parameter: `topic`.
- Query parameters: None.
- Request body: None.
- Successful admission: HTTP 202 Accepted.
- Response body: None.

This API submits an asynchronous Clean Job using the common executor.

If another job occupies the global execution slot, reject the new request with HTTP 409 and `OPERATION_CONFLICT`.

A successful admission does not mean records have already been deleted.

The worker performs the sequence in Section 11. The caller polls KG2A2 and subsequently verifies emptiness with KG1A2.

The operation deletes the selected topic's records and associated enrichment data.

It does not:

- Delete or recreate the Kafka topic.
- Modify topic configuration.
- Reset Kafka offsets to zero.
- Reset an Ingestor consumer group's committed offsets or counters.
- Delete another topic or perform MinIO cleanup.

Cleanup of an already-empty topic is valid.

### 6.4 Resource Protection

The MVP is intended for trusted users and the local CommerceETLAV environment.

Constrain destructive requests to the configured test topic scope.

A topic outside the permitted configured scope is an invalid request.

Do not accept arbitrary broker-wide deletion commands or make topic deletion available through this REST interface.

This restriction is operational safety, not a production authorization framework.

Tester stops its relevant publishers and consumers and establishes stable data before initiating cleanup.

## 7. KG2 — Enrichment

### 7.1 Enrichment Purpose

Kafka provides record positions by partition and offset. It does not directly supply an arbitrary page of the Nth readable record.

The adapter builds an index mapping continuous zero-based positions to actual Kafka offsets and original event IDs.

**Table T7 — Indexed record positions**

| SQL position | Kafka offset | Original event ID |
|---:|---:|---|
| 0 | 1050 | A |
| 1 | 1052 | B |
| 2 | 1053 | A |

The example uses abbreviated event IDs; real event IDs are UUIDs.

SQL positions are continuous. Kafka offsets are preserved, including gaps.

Two records with the same original event ID occupy two separate index rows.

The SQL index allows deterministic index/size paging without exposing Kafka cursors to Tester.

### 7.2 KG2A1 — Submit Build Job

```http
POST /api/v1/kafka/enrichment/topics/{topic}/prepare
```

- Path parameter: `topic`.
- Query parameters: None.
- Request body: None.
- Successful admission: HTTP 202 Accepted.
- Response body: None.

The literal path suffix remains `prepare`. The operation is called a Build Job, and its output is enrichment data.

Submit a new Build Job to the common executor. Reject conflicting admission with HTTP 409 and `OPERATION_CONFLICT`.

A repeated eligible request is an explicit rebuild, not a no-op.

The worker records `ENRICHING` as its first action and constructs the index as described in Section 10.

The request handler does not wait for the status update or perform blocking Kafka or SQL operations.

The caller polls KG2A2 to determine completion.

### 7.3 KG2A2 — Retrieve Status

```http
GET /api/v1/kafka/enrichment/topics/{topic}/status
```

- Path parameter: `topic`.
- Query parameters: None.
- Request body: None.
- Success: HTTP 200 for a successful status query.

Return the required topic name, persisted status, and total count. The diagnostic message is optional.

Example successful Build Job:

```json
{
  "topic": "stores.commerce.events",
  "status": "READY",
  "totalCount": 1000,
  "message": "Enrichment completed successfully."
}
```

Example running Build Job:

```json
{
  "topic": "stores.commerce.events",
  "status": "ENRICHING",
  "totalCount": null,
  "message": "Enrichment started."
}
```

Example running Clean Job:

```json
{
  "topic": "stores.commerce.events",
  "status": "DELETING",
  "totalCount": null,
  "message": "Cleanup in progress."
}
```

Example existing topic without a current enrichment row:

```json
{
  "topic": "stores.commerce.events",
  "status": "NOT_ENRICHED",
  "totalCount": null
}
```

Example failed job:

```json
{
  "topic": "stores.commerce.events",
  "status": "FAILED",
  "totalCount": null,
  "message": "Kafka connection timed out."
}
```

`totalCount` is the exact number of indexed readable records when the enrichment is enabled, including zero.

It is null for every other status.

The `message` field contains a short explanation, not an original Kafka message, stack trace, or event payload.

A successful status query for a failed job returns HTTP 200. The job failure is represented by the status.

An existing Kafka topic without an enrichment row reports `NOT_ENRICHED`. An unknown topic returns `TOPIC_NOT_FOUND`.

A failed status query returns the applicable REST error. Do not invent a successful status if the infrastructure state cannot be queried.

### 7.4 Enrichment Status Enum

**Table T8 — Kafka enrichment statuses**

| Status | `isEnable` | totalCount | Meaning |
|---|---|---|---|
| NOT_ENRICHED | false | null | No current usable index |
| ENRICHING | false | null | Build Job in progress |
| READY | true | Exact count | Complete and usable index |
| DELETING | false | null | Clean Job in progress; index is unusable |
| FAILED | false | null | Operation failed or index became invalid |

The Kafka status enum contains an immutable Boolean attribute named `isEnable`.

The event-retrieval service checks that attribute instead of comparing directly to a specific enum value.

Only `READY` sets `isEnable=true` in the MVP.

The internal attribute is not an additional JSON response property or SQL Boolean column.

Kafka and MinIO use the same enrichment status enum and isEnable semantics in the MVP.

The shared enum is defined in the main InfraGate README. Adapter-specific state transitions are documented in each adapter document.

Global InfraGate validity is independent of a topic's enrichment status.

### 7.5 Status Lifecycle

**Diagram D2 — Kafka enrichment lifecycle**

```mermaid
stateDiagram-v2
    [*] --> NOT_ENRICHED
    NOT_ENRICHED --> ENRICHING: Build starts
    READY --> ENRICHING: Rebuild starts
    FAILED --> ENRICHING: Explicit Build
    ENRICHING --> READY: Full index committed
    ENRICHING --> FAILED: Failure or interruption
    READY --> FAILED: Observed inconsistency
    NOT_ENRICHED --> DELETING: Clean starts
    READY --> DELETING: Clean starts
    FAILED --> DELETING: Explicit Clean
    DELETING --> NOT_ENRICHED: Successful cleanup
    DELETING --> FAILED: Failure or interruption
```

The worker writes active statuses when it starts execution, not during HTTP admission.

Cleanup success removes the enrichment row rather than storing a redundant empty row.

A failed or interrupted operation cannot reactivate a previous `READY` index.

### 7.6 Global Job Coordination

Use the single shared InfraGate executor defined in the main README.

Both Kafka job types use the same worker. All adapter jobs share the global limit of one active job.

No parallel execution and no queued additional accepted jobs are allowed in MVP.

The request handler checks immediate admission conditions, submits the job, and returns HTTP 202.

The successful execution result is subsequently recorded in PostgreSQL.

The worker slot is released only after the job has actually stopped, including after failure or timeout.

The caller's HTTP timeout or disconnection does not cancel an admitted job.

The executor admission restriction does not introduce an in-memory enrichment status reservation or overlay.

## 8. KG3 — Events

Both APIs serve an existing topic's enrichment index.

They require global `valid=true` and a status with `isEnable=true`.

The source must remain stable and observable consistency checks must succeed.

### 8.1 KG3A1 — Event Summaries

```http
GET /api/v1/kafka/event/summary/topics/{topic}/events?index=0&size=100
```

- Path parameter: `topic`.
- Query parameters: `index`, default 0; `size`, default 100; maximum 1000.
- Request body: None.
- Success: HTTP 200.

Example response:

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

Retrieve the requested page of original event ID strings from `kafka_event_offset`, ordered by SQL position.

Use a direct range over the continuous zero-based SQL positions for the selected current enrichment.

For a request with index=5000 and size=100, the requested position range is 500000 through 500099.

Read the exact totalCount from the READY parent row's total_count. It is the complete number of indexed records.

See [Section 8.8](#88-pagination) for the range calculation and [Section 9.4](#94-constraints-and-indexes) for its supporting index.

Every matching record contributes one ID to the results, including duplicates.

SQL supplies the result items. No full message payload retrieval is required for this API.

Kafka boundary checks verify the index's observable consistency; they do not replace the SQL index or provide the result IDs.

### 8.2 KG3A2 — Event Details

```http
GET /api/v1/kafka/event/details/topics/{topic}/events/{eventId}?index=0&size=10
```

- Path parameters: `topic`, and `eventId` (original event UUID).
- Query parameters: `index`, default 0; `size`, default 10; maximum 1000.
- Request body: None.
- Success: HTTP 200.

Query SQL for the total number of matching index rows, then retrieve the requested ordered page of record locators.

Filter by the current enrichment ID and the requested event ID before paging.

The page index refers to the filtered matches, not to absolute positions in the complete topic index.

Use the exact indexed partition and actual Kafka offset to retrieve each original record.

Return every selected record in a normalized event object.

Example response:

```json
{
  "index": 0,
  "size": 10,
  "totalCount": 1,
  "responseCount": 1,
  "items": [
    {
      "eventId": "a7f00000-0000-4000-8000-000000000001",
      "datasetId": "550e8400-e29b-41d4-a716-446655440000",
      "payload": {
        "eventId": "a7f00000-0000-4000-8000-000000000001",
        "datasetId": "550e8400-e29b-41d4-a716-446655440000",
        "eventSequence": 1,
        "eventType": "ORDER_ITEM_ADDED",
        "retailClientId": "CLIENT-001"
      },
      "metadata": {
        "topic": "stores.commerce.events",
        "partition": 0,
        "offset": 1050,
        "key": "550e8400-e29b-41d4-a716-446655440000",
        "timestamp": "2026-09-20T18:42:10.000Z",
        "headers": [
          {
            "key": "source",
            "valueBase64": "Z2VuZXJhdG9y"
          }
        ]
      }
    }
  ]
}
```

The example payload is shortened for readability. An actual response must return the complete original Generator event.

The four top-level properties follow the shared event retrieval contract.

- `eventId` and `datasetId` are extracted from the original payload.
- `payload` is the entire original parsed Kafka JSON value.
- `metadata` contains only the Kafka technical record metadata.

This API returns a paginated collection, never a single event object.

If the requested event UUID has no matching SQL rows, return HTTP 404 with `EVENT_NOT_FOUND`.

If rows match but the supplied page is beyond the last match, return a successful empty page with the original total count.

### 8.3 Kafka Metadata

The Kafka-specific properties are directly inside the `metadata` object, without an additional `kafka` wrapper.

**Table T9 — Kafka metadata**

| Field | JSON type | Meaning |
|---|---|---|
| topic | string | Actual Kafka topic |
| partition | integer | Actual partition number |
| offset | integer | Actual Kafka record offset |
| key | string or null | Actual Kafka record key |
| timestamp | string or null | Actual Kafka record timestamp in ISO-8601 UTC, if available |
| headers | array | Original Kafka headers in record order |

Generator publishes the dataset UUID as its Kafka key. This key is not the event UUID.

Return the actual record key, decoded as a string for the Generator's string-key contract. Do not fabricate a key from the payload.

The Kafka timestamp is technical record metadata, separate from business timestamps in the event payload.

Each header array item contains:

- `key`: Header name as a string.
- `valueBase64`: RFC 4648 Base64-encoded raw header bytes, or null for a null header value.

An empty byte value uses an empty Base64 string. A null value is distinct from an empty value.

Preserve repeated header names and their original ordering.

Example:

```json
[
  {
    "key": "source",
    "valueBase64": "Z2VuZXJhdG9y"
  },
  {
    "key": "source",
    "valueBase64": "bXZw"
  },
  {
    "key": "empty",
    "valueBase64": ""
  },
  {
    "key": "optional",
    "valueBase64": null
  }
]
```

An original record without headers has `headers: []`.

Do not assume arbitrary header byte arrays are UTF-8 text. Do not add the header data to the original payload.

### 8.4 Kafka Record Retrieval

Create a short-lived Kafka consumer for an event-details page request.

Assign the required partition directly. Do not subscribe through Ingestor's consumer group.

Disable automatic offset commits. Do not commit consumer offsets.

For each selected SQL locator:

1. Seek to its actual Kafka partition offset.
2. Poll within the configured request timeout.
3. Verify the actual topic, partition, and returned offset match the locator.
4. Parse the original JSON value and verify the required UUIDs.
5. Verify the Kafka event ID matches the indexed event ID.
6. Construct the normalized response item using the actual source record and metadata.

If a seek returns a later record, it is not the requested record. Do not substitute it.

If an exact record is missing or mismatched, fail the entire page and invalidate the affected index where possible.

Return response items in SQL position order, regardless of the internal retrieval strategy.

Close the consumer and release its resources when the request succeeds, fails, or times out.

### 8.5 Event Identity

The original event ID and dataset ID are shared commerce event fields.

The Kafka adapter validates that both required identifiers are present and valid UUIDs.

This validation exists to support correct indexing and retrieval. It is not business event validation.

The adapter does not compare a record against a Scenario, expected dataset, expected event sequence, or expected test result.

The topic scope is selected by the caller. No dataset filter is applied in MVP.

### 8.6 Duplicate Events

A Kafka record is identified by its topic, partition, and offset.

An original event ID is a business identity and can occur in multiple Kafka records.

Each actual indexed record receives its own SQL row UUID and position.

Do not impose a unique constraint on the original event ID.

Do not collapse duplicate IDs into a set before returning summary pages.

Event details return all matching records, subject to pagination. The API does not assume only one match.

Tester decides whether duplicate records are acceptable for a particular Scenario. The first clean E2E Test rejects duplicate Kafka records.

### 8.7 Event Ordering

The MVP uses one partition. The ordered series is ascending actual Kafka offset.

The SQL position starts at zero for the current enrichment and increases once per readable record.

A positional gap in Kafka offsets does not create a gap in the SQL position sequence.

For summary pages, order by the indexed position.

For event detail pages, filter by event ID and then order the matching rows by their original indexed positions.

Do not sort by eventId, payload timestamp, or eventSequence.

Tester compares actual Kafka ordering to the Generator's expected logical event sequence.

### 8.8 Pagination

Use the shared pagination envelope from the root README.

**Table T10 — Kafka paging parameters**

| Parameter | Summary default | Details default | Validation |
|---|---:|---:|---|
| index | 0 | 0 | Nonnegative zero-based integer |
| size | 100 | 10 | Integer from 1 to 1000 |

The zero-based page index identifies a page within the matching collection.

Compute page bounds by using checked integer arithmetic:

```text
startPosition = index * size
endPosition = startPosition + size
```

The lower bound is inclusive and the upper bound is exclusive.

Reject invalid parameters or unsupported numeric ranges, including arithmetic overflow, with HTTP 400 and INVALID_REQUEST.

**KG3A1 — Direct position-range paging**

The matching collection is all rows belonging to the selected current enrichment.

During a successful Build Job, the worker assigns one continuous SQL position to each readable record in Kafka offset order.

For example, with size=100, page 0 covers positions 0–99, page 1 covers 100–199, and page 5000 covers 500000–500099.

The API can query any page without reading previous pages or traversing the Kafka records.

The following SQL illustrates the indexed summary query. The named parameters represent bound values.

```sql
SELECT event_id
FROM kafka_event_offset
WHERE topic_enrichment_id = :enrichmentId
  AND position >= :startPosition
  AND position < :endPosition
ORDER BY position;
```

Read totalCount from total_count in the usable parent row. Read that parent and its selected child rows consistently.

The composite B-tree index on (topic_enrichment_id, position) supports the range query.

For N indexed records and K returned rows, the approximate index access complexity is O(log N + K).

This describes the SQL index access, not the complete REST operation, which also performs consistency checks.

It is not strictly constant-time paging. However, a deep page does not require a scan of all preceding entries.

Do not use a large SQL OFFSET to skip records for KG3A1, and do not use Kafka offsets as SQL positions.

Both adapters use this direct position-range technique for their event summary APIs.

**KG3A2 — Paging duplicate event ID matches**

The matching collection contains only rows belonging to the current enrichment with the requested event ID.

Order those rows by their original SQL position and apply the page index and size within the filtered collection.

The original positions may have gaps after filtering, so an absolute topic position range is not valid for this query.

For example, an event ID found at positions 0, 100, and 450 has three matching rows.

With index=1 and size=2, KG3A2 must return the record at position 450 and totalCount=3.

The non-unique B-tree index on (topic_enrichment_id, event_id, position) supports lookup and ordered retrieval.

Using LIMIT and OFFSET within the filtered collection is sufficient for MVP.

The totalCount for KG3A2 is the exact count of matching records, not the full topic count.

For an existing topic with usable enrichment, return HTTP 404 if no matching event ID exists.

If matches exist but the requested page is beyond them, return HTTP 200 with an empty items array.

Read the matching count and selected rows in a consistent SQL observation.

The response has exactly the shared envelope properties: `index`, `size`, `totalCount`, `responseCount`, and `items`.

The `totalCount` is the exact count of the complete matching collection before paging.

The `responseCount` equals the array length. Do not substitute page size or count distinct IDs.

Example valid out-of-range details page:

```json
{
  "index": 2,
  "size": 10,
  "totalCount": 1,
  "responseCount": 0,
  "items": []
}
```

A successfully enriched empty topic returns totalCount=0 and an empty summary page.

A details query on an empty topic cannot find a matching event ID and returns HTTP 404.

Do not return an incomplete successful page if a required record cannot be retrieved.

## 9. PostgreSQL Data Model

The Kafka adapter uses two tables in the shared InfraGate database.

Each has an automatically assigned random UUIDv4 primary key named `id`.

The SQL UUIDs are internal row identifiers. They are not original event IDs, dataset IDs, or Task IDs.

### 9.1 kafka_topic_enrichment

One current parent row may exist for a selected Kafka topic.

**Table T11 — kafka_topic_enrichment columns**

| Column | PostgreSQL type | Constraints and meaning |
|---|---|---|
| id | UUID | Primary key; random UUID |
| topic | TEXT | NOT NULL; UNIQUE; Kafka topic name |
| status | VARCHAR | NOT NULL; one of the approved Kafka enrichment statuses |
| total_count | BIGINT | Nullable; exact indexed record count when enabled |
| beginning_offset | BIGINT | Nullable; captured partition-0 beginning offset |
| end_offset | BIGINT | Nullable; captured partition-0 exclusive ending offset |
| message | TEXT | Nullable; short status or failure diagnostic |
| updated_at | TIMESTAMPTZ | NOT NULL; latest status or enrichment update |
| enriched_at | TIMESTAMPTZ | Nullable; time of successful current enrichment |

The status determines usability. Do not store another Boolean validity or enable flag in this table.

A successfully enriched empty topic has total_count=0.

The status query returns null for totalCount when the status is disabled.

The message column is a short diagnostic, not an original Kafka message.

### 9.2 kafka_event_offset

One child row represents one indexed Kafka record.

**Table T12 — kafka_event_offset columns**

| Column | PostgreSQL type | Constraints and meaning |
|---|---|---|
| id | UUID | Primary key; random UUID |
| topic_enrichment_id | UUID | NOT NULL; foreign key to kafka_topic_enrichment.id |
| position | BIGINT | NOT NULL; continuous zero-based index position |
| partition_id | INTEGER | NOT NULL; actual Kafka partition, 0 in MVP |
| message_offset | BIGINT | NOT NULL; actual Kafka record offset |
| event_id | UUID | NOT NULL; original event UUID; not unique |

The parent foreign key identifies the topic's current enrichment.

Do not repeat the topic name or dataset ID in the child rows.

Do not store the original Kafka value, headers, or record key in the index.

### 9.3 Entity Relationship Diagram

**Diagram D3 — Kafka SQL entities**

```mermaid
erDiagram
    kafka_topic_enrichment ||--o{ kafka_event_offset : contains

    kafka_topic_enrichment {
        UUID id PK
        TEXT topic UK
        VARCHAR status
        BIGINT total_count
        BIGINT beginning_offset
        BIGINT end_offset
        TEXT message
        TIMESTAMPTZ updated_at
        TIMESTAMPTZ enriched_at
    }

    kafka_event_offset {
        UUID id PK
        UUID topic_enrichment_id FK
        BIGINT position
        INTEGER partition_id
        BIGINT message_offset
        UUID event_id
    }
```

A parent may have zero children, including after a successful empty-topic enrichment.

A child cannot exist without its parent.

### 9.4 Constraints and Indexes

The schema must enforce:

- Primary key uniqueness on each table's id column.
- One current parent per topic, through UNIQUE(topic).
- The child-to-parent foreign key through topic_enrichment_id.
- UNIQUE(topic_enrichment_id, position).
- UNIQUE(topic_enrichment_id, partition_id, message_offset).

The position and offset values are nonnegative. The beginning and exclusive end offsets describe a valid range when populated.

The original event_id column is intentionally non-unique.

Use a non-unique index on (topic_enrichment_id, event_id, position) for ordered matching-event queries.

The unique position constraint provides the B-tree index on (topic_enrichment_id, position) used for direct summary range paging.

The KG3A1 query uses both position bounds and ORDER BY position, rather than scanning or skipping earlier pages.

The non-unique event ID index supports exact-match counting and ordered detail paging, including duplicate event IDs.

Build Jobs populate positions in one forward scan; the SQL position is not computed from the Kafka offset.

See [Section 8.8](#88-pagination) for the pagination algorithm and its complexity.

SQL access implementation, batch size, and migration tooling may be selected during coding.

### 9.5 Data Ownership

PostgreSQL owns the current enrichment metadata, status, diagnostics, and locator rows.

Kafka owns the original event values and technical record metadata.

The Kafka adapter owns only its own tables, repositories, and infrastructure operations.

The parent ID does not need to remain stable across completed cleanup and subsequent Build Jobs.

An explicit rebuild may reuse the parent row or create a new one, subject to the same observable lifecycle and consistent index replacement.

Successful cleanup deletes the children and then their parent, in that order.

Preserve incomplete rows on job failure unless a subsequent explicit new Build or Clean Job intentionally replaces or deletes them.

The index and its status must form a consistent SQL observation. Use appropriate transaction boundaries for related updates and reads.

There is no durable history of all previous enrichment attempts in the MVP.

## 10. Build Job

A Build Job creates the complete Kafka offset index for a topic.

The worker owns the operation from its first status update until its terminal outcome. It never waits for a Tester polling request.

### 10.1 Execution Sequence

**Diagram D4 — Asynchronous Build Job**

```mermaid
sequenceDiagram
    participant T as Tester
    participant H as InfraGate HTTP handler
    participant W as Shared worker
    participant DB as PostgreSQL
    participant K as Kafka

    T->>H: KG2A1 - POST prepare
    H->>W: Admit and submit Build Job
    H-->>T: HTTP 202 Accepted
    par Build Job
        W->>DB: Set ENRICHING; invalidate previous index
        W->>K: Inspect partition and capture boundaries
        W->>K: Read bounded record range
        loop Each batch
            W->>DB: Insert event offset rows
        end
        W->>K: Verify current boundaries
        alt Complete and consistent
            W->>DB: Commit READY and exact count
        else Failure or timeout
            W->>DB: Record FAILED, retain partial rows
        end
    and Separate polling Step
        loop Wait for terminal status
            T->>H: KG2A2 - GET status
            H->>DB: Read persisted status
            H-->>T: Current status
        end
    end
```

The diagram shows logical responsibilities, not a promise that the HTTP response precedes the worker's first action.

The worker executes the following operations in order:

1. Create or update the topic enrichment row with status ENRICHING.
2. Replace the previous index rows for this topic. Clear the previous count and successful-enrichment timestamp.
3. Inspect the Kafka topic and verify that it has exactly one partition.
4. Capture the beginning and exclusive end offsets for partition 0.
5. Persist these captured boundaries and scan the bounded record range.
6. Insert one SQL locator for every readable record, in ascending offset order.
7. Verify successful completion of the bounded scan and verify the current Kafka boundaries.
8. Verify the exact number of indexed rows and their continuous positions.
9. Persist the final count, captured offsets, enriched_at, updated_at, and status READY in one SQL transaction.

The initial ENRICHING status and invalidation of previous results must be committed before exposing any replacement data.

A failure terminates the Build Job. The worker records FAILED and a diagnostic if PostgreSQL remains usable.

The status becomes READY only after the entire operation succeeds.

### 10.2 Index Construction

Create a dedicated Kafka consumer and assign partition 0 directly.

Disable automatic commits. Do not join or change the Ingestor consumer group's offsets.

Seek to the captured beginning offset. Process the readable records before the captured exclusive end offset.

The captured range is a bound for the scan, not a requirement to receive a record at every numeric offset.

For each record:

- Verify its topic, partition, and offset.
- Parse its value as a JSON object.
- Validate the presence and UUID format of eventId and datasetId.
- Allocate an internal random UUID for the child row.
- Record the next zero-based position, partition, actual offset, and original event ID.

The first readable record receives position 0, irrespective of its actual Kafka offset.

The next readable record receives the next position. Duplicate event IDs are indexed as independent records.

Use bounded batches to persist SQL rows. Do not store full payloads.

An empty poll alone does not establish that the captured range is complete.

Complete the scan only when the consumer has reached the captured exclusive end boundary.

Do not scan or index appended records beyond that boundary.

Close the consumer after completion or failure. The overall job timeout bounds the scan and its SQL operations.

### 10.3 Rebuild Behavior

A Build Job is always explicit. An existing READY enrichment does not make a new Build request an automatic no-op.

The worker first disables the previous enrichment by setting ENRICHING.

Remove the old child rows before inserting the new index rows.

A new Build Job may also replace previously retained partial rows after a FAILED operation.

The parent row UUID can be reused or replaced. Its persistence strategy is an implementation detail.

Do not expose the previous READY results while rebuilding.

If the new Build fails, keep its incomplete index rows for investigation. Do not restore the previous index as a fallback.

There is no retained index history or automatic retry in the MVP.

### 10.4 Empty Topic

An existing Kafka topic with equal beginning and end offsets is a valid Build Job input.

The worker completes the bounded empty scan without adding any child rows.

Persist READY, total_count=0, and the captured offset boundaries.

KG3A1 returns a valid empty summary page.

KG3A2 returns EVENT_NOT_FOUND for any requested event UUID.

An empty topic and a missing Kafka topic are different: the missing topic cannot be enriched.

### 10.5 Data Consistency

The Test must establish a stable source before enrichment and preserve it during event validation.

InfraGate compares the captured beginning and end offsets with the current offsets before declaring the Build complete.

An observed change in the partition collection or offset boundaries fails the Build Job.

The index count is derived from the records actually indexed. It is not calculated by subtracting Kafka offsets.

The SQL count, parent state, and positions must agree before READY is committed.

A successful Build does not certify the expected dataset, event order, or business event content.

Kafka and PostgreSQL do not share a distributed transaction. Observable checks cannot guarantee a transactional source snapshot.

## 11. Clean Job

A Clean Job deletes readable Kafka records and removes their associated enrichment data.

It operates on one selected topic and does not reset Ingestor's consumer settings.

### 11.1 Execution Sequence

**Diagram D5 — Asynchronous Clean Job**

```mermaid
sequenceDiagram
    participant T as Tester
    participant H as InfraGate HTTP handler
    participant W as Shared worker
    participant DB as PostgreSQL
    participant K as Kafka

    T->>H: KG1A3 - DELETE events
    H->>W: Admit and submit Clean Job
    H-->>T: HTTP 202 Accepted
    par Clean Job
        W->>DB: Create or update status DELETING
        W->>K: Read current partition boundaries
        W->>K: Delete records up to exclusive end offsets
        W->>K: Verify all partitions are empty
        alt Kafka cleanup successful
            W->>DB: Delete kafka_event_offset rows
            W->>DB: Delete kafka_topic_enrichment row
        else Kafka cleanup failed
            W->>DB: Record FAILED, retain remaining SQL data
        end
    and Separate polling Step
        loop Wait for completion
            T->>H: KG2A2 - GET status
            H-->>T: Current status
        end
        T->>H: KG1A2 - GET empty
        H->>K: Inspect current boundaries
        H-->>T: Emptiness result
    end
```

The approved cleanup order is:

1. Persist status DELETING. Create the parent row if it does not exist.
2. Delete the Kafka records and verify the topic is empty.
3. Delete the matching child rows from kafka_event_offset.
4. Delete the parent row from kafka_topic_enrichment.

A successful operation leaves no current enrichment row. KG2A2 therefore reports NOT_ENRICHED for the existing topic.

The worker releases its execution slot only after cleanup completion or failure.

### 11.2 Kafka Cleanup

Use the Kafka AdminClient record-deletion operation, not topic deletion and recreation.

Read the actual current exclusive end offset for every partition in the selected topic.

Request deletion of the records before those end offsets.

Wait for the broker's deletion operation to complete within the job timeout.

Verify that every current partition satisfies the conservative emptiness rule in Section 6.2.

The beginning and end offsets do not need to be zero after the deletion.

The operation does not require the SQL event locators to identify the Kafka records to delete.

Do not modify unrelated topics, topic configuration, or consumer group offsets.

Tester ensures that relevant publishers and consumers are quiescent before issuing cleanup.

Unexpected new records or failure to verify emptiness fails the cleanup.

### 11.3 SQL Cleanup

Do not delete the SQL index rows before Kafka cleanup has succeeded and emptiness has been verified.

Keep the parent row in DELETING during the Kafka operation. It identifies an interrupted cleanup after a restart.

Once Kafka cleanup succeeds, remove the child rows followed by the parent row.

The final SQL deletions can use one transaction to preserve referential integrity.

Do not delete any data owned by another topic or adapter.

If Kafka cleanup fails, retain the associated SQL data and mark the parent FAILED if possible.

If final SQL cleanup fails, preserve the remaining data. Do not reconstruct deleted Kafka records or pretend that cleanup succeeded.

If a reliable failure outcome cannot be persisted, set global valid=false.

### 11.4 Cleanup Verification

The successful worker result is an empty Kafka topic with no remaining associated enrichment row or child rows.

The original HTTP 202 is not confirmation that this result has been achieved.

Tester performs status polling in a separate TaskStep.

After the expected status is NOT_ENRICHED, Tester separately calls KG1A2 and requires empty=true.

NOT_ENRICHED alone does not establish that a topic is empty. A topic can have records without any enrichment.

The persisted status can briefly show its previous value before the worker begins. This is an accepted MVP limitation.

No continuous monitoring, status reservation, or durable job identifier is introduced to eliminate this timing window.

A failed verification fails the Test. Manual investigation or an explicit later cleanup is required.

## 12. Error Handling and Validation

Use the shared InfraGate REST error contract. Do not add a Kafka-specific error envelope.

### 12.1 Request Validation

Apply the following checks where relevant:

- Validate the topic path parameter and the configured permitted resource scope.
- Validate eventId as a UUID for KG3A2.
- Validate index, size, and page arithmetic for event retrieval.
- Reject operational requests when the global validity flag is false.
- Reject job admission when another job is active.
- Require an enabled, consistent enrichment for event retrieval.

Job admission performs only fast local checks. Infrastructure checks requiring blocking I/O belong to the worker.

For example, a valid topic name does not establish that the topic exists in Kafka.

A missing topic or unsupported partition count discovered by the worker is an asynchronous job failure.

Synchronous inspection and retrieval APIs perform the required infrastructure checks within their own timeouts.

### 12.2 HTTP Errors

**Table T13 — Kafka REST errors**

| HTTP | errorCode | Condition |
|---:|---|---|
| 400 | INVALID_REQUEST | Invalid path, UUID, pagination parameter, or resource scope |
| 404 | TOPIC_NOT_FOUND | Selected topic does not exist during a synchronous query |
| 404 | EVENT_NOT_FOUND | Enabled enrichment contains no match for the requested eventId |
| 409 | ENRICHMENT_NOT_READY | Index is absent, disabled, or observably inconsistent |
| 409 | OPERATION_CONFLICT | Another job is active when a new job is requested |
| 500 | INTERNAL_ERROR | Unexpected dependency or application failure, including global invalidity |
| 500 | OPERATION_TIMEOUT | Synchronous operation exceeds its REST timeout |

Example error:

```json
{
  "errorCode": "ENRICHMENT_NOT_READY",
  "message": "Kafka enrichment for the requested topic is not ready."
}
```

The message provides concise diagnostic context without exposing an exception stack trace.

A synchronous operation that fails returns an error, not an apparently successful partial response.

An admitted asynchronous job cannot change the original HTTP 202 into a later HTTP error.

A successful status query returns HTTP 200 even when the persisted job status is FAILED.

If the status query itself cannot be completed, it returns the appropriate REST error instead.

### 12.3 Invalid Events

A Build Job fails immediately when a readable Kafka record cannot support a valid index entry.

Examples include a null value, malformed JSON, a non-object JSON value, or a missing or invalid required UUID.

Do not skip the invalid record and continue building an apparently complete index.

Do not silently count it as an indexed event.

Keep already committed partial index rows for investigation.

Log the actual record position and diagnostic without exposing arbitrary payload content.

A selected detail record that cannot be parsed or verified fails the entire response.

Validation remains technical. Tester owns all assertions about the expected event fields and dataset.

### 12.4 Partial Failures

**Table T14 — Partial failures and required outcomes**

| Failure | Expected outcome |
|---|---|
| Build fails during the Kafka scan | Stop; retain committed rows; record FAILED |
| Build SQL write fails | Stop; retain committed rows; record FAILED if possible |
| Build or Clean times out | Stop; record FAILED if possible; retain evidence |
| Kafka cleanup fails | Keep SQL rows; record FAILED if possible |
| SQL cleanup fails after Kafka deletion | Preserve remaining SQL data; record FAILED if possible |
| Reliable failure state cannot be persisted | Set global valid=false; retain service for investigation |

Do not delete partial data as a general failure-handling action.

Do not automatically retry, resume unfinished operations, or restart InfraGate after a failure.

An explicitly requested future Build or Clean Job may replace retained data while InfraGate remains valid.

Ordinary read failures and request timeouts do not themselves prove an index is inconsistent.

An observed missing or mismatched indexed record does establish an unusable index.

### 12.5 Unexpected Kafka Changes

Check the selected enrichment's captured partition and offset boundaries against the current topic when serving KG3 requests.

Perform the checks before and after page selection and record retrieval.

For KG3A1, the result IDs still come from SQL. Boundary checking does not require a full payload scan.

For KG3A2, verify that every retrieved record matches its indexed location and original event ID.

An observed source mismatch makes the affected enrichment unusable.

Record FAILED with a diagnostic when possible, and reject the retrieval with ENRICHMENT_NOT_READY.

Do not silently rebuild the index or return uncertain results.

If the service cannot persist a reliable invalidation outcome, set global valid=false.

Offset boundaries and exact-record checks cannot detect every possible source mutation.

Tester remains responsible for preventing writes, cleanup, and retention changes during enrichment and validation.

### 12.6 Global Validity

The shared in-memory InfraGate validity flag is independent of Kafka enrichment status.

Initialize valid=false before startup checks. Only a successful initialization sets it to true.

A normal job failure does not make InfraGate globally invalid if the failure is recorded consistently.

An unrecoverable SQL or internal state inconsistency sets valid=false.

From that point onward, reject operational Kafka requests and do not admit or start new jobs.

The same global validity gate applies to other adapters.

General health and state diagnostics remain accessible while invalid.

The service may still be running and respond to health checks, even though it cannot safely handle operational requests.

There is no validity update or recovery API in MVP. Only a successful manual restart can restore valid=true.

## 13. Configuration and Timeouts

Kafka settings are static application configuration supplied through Spring Boot properties and the deployment environment.

They are not mutable runtime settings or an additional REST API.

The root README defines shared InfraGate configuration and deployment requirements.

### 13.1 Kafka Configuration

**Table T15 — Adapter configuration requirements**

| Configuration | MVP requirement |
|---|---|
| Bootstrap servers | Kafka endpoints supplied by the deployment |
| Test topic scope | Configured permitted test resources |
| Expected partition count | 1 for enrichment |
| Consumer assignment | Explicit assignment to the required partition |
| Automatic offset commit | Disabled |
| Source retention | Long enough to preserve records for the complete Test |
| SQL insert batch size | Implementation choice; bounded batches |
| Client timeouts | Bounded by the relevant REST or job timeout |

The Manager repository defines the actual Docker service names, network addresses, topic initialization, and deployment environment.

Do not hard-code a broker hostname into Java code.

Use the original Generator's string key and JSON value contracts when decoding records.

The client configuration must not change the Ingestor consumer group.

### 13.2 SQL Configuration

Both adapters use the shared InfraGate PostgreSQL instance.

Kafka tables are distinct from MinIO tables.

The application must create or migrate its SQL schema before operational requests are enabled.

The SQL connection configuration comes from the deployment environment. Do not publish credentials in this document or application logs.

Use transactions for related status and index updates.

The startup process verifies the required schema and database access.

### 13.3 Execution Timeouts

**Table T16 — Timeout and concurrency defaults**

| Setting | Default | Scope |
|---|---:|---|
| REST operation timeout | 20 seconds | One synchronous API operation |
| Background job timeout | 300 seconds | One Build or Clean Job |
| Global concurrent jobs | 1 | All InfraGate adapters combined |

The two timeouts are configurable and independent.

The REST timeout applies to the complete synchronous request, including SQL and Kafka operations.

The asynchronous admission endpoints return promptly. They do not wait for the background job or consume its time budget.

The job timeout starts when the worker begins executing the job.

All operations inside the job must respect its remaining time budget.

When a timeout occurs, stop processing and close or cancel the active client operations where supported.

Record a failed job result if persistence remains available.

Do not release the worker slot while timed-out work can continue modifying the source or SQL state.

Tester has its own TaskStep and polling timeout configuration. It is not part of InfraGate configuration.

A Tester timeout does not cancel an InfraGate job.

## 14. Logging and Recovery

### 14.1 Logging

Use structured application logs for operational events and failures.

Include the relevant context when available:

- API ID, selected topic, requested event ID, and page parameters.
- Job type, start and finish times, duration, and terminal result.
- Status transitions and the captured Kafka offset boundaries.
- Indexed record counts and progress of long scans.
- Actual partition and offset of a malformed or mismatched record.
- Cleanup progress, verification results, and failed infrastructure calls.
- Global validity changes and startup recovery results.
- Exception details needed for investigation.

The persisted message is a short diagnostic. Detailed exceptions belong in application logs.

Do not log complete event payloads, arbitrary Kafka headers, or database credentials by default.

### 14.2 Startup Recovery

InfraGate initially runs with valid=false. No operational Kafka request can proceed during initialization.

The shared startup process performs basic checks of the configured infrastructure and the SQL schema.

Inspect the persisted Kafka enrichment rows for interrupted Build and Clean Jobs.

No background worker from the previous application process survives a restart.

Convert any persisted ENRICHING or DELETING row to FAILED with an interruption diagnostic.

Perform these recovery updates before enabling operational requests.

Preserve the existing SQL rows and source data for manual investigation.

Previously completed READY rows may remain in PostgreSQL. Their usability still depends on the consistency checks for each retrieval.

Do not resume interrupted jobs or start automatic cleanup.

When all required startup checks and reconciliation complete successfully, set valid=true.

If startup checks or recovery cannot establish a reliable state, remain invalid.

Keep diagnostic access available rather than automatically restarting the service.

### 14.3 Interrupted Build Job

A persisted ENRICHING status after a process crash indicates a Build Job that did not record a complete outcome.

Do not assume that the partial index is complete, even if its row count appears plausible.

Mark the enrichment FAILED and record an interruption message.

Retain its existing child rows.

A later explicit Build Job can replace the partial index. An explicit Clean Job can delete the source data and associated index.

### 14.4 Interrupted Clean Job

A persisted DELETING status after a process crash indicates an interrupted cleanup.

Some or all Kafka records may already have been deleted.

The parent row remains available until its final removal during successful cleanup.

Do not infer cleanup success from the remaining SQL rows or automatically continue an interrupted operation.

Mark the retained parent FAILED and preserve the remaining rows.

If no parent remains, the status query reports NOT_ENRICHED for the existing topic.

The user must separately verify actual Kafka emptiness before relying on cleanup completion.

### 14.5 Manual Investigation and Recovery

The MVP uses manual intervention rather than automatic recovery workflows.

A human can investigate logs, inspect the selected Kafka topic, and inspect the retained SQL data.

When InfraGate is valid, use the existing inspection, status, and explicit cleanup or rebuild APIs as appropriate.

When InfraGate is invalid, only diagnostics are available. Investigate and repair the underlying infrastructure or SQL inconsistency.

A subsequent successful application restart is required to restore global validity.

Do not modify global validity through a REST endpoint.

Do not manually mark SQL enrichment READY as a substitute for a successfully completed Build Job.

Tester separately controls review of failed or interrupted Tasks before allowing a new Test.

The InfraGate validity flag does not modify Tester task status or review flags.

## 15. Tester Integration

The [Tester README](https://github.com/orbartal/commerce-etlav-tester) owns the complete first E2E Test execution plan.

This section specifies the Kafka-related interactions and the required outcomes.

The complementary [MinIO adapter](infra-gate-minio.md) defines MinIO-specific operations and the complete 42-Step integration plan.

The approved Step numbering in this section is the target for the corresponding Tester README update.

### 15.1 Scenario Objective

The first Test validates the event pipeline from Generator through Kafka and Ingestor to MinIO.

Tester compares the expected events obtained from Generator with the actual Kafka and MinIO event series.

Tester uses InfraGate as its adapter for Kafka and MinIO. Tester never uses their native clients directly.

InfraGate provides actual data and technical metadata; Tester determines the result of the Test.

### 15.2 Preconditions

Before the Kafka portion of a Test:

- The configured Kafka topic exists and supports MVP enrichment through one partition.
- The relevant microservices are available and operational.
- InfraGate global validity is true.
- No conflicting InfraGate job is active.
- Tester is permitted to create the new Task.
- Generator and Ingestor can be controlled through their existing REST APIs.

Step 3 calls GG1A2 (GET /api/v1/state) and requires valid=true before continuing Setup.

The health endpoint GG1A1 (GET /actuator/health) remains available for manual diagnostics.

It is not a separate Step in the first E2E Test.

Health and validity answer different questions. A running service is not necessarily ready to handle operational requests.

### 15.3 Setup Phase

Establish quiescence before cleaning the selected Kafka topic.

Disable publication and consumption through the respective microservices' settings APIs.

Let currently active event actions finish and use the corresponding state queries to establish inactivity.

Record the attempted Kafka cleanup before submitting KG1A3. Require HTTP 202.

A separate TaskStep polls KG2A2 once per invocation, subject to Test failure and timeout policies.

- DELETING: Repeat using the delayed-repeat mechanism.
- NOT_ENRICHED: Complete the cleanup polling Step.
- FAILED: Fail the Step and retain the diagnostic.
- Unexpected status, request error, or exhausted polling budget: Fail the Step.

The Clean Job admission Step does not wait for completion.

Steps 12–14 are separate: submit the Kafka Clean Job, poll its status, then independently verify emptiness.

After the completion status, verify empty=true through KG1A2.

Continue the remaining Setup actions only after successful Kafka cleanup and verification.

Complete the corresponding MinIO cleanup after the Kafka cleanup:

- Step 15: Submit the MinIO Clean Job through MG1A4.
- Step 16: Poll MG2A2 until NOT_ENRICHED.
- Step 17: Verify empty=true through MG1A3.

For both adapters, NOT_ENRICHED alone does not certify that the source is empty.

After both sources are empty, enable Ingestor consumption (Step 18) and verify its running, valid state (Step 19).

Then enable Generator publication (Step 20).

### 15.4 Scenario Phase

The Generator publishes the Scenario's events, using the Test's dataset identity.

Ingestor processes the published events and stores them in MinIO.

Tester establishes that the expected processing has finished.

Stop further publication and consumption and wait until active event processing finishes.

Ensure that the source remains stable during Kafka enrichment and validation.

Record the attempted Build before submitting KG2A1. Require HTTP 202.

A separate TaskStep polls KG2A2 once per invocation. Repeat while ENRICHING and succeed on READY.

FAILED, an unexpected status, an API error, or an exhausted polling budget fails the Step.

Require the expected successful Kafka enrichment and retrieve its exact total count.

Steps 27 and 28 submit the Kafka Build Job and poll until READY.

Before retrieving Kafka or MinIO event data, submit the MinIO Build Job (Step 29, MG2A1).

Poll MG2A2 until READY (Step 30). The jobs run sequentially through the shared worker.

Use KG3A1 (Step 31) to read the complete ordered Kafka event ID series through pagination.

For the clean first Test, compare the count and event ordering with the Generator's expected event series.

Duplicate IDs or missing expected records fail the first Test.

Use KG3A2 (Step 32) to retrieve the details for each selected event UUID.

For this Scenario, expect exactly one matching Kafka record per expected event UUID.

Compare the approved MVP fields:

- eventId
- datasetId
- eventSequence
- eventType
- retailClientId

Kafka ordering is based on actual offsets. Generator ordering is based on eventSequence.

The Test, not InfraGate, compares the logical event sequences (Step 33).

Then validate MinIO using MG3A1 (Step 34) and MG3A2 (Step 35).

InfraGate returns MinIO summary pages in lexicographic object-key order, which is not necessarily eventSequence order.

Tester compares the same five original event fields and sorts the retrieved MinIO event details by eventSequence.

Step 36 compares the logical MinIO series with the expected Generator sequence.

The adapter-specific validation and retrieval contracts are defined in the [MinIO adapter document](infra-gate-minio.md).

Tester can write all observed Ingestor counters into the report without imposing unnecessary equality assertions on every counter.

Stop Scenario validation at the first discrepancy in the MVP.

### 15.5 Teardown Phase

Follow the Test's defined Teardown Steps and execution policies.

Ensure that further publication and consumption are disabled.

If the Test attempted a Kafka Build or Clean Job, check whether that operation is still running.

This includes an attempted admission whose HTTP response was lost or timed out.

If neither command was attempted, the existing Teardown Step can finish without a Kafka API call.

ENRICHING and DELETING indicate active work. Poll KG2A2 if required, subject to the TaskStep limits.

Treat an unexpected job failure or timeout as a Test failure.

Preserve failure evidence and do not automatically clean failed data merely to make the system appear ready.

Step 40 checks the attempted Kafka jobs. Step 41 independently checks the attempted MinIO jobs.

Each adapter uses one Teardown Step to check both its Build and Clean Job types.

Step 42 generates and persists the final Task report, including failures. Apply the manual review policy when the Test fails.

InfraGate does not update the Tester Task or Report tables.

### 15.6 API Call Summary

**Table T17 — Kafka-related Test interactions**

| Step | Phase | API | Required successful outcome |
|---:|---|---|---|
| 3 | SETUP | GG1A2 | Global valid=true |
| 12 | SETUP | KG1A3 | Clean Job accepted (HTTP 202) |
| 13 | SETUP | KG2A2 | Separate polling until NOT_ENRICHED |
| 14 | SETUP | KG1A2 | Topic emptiness confirmed |
| 27 | SCENARIO | KG2A1 | Build Job accepted (HTTP 202) |
| 28 | SCENARIO | KG2A2 | Separate polling until READY |
| 31 | SCENARIO | KG3A1 | Expected count and complete event ID series |
| 32 | SCENARIO | KG3A2 | Actual records and selected payload fields |
| 33 | SCENARIO | None (local) | Kafka offset order matches the expected logical series |
| 40 | TEARDOWN | KG2A2 | No Test-initiated Kafka job remains active, if one was attempted |

The table gives the Kafka-related Step numbering and required outcomes. It does not duplicate the complete Tester TaskStep list.

GG1A1 provides service health diagnostics. KG1A1 provides actual Kafka partition-offset diagnostics.

Neither API is a mandatory separate Step in the first E2E Test.

The complete approved Test contains 42 logical Steps:

- SETUP: Steps 1–20 (ON_SUCCESS).
- SCENARIO: Steps 21–36 (ON_SUCCESS).
- TEARDOWN: Steps 37–42 (ALWAYS).

The inclusive SCENARIO boundaries are `new TestPhases(21, 36)`.

The MinIO-related Steps are 15–17, 29–30, 34–36, and 41.

Step 42 is the final report Step.

The complete Step list is recorded in the [MinIO adapter document](infra-gate-minio.md#93-complete-logical-step-list).

The Tester README will be synchronized with this approved plan after InfraGate documentation is finalized.

### 15.7 E2E Sequence Diagram

**Diagram D6 — Kafka portion of the first E2E Test**

```mermaid
sequenceDiagram
    participant T as Tester
    participant G as Generator
    participant I as Ingestor
    participant F as InfraGate
    participant K as Kafka
    participant M as MinIO

    Note over T,M: SETUP - Steps 1-20
    Note over T,I: Steps 1-2 - Generator and Ingestor readiness
    T->>F: 3 - GG1A2 GET state
    F-->>T: valid=true
    Note over T,G: Steps 4-6 - Retrieve Scenario and expected events
    T->>G: 7 - Disable publication
    T->>I: 8 - Disable consumption
    T->>I: 9 - Poll until stopped and valid
    T->>I: 10 - Reset processing data
    T->>I: 11 - Verify event registry is empty
    T->>F: 12 - KG1A3 submit Clean Job
    F-->>T: 202 Accepted
    par Kafka Clean Job
        F->>K: Delete records and verify emptiness
        Note over F: Delete Kafka SQL index and parent
    and Step 13 - Separate cleanup polling
        loop Wait for completion
            T->>F: KG2A2 GET status
            F-->>T: Current status; require NOT_ENRICHED to finish
        end
    end
    T->>F: 14 - KG1A2 GET empty
    F-->>T: empty=true
    T->>F: 15 - MG1A4 submit MinIO Clean Job
    F-->>T: 202 Accepted
    par MinIO Clean Job
        F->>M: Delete dataset objects and verify emptiness
        Note over F: Delete MinIO SQL index and parent
    and Step 16 - Separate cleanup polling
        loop Wait for completion
            T->>F: MG2A2 GET status
            F-->>T: Current status; require NOT_ENRICHED to finish
        end
    end
    T->>F: 17 - MG1A3 GET empty
    F-->>T: empty=true
    T->>I: 18 - Enable consumption
    T->>I: 19 - Poll until running and valid
    T->>G: 20 - Enable publication

    Note over T,M: SCENARIO - Steps 21-36
    T->>G: 21 - Publish selected Scenario
    G->>K: Publish original events
    K-->>I: Consume original events
    I->>M: S3 PUT event objects
    G-->>T: Publication result
    T->>G: 22 - Disable publication
    T->>I: 23 - Poll expected unique-event count
    T->>I: 24 - Disable consumption
    T->>I: 25 - Verify stopped and validate counters
    T->>I: 26 - Retrieve and validate event IDs
    T->>F: 27 - KG2A1 submit Build Job
    F-->>T: 202 Accepted
    par Kafka Build Job
        K-->>F: Scan records in offset order
        Note over F: Build and commit Kafka SQL index
    and Step 28 - Separate enrichment polling
        loop Wait for completion
            T->>F: KG2A2 GET status
            F-->>T: Current status; require READY to finish
        end
    end
    T->>F: 29 - MG2A1 submit MinIO Build Job
    F-->>T: 202 Accepted
    par MinIO Build Job
        F->>M: S3 list dataset object keys
        Note over F: Build and commit MinIO SQL index
    and Step 30 - Separate enrichment polling
        loop Wait for completion
            T->>F: MG2A2 GET status
            F-->>T: Current status; require READY to finish
        end
    end
    loop Step 31 - Kafka summary pages
        T->>F: KG3A1 GET event IDs
        F-->>T: Ordered page
    end
    loop Step 32 - Kafka details for expected IDs
        T->>F: KG3A2 GET event details
        K-->>F: Read exact record offsets
        F-->>T: Payload and Kafka metadata
    end
    Note over T: 33 - Validate Kafka ordering
    loop Step 34 - MinIO summary pages
        T->>F: MG3A1 GET event IDs
        F-->>T: IDs in object-key order
    end
    loop Step 35 - MinIO details for expected IDs
        T->>F: MG3A2 GET event details
        F->>M: S3 GET event object
        F-->>T: Payload and MinIO metadata
    end
    Note over T: 36 - Sort by eventSequence and validate logical order

    Note over T,M: TEARDOWN - Steps 37-42
    T->>G: 37 - Disable publication
    T->>I: 38 - Disable consumption
    T->>I: 39 - Poll until processing stops
    opt Step 40 - Kafka job attempted
        T->>F: KG2A2 - Poll until no active Kafka job
    end
    opt Step 41 - MinIO job attempted
        T->>F: MG2A2 - Poll until no active MinIO job
    end
    Note over T: 42 - Generate and persist final report
```

This diagram shows the successful execution order and the separate asynchronous job-polling Steps.

The full Generator, Ingestor, and MinIO REST contracts are defined in their respective documents.

The exact interleaving of publication and consumption depends on the Test configuration.

If data processing has already finished, a polling Step can complete on its first invocation.

Test failures follow the generic execution policies: remaining success-only Steps are skipped, and Teardown Steps execute.

### 15.8 Test Failure Policy

HTTP admission success does not imply job success.

A terminal FAILED status, synchronous API error, inconsistent count, or event mismatch causes the corresponding Test Step to fail.

Tester records the failure and applies its generic Task execution policy.

A Tester failure does not automatically cancel a previously admitted InfraGate job.

A stopped or interrupted Test may leave data that requires manual investigation and cleanup.

The first Test is designed for simple, sequential validation, not maximum throughput or exhaustive mismatch collection.

## 16. Verification Scenarios

Implement automated checks for the adapter's REST contracts, SQL model, Kafka interactions, and lifecycle behavior.

Use isolated test resources. Do not run destructive verification scenarios against unrelated topics.

### 16.1 Unit Tests

- Validate all accepted and rejected path and pagination parameter values.
- Verify the five Kafka enrichment statuses and their isEnable flags.
- Verify the pagination envelope and responseCount calculation.
- Verify exact ordered offset and ID mapping for records with offset gaps.
- Verify duplicate IDs are retained rather than deduplicated.
- Verify event UUID parsing and malformed record rejection.
- Verify metadata mapping and Base64 header encoding, including duplicate names, nulls, and empty values.
- Verify standard HTTP error responses and the global validity gate.

### 16.2 Integration Tests

**Table T18 — Integration verification cases**

| Case | Expected behavior |
|---|---|
| Existing empty topic with nonzero offsets | KG1A2 returns true |
| Existing nonempty topic | KG1A2 returns false using the conservative boundary rule |
| Missing topic, synchronous query | HTTP 404, TOPIC_NOT_FOUND |
| One-partition topic containing valid events | Build completes READY and exact count |
| Topic with more than one partition | Build fails; no usable index |
| Successfully enriched empty topic | READY with totalCount=0 |
| Repeated event UUIDs at different offsets | Separate ordered index rows and detail matches |
| Offset gaps | Continuous SQL positions; original offsets unchanged |
| Summary page beyond last match | HTTP 200, correct totalCount, empty items |
| Details page beyond last match | HTTP 200, correct matching totalCount, empty items |
| Details UUID with no match | HTTP 404, EVENT_NOT_FOUND |
| Index not enabled | HTTP 409, ENRICHMENT_NOT_READY |
| Malformed record after a valid batch | FAILED; committed partial rows retained |
| Successful cleanup | Kafka empty, related SQL rows removed |
| Clean an already-empty topic | Successful cleanup without deleting topic |
| Explicit rebuild | Previous results replaced; no duplicate locator rows |

Include integration cases that check that InfraGate never commits Ingestor offsets.

### 16.3 Concurrency Tests

Verify that the single global worker does not execute two jobs at the same time.

While a job occupies the execution slot, a conflicting admission returns OPERATION_CONFLICT.

Verify fast HTTP 202 admission without waiting for Kafka or PostgreSQL job operations.

Verify that status polling is independent of the worker thread.

Event retrieval must reject a persisted disabled enrichment status.

Verify that an admitted job can complete after the originating HTTP request has ended.

Do not add a requirement for a durable reservation or eliminate the approved pre-worker status timing window in these tests.

### 16.4 Recovery Tests

- Interrupt a Build Job with committed partial rows. Restart and verify FAILED with retained evidence.
- Interrupt a Clean Job before Kafka deletion completes. Verify the retained parent becomes FAILED.
- Interrupt a Clean Job after Kafka deletion but before SQL cleanup. Verify manual recovery remains possible.
- Simulate ordinary Kafka or SQL job errors. Verify the failure is recorded when persistence is available.
- Simulate an unrecoverable SQL state failure. Verify valid=false and rejected operational requests.
- Verify General diagnostic APIs remain reachable while the service is invalid.
- Verify invalidity cannot be reset by an API call.
- Verify that a successful manual restart after repair restores validity without resuming old jobs.

### 16.5 Consistency Tests

Verify that the adapter rejects an observed change in the captured Kafka boundaries during Build or retrieval.

Verify that an exact-offset seek returning a later record never silently substitutes that record.

Verify that a mismatched event UUID or malformed detail payload fails the entire response.

Check that the parent count equals the actual indexed row count on successful Build completion.

Check SQL foreign keys, unique positions, unique Kafka record locators, and non-unique original event IDs.

Verify that both REST operations and background jobs apply their respective configured timeouts.

Verify that a failed job retains its partial evidence and releases the global worker only when it has stopped.

Test the documented observable consistency guarantees, not an unsupported transactional Kafka snapshot guarantee.

## 17. Future Extensions

This section records possible later versions. None of these capabilities are required for the MVP.

### 17.1 Sparse Indexing

For larger topics, consider storing offset checkpoints rather than one SQL locator per record.

A sparse representation may reduce SQL storage and index-building cost.

Exact record counts and event-ID lookup would still require an appropriate indexing or scanning strategy.

Preserve the external REST pagination and event identity contracts.

### 17.2 Multi-Partition Topics

Support enrichment for topics with multiple partitions.

Define a deterministic global page order and record-position mapping.

Keep the actual partition and offset for every returned Kafka record.

Do not assume offsets from different partitions form one global sequence.

### 17.3 Multiple Datasets

Support multiple datasets within a topic if later Test Scenarios require them.

Define dataset-aware query scope and indexing without assigning Tester-specific business logic to InfraGate.

The current topic-wide APIs and duplicate event handling remain the baseline.

### 17.4 Parallel Job Execution

Replace the single global worker with a bounded worker pool if parallel Tests or multiple independently managed resources require it.

Define per-resource concurrency, durable admission, cancellation, and safe interaction with event retrieval.

These additional coordination requirements are deferred.

### 17.5 Automatic Recovery

Consider resumable Build Jobs, resumable Clean Jobs, persisted progress, and automatic failure recovery.

Later versions may inspect incomplete SQL and source data and continue an interrupted operation safely.

Automatic recovery must preserve the same observable status, count, and consistency contracts.

### 17.6 Completion Notifications

Introduce optional asynchronous completion notifications for Tester.

A later version could replace repeated status polling with a notification mechanism.

The MVP retains simple REST admission and separate polling Steps.

### 17.7 Stronger Snapshot Integrity

Consider stronger source identities, topic recreation detection, record fingerprints, or versioned enrichment snapshots.

These mechanisms may detect changes not observable through the current boundary checks.

The MVP relies on Tester to maintain stable source data.

### 17.8 Deployment Alternatives

Retain the Kafka and MinIO adapters as one InfraGate microservice in the MVP.

Future deployments could use separate services or independently scaled workers if justified by workload and operations.

Additional infrastructure adapters can be documented in their own files under docs.

## 18. References

### Project documentation

- [InfraGate main README](../README.md)
- [InfraGate MinIO adapter](infra-gate-minio.md) — complementary adapter specification
- [CommerceETLAV Manager](https://github.com/orbartal/commerce-etlav-manager)
- [Manager — Architecture](https://github.com/orbartal/commerce-etlav-manager/blob/main/docs/architecture.md)
- [Manager — Events](https://github.com/orbartal/commerce-etlav-manager/blob/main/docs/events.md)
- [CommerceETLAV Tester](https://github.com/orbartal/commerce-etlav-tester)
- [CommerceETLAV Generator](https://github.com/orbartal/commerce-etlav-generator)
- [CommerceETLAV Ingestor](https://github.com/orbartal/commerce-etlav-ingestor)

### Technology documentation

- [Apache Kafka documentation](https://kafka.apache.org/documentation/)
- [Apache Kafka project](https://kafka.apache.org/)
- [PostgreSQL documentation](https://www.postgresql.org/docs/)
- [Spring Boot documentation](https://docs.spring.io/spring-boot/)
- [Springdoc OpenAPI](https://springdoc.org/)
- [Docker Compose documentation](https://docs.docker.com/compose/)

The main InfraGate README owns shared development, Docker deployment, and service configuration guidance.

