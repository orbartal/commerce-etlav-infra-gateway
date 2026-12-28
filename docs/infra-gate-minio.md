# InfraGate MinIO

[← CommerceETLAV InfraGate](../README.md) | [← CommerceETLAV Manager](https://github.com/orbartal/commerce-etlav-manager)

This document specifies the MinIO adapter of the CommerceETLAV InfraGate microservice.

Read the [main InfraGate README](../README.md) first for shared architecture, General APIs, validity, job execution,
REST conventions, and deployment requirements.

The MinIO adapter provides storage inspection, asynchronous cleanup and enrichment, and paginated event retrieval.

> **Design status:** Approved MinIO MVP design. This is an implementation specification, not an implemented application.

## Table of Contents

- [1. MI01 — MinIO Domain](#1-mi01--minio-domain)
  - [1.1 Purpose and Scope](#11-purpose-and-scope)
  - [1.2 Storage Model](#12-storage-model)
  - [1.3 MVP and Future Assumptions](#13-mvp-and-future-assumptions)
  - [1.4 Assumptions and Limitations](#14-assumptions-and-limitations)
- [2. MI02 — REST API Groups](#2-mi02--rest-api-groups)
  - [2.1 REST API Contract](#21-rest-api-contract)
  - [2.2 Common Behavior and Pagination](#22-common-behavior-and-pagination)
- [3. MI03 — Storage API](#3-mi03--storage-api)
  - [3.1 MG1A1 — List Buckets](#31-mg1a1--list-buckets)
    - [3.1.1 REST API Contract](#311-rest-api-contract)
    - [3.1.2 Internal MinIO API](#312-internal-minio-api)
    - [3.1.3 Conversion Algorithm](#313-conversion-algorithm)
    - [3.1.4 Assumptions and Cost](#314-assumptions-and-cost)
  - [3.2 MG1A2 — List Datasets](#32-mg1a2--list-datasets)
    - [3.2.1 REST API Contract](#321-rest-api-contract)
    - [3.2.2 Internal MinIO API](#322-internal-minio-api)
    - [3.2.3 Native Pagination](#323-native-pagination)
    - [3.2.4 Conversion Algorithm](#324-conversion-algorithm)
    - [3.2.5 Assumptions and Cost](#325-assumptions-and-cost)
  - [3.3 MG1A3 — Check Dataset Emptiness](#33-mg1a3--check-dataset-emptiness)
    - [3.3.1 REST API Contract](#331-rest-api-contract)
    - [3.3.2 Internal MinIO API](#332-internal-minio-api)
    - [3.3.3 Conversion Algorithm](#333-conversion-algorithm)
    - [3.3.4 Assumptions and Cost](#334-assumptions-and-cost)
  - [3.4 MG1A4 — Asynchronous Cleanup](#34-mg1a4--asynchronous-cleanup)
    - [3.4.1 Purpose and Scope](#341-purpose-and-scope)
    - [3.4.2 REST API Contract](#342-rest-api-contract)
    - [3.4.3 Internal MinIO API](#343-internal-minio-api)
    - [3.4.4 Asynchronous Execution](#344-asynchronous-execution)
    - [3.4.5 Cleanup Algorithm](#345-cleanup-algorithm)
    - [3.4.6 SQL Data Cleanup](#346-sql-data-cleanup)
    - [3.4.7 Failure Handling and Recovery](#347-failure-handling-and-recovery)
    - [3.4.8 Tester Integration](#348-tester-integration)
- [4. MI04 — Enrichment API](#4-mi04--enrichment-api)
  - [4.1 Purpose and Scope](#41-purpose-and-scope)
  - [4.2 REST API Contracts](#42-rest-api-contracts)
    - [4.2.1 API Summary](#421-api-summary)
    - [4.2.2 MG2A1 — Submit Build Job](#422-mg2a1--submit-build-job)
    - [4.2.3 MG2A2 — Retrieve Enrichment Status](#423-mg2a2--retrieve-enrichment-status)
  - [4.3 Enrichment Status](#43-enrichment-status)
    - [4.3.1 Status Lifecycle](#431-status-lifecycle)
  - [4.4 Asynchronous Execution](#44-asynchronous-execution)
  - [4.5 Build Job Algorithm](#45-build-job-algorithm)
    - [4.5.1 Internal MinIO API](#451-internal-minio-api)
    - [4.5.2 Execution Steps](#452-execution-steps)
    - [4.5.3 Empty Dataset](#453-empty-dataset)
  - [4.6 Key Validation](#46-key-validation)
  - [4.7 SQL Enrichment Data](#47-sql-enrichment-data)
  - [4.8 Failure Handling and Consistency](#48-failure-handling-and-consistency)
    - [4.8.1 Source Stability](#481-source-stability)
  - [4.9 Tester Integration](#49-tester-integration)
  - [4.10 MVP and Future Assumptions](#410-mvp-and-future-assumptions)
- [5. MI05 — Event API](#5-mi05--event-api)
  - [5.1 Approved REST Map](#51-approved-rest-map)
  - [5.2 Pagination Standard](#52-pagination-standard)
  - [5.3 MG3A1 — Event Summaries](#53-mg3a1--event-summaries)
  - [5.4 MG3A2 — Event Details](#54-mg3a2--event-details)
  - [5.5 Data Mapping](#55-data-mapping)
  - [5.6 Retrieval Algorithm and Validation](#56-retrieval-algorithm-and-validation)
  - [5.7 MinIO Event Ordering — Approved Option A](#57-minio-event-ordering--approved-option-a)
  - [5.8 Event Payload Retrieval](#58-event-payload-retrieval)
- [6. MI06 — SQL Persistence](#6-mi06--sql-persistence)
  - [6.1 Approved SQL Data Model](#61-approved-sql-data-model)
    - [6.1.1 minio_dataset_enrichment](#611-minio_dataset_enrichment)
    - [6.1.2 minio_event_index](#612-minio_event_index)
    - [6.1.3 Entity Relationship Diagram](#613-entity-relationship-diagram)
    - [6.1.4 Single Source of Truth](#614-single-source-of-truth)
    - [6.1.5 Rebuild and Cleanup](#615-rebuild-and-cleanup)
  - [6.2 SQL Index and Pagination](#62-sql-index-and-pagination)
    - [6.2.1 Building the Index in Linear Source Processing](#621-building-the-index-in-linear-source-processing)
    - [6.2.2 Efficient Random-Access Pagination](#622-efficient-random-access-pagination)
    - [6.2.3 Complexity Comparison](#623-complexity-comparison)
    - [6.2.4 Direct Event UUID Lookup](#624-direct-event-uuid-lookup)
- [7. MI07 — Job Execution](#7-mi07--job-execution)
  - [7.1 Asynchronous Execution](#71-asynchronous-execution)
    - [7.1.1 Job Comparison](#711-job-comparison)
- [8. MI08 — Failure Handling](#8-mi08--failure-handling)
  - [8.1 Shared REST Errors](#81-shared-rest-errors)
  - [8.2 Fail Fast and Cheap](#82-fail-fast-and-cheap)
  - [8.3 Required Metadata Validation — Approved Option A](#83-required-metadata-validation--approved-option-a)
  - [8.4 Consistency Limitations](#84-consistency-limitations)
  - [8.5 Failure Handling and Recovery](#85-failure-handling-and-recovery)
- [9. MI09 — Tester Integration](#9-mi09--tester-integration)
  - [9.1 Test Scope](#91-test-scope)
  - [9.2 Phase Boundaries](#92-phase-boundaries)
  - [9.3 Complete Logical Step List](#93-complete-logical-step-list)
  - [9.4 Execution and Validation Rules](#94-execution-and-validation-rules)
  - [9.5 Complete InfraGate API Inventory](#95-complete-infragate-api-inventory)
- [10. Configuration and Timeouts](#10-configuration-and-timeouts)
  - [10.1 Technology Stack](#101-technology-stack)
  - [10.2 MinIO Configuration](#102-minio-configuration)
  - [10.3 PostgreSQL Configuration](#103-postgresql-configuration)
  - [10.4 Timeouts and Concurrency](#104-timeouts-and-concurrency)
- [11. Verification Scenarios](#11-verification-scenarios)
  - [11.1 Unit Tests](#111-unit-tests)
  - [11.2 Integration Tests](#112-integration-tests)
  - [11.3 Concurrency Tests](#113-concurrency-tests)
  - [11.4 Failure and Recovery Tests](#114-failure-and-recovery-tests)
  - [11.5 E2E Verification](#115-e2e-verification)
- [12. References](#12-references)
  - [Project Documentation](#project-documentation)
  - [External Documentation](#external-documentation)

## 1. MI01 — MinIO Domain

### 1.1 Purpose and Scope

InfraGate provides a consistent REST interface to the MinIO objects written by Ingestor.

It hides native S3 access, cursor-based listing, and SQL indexing from Tester.

Scenario, Task/Test, Dataset, and Event are cross-service concepts. InfraGate owns no Scenario or Test definitions.

MinIO operations are scoped to buckets, dataset prefixes, and event objects. InfraGate does not decide whether a Test passes.

The same InfraGate service exposes Kafka and MinIO adapters with one shared PostgreSQL instance and independent adapter tables.

### 1.2 Storage Model

MinIO is an S3-compatible object store. Its storage model consists of buckets and objects identified by keys.

CommerceETLAV represents a dataset through a shared object key prefix. It does not create physical dataset directories.

| Concept | Convention |
|---|---|
| Event bucket | `stores.commerce.events` |
| Dataset identifier | UUID |
| Dataset identity | Combination of bucket name and datasetId |
| Dataset prefix | `{datasetId}/` |
| Event identifier | UUID |
| Event object key | `{datasetId}/{eventId}.json` |
| Object content type | `application/json` |
| Bucket versioning | Disabled in MVP |
| Multiple datasets per bucket | Supported |

Ingestor writes one JSON object for each original Generator event.

Repeated delivery to the same object key overwrites that object when versioning is disabled.

A dataset with no objects does not appear in the native prefix listing.

An absent dataset and an empty dataset are equivalent in the MVP, provided the bucket exists.

InfraGate does not own Scenarios or Tasks. Its Storage queries do not require their identities.

Bucket creation and deletion are infrastructure responsibilities.

The Manager's planned `minio-init` container creates required buckets at startup.

InfraGate does not create or delete buckets.

### 1.3 MVP and Future Assumptions

| Assumption | MVP | Later versions |
|---|---|---|
| Event buckets | One configured event bucket | One event bucket can still support all Tests |
| Other buckets | Very few, if any | A small number may be added for other architectural purposes |
| Concurrent Tests | At most one active Test | No more than 1,000 concurrent Tests |
| Retained datasets | Normally fewer than 1,000 nonempty datasets | No more than 10,000 datasets retained in MinIO |
| Datasets per Test | One selected event dataset | May evolve with future Test designs |
| Events per dataset | Scenario dependent | Can grow substantially |
| Resource listing | Direct S3 calls, temporary in-memory result | Same approach while its cost remains acceptable |
| Persistence for listing | None | No new catalog required unless justified by scale |

The number of buckets is an architectural decision, not a function of the number of Tests or events.

One event bucket can contain many datasets and objects. Separate buckets are not required for dataset isolation.

Additional buckets may serve distinct application needs or storage policies.

We expect the event-only MVP deployment to return one visible event bucket when its credentials expose only that bucket.

Unexpected additional buckets may indicate a configuration issue. MG1A1 must report the actual accessible buckets.

The future values are project planning assumptions. They are not new runtime limits or REST validation constraints.

The MVP does not support concurrent Tests. A possible future maximum of 1,000 does not change the MVP concurrency policy.

### 1.4 Assumptions and Limitations

- All dataset cleanup is scoped to the selected bucket and exact dataset UUID prefix.
- The expected event bucket is provisioned by Manager before the application starts.
- MVP bucket versioning is disabled.
- Tester is responsible for preventing concurrent writes during cleanup.
- One job runs globally across Kafka and MinIO.
- The job uses bounded batches of at most 1,000 keys.
- The job timeout bounds the complete cleanup operation, not individual REST calls from Tester.
- A successful cleanup certifies the observed empty source and removed related SQL data.
- There is no distributed transaction between MinIO and PostgreSQL.
- Manual recovery is sufficient for the MVP.

The bounded-memory deletion algorithm remains applicable when a dataset contains many events.

Future parallelism, resumable cleanup, and more advanced failure recovery are outside the MVP.

The three Storage queries reflect directly observed MinIO resources.

A caller may use them without any event enrichment.

MG1A1 and MG1A2 build a temporary in-memory list per REST request. They do not maintain a persistent snapshot across calls.

If resources change while listing or between requests, a later page may observe a different collection.

The MVP does not introduce distributed locking, list-result caching, or a separate resource-enrichment lifecycle.

The expected small bucket count and bounded dataset population justify this approach.

If later scale makes repeated enumeration expensive, consider a cached or persistent catalog or cursor-based REST pagination.

These are optional future improvements, not implementation requirements.


## 2. MI02 — REST API Groups

### 2.1 REST API Contract

The MinIO adapter has three API groups and eight endpoints.

| Group | Purpose |
|---|---|
| MG1 — Storage | List buckets and datasets, check emptiness, submit cleanup |
| MG2 — Enrichment | Submit Build Job and query enrichment status |
| MG3 — Event | Retrieve indexed event identities and individual event details |

The full MinIO API map is below.

| ID | Method | Path |
|---|---|---|
| MG1A1 | GET | `/api/v1/minio/storage/buckets` |
| MG1A2 | GET | `/api/v1/minio/storage/buckets/{bucket}/datasets` |
| MG1A3 | GET | `/api/v1/minio/storage/buckets/{bucket}/datasets/{datasetId}/empty` |
| MG1A4 | DELETE | `/api/v1/minio/storage/buckets/{bucket}/datasets/{datasetId}/events` |
| MG2A1 | POST | `/api/v1/minio/enrichment/buckets/{bucket}/datasets/{datasetId}/prepare` |
| MG2A2 | GET | `/api/v1/minio/enrichment/buckets/{bucket}/datasets/{datasetId}/status` |
| MG3A1 | GET | `/api/v1/minio/event/summary/buckets/{bucket}/datasets/{datasetId}/events` |
| MG3A2 | GET | `/api/v1/minio/event/details/buckets/{bucket}/datasets/{datasetId}/events/{eventId}` |

API IDs are permanent documentation identifiers. Deployment-specific URL prefixes belong to Manager.

All eight endpoints use paths relative to the InfraGate service base URL.

No request body is required for these MinIO APIs.

The two asynchronous command endpoints (MG1A4, MG2A1) return HTTP 202 Accepted without a response body.

All six remaining endpoints return synchronous query responses.

The shared global validity gate applies to all operational APIs. General health and state diagnostics remain accessible.

### 2.2 Common Behavior and Pagination

The three synchronous MG1 Storage queries use the native MinIO S3 API through the AWS SDK for Java v2.

None of those three storage queries requires:

- A completed Build Job.
- An enabled enrichment status for a dataset.
- SQL queries or a persistent bucket or dataset catalog.
- Reading the actual event JSON payloads.

These remain operational APIs. The shared InfraGate global validity gate and REST timeout apply.

The default REST operation timeout is 20 seconds, as approved for Kafka and shared InfraGate behavior.

MG1A1 and MG1A2 use the standard numeric pagination contract. MG3A1 and MG3A2 use the same response format.

| Parameter | Type | Default | Constraint |
|---|---|---:|---|
| index | Integer | 0 | Nonnegative, zero-based page index |
| size | Integer | 100 | Between 1 and 1,000 inclusive |

MG3A1 also defaults to size=100. MG3A2 defaults to size=10.

The first position of the requested page is index × size. Validate arithmetic and numeric bounds.

The response contains `index`, `size`, `totalCount`, `responseCount`, and `items`.

- totalCount is the exact number of matching resources before pagination.
- responseCount is the number of items actually returned.
- A page beyond the end returns HTTP 200 with an empty items array and unchanged totalCount.
- An empty matching collection returns HTTP 200 with both counts equal to zero.

Use the approved shared error envelope with `errorCode` and `message`.

Invalid arguments return HTTP 400. A missing bucket on a bucket-scoped request returns HTTP 404 (`BUCKET_NOT_FOUND`).

A dependency or unexpected service error returns the applicable shared error. A timeout does not return a partial successful page.

A matching event ID outside the requested details page yields an empty successful page.

An event ID with no match returns HTTP 404 EVENT_NOT_FOUND. Refer to MI05 for the event-specific rules.

Use the shared errors in MI08 and asynchronous job rules in MI07.

## 3. MI03 — Storage API

### 3.1 MG1A1 — List Buckets

#### 3.1.1 REST API Contract

```http
GET /api/v1/minio/storage/buckets?index=0&size=100
```

- Path parameters: None.
- Query parameters: index and size, using the shared contract in MI02.
- Request body: None.
- Success: HTTP 200.

Example response for the expected event-only MVP environment:

```json
{
  "index": 0,
  "size": 100,
  "totalCount": 1,
  "responseCount": 1,
  "items": [
    "stores.commerce.events"
  ]
}
```

The response contains actual bucket name strings returned through the configured S3 credentials.

Do not fabricate the expected bucket or hide additional accessible bucket names.

#### 3.1.2 Internal MinIO API

| Property | Value |
|---|---|
| S3 operation | ListBuckets |
| Bucket parameter | None |
| Returned information | Bucket names accessible to the configured credentials |
| SQL access | None |
| Event data access | None |

The native list response is not the InfraGate numeric pagination response.

#### 3.1.3 Conversion Algorithm

1. Validate index and size and check global validity.
2. Call the native ListBuckets operation.
3. Collect the complete available list of bucket names.
4. Follow native listing continuation if required by the selected client and server version.
5. Sort the names alphabetically in memory.
6. Calculate totalCount from the complete list.
7. Select the requested range using index × size.
8. Return the standard REST response with the selected names and responseCount.

Only the small list of bucket names is stored temporarily in memory.

#### 3.1.4 Assumptions and Cost

MVP expects only one event bucket. In later versions, the number of buckets should still be small.

We expect the complete bucket list to fit in a single native request in both MVP and foreseeable later versions.

This makes in-memory pagination simple and efficient for this project.

A new persistent SQL bucket catalog is unnecessary.

Adding many buckets would require reassessing this assumption, not changing the approved REST contract.

### 3.2 MG1A2 — List Datasets

#### 3.2.1 REST API Contract

```http
GET /api/v1/minio/storage/buckets/{bucket}/datasets?index=0&size=100
```

- Path parameter: bucket name.
- Query parameters: index and size, using the shared contract in MI02.
- Request body: None.
- Success: HTTP 200.

Example response:

```json
{
  "index": 0,
  "size": 100,
  "totalCount": 2,
  "responseCount": 2,
  "items": [
    "550e8400-e29b-41d4-a716-446655440000",
    "660e8400-e29b-41d4-a716-446655440000"
  ]
}
```

The response contains the distinct nonempty dataset UUID prefixes in the requested bucket.

Ignore top-level prefixes that are not valid dataset UUIDs.

Do not validate event JSON or the event object naming convention during this resource-listing operation.

#### 3.2.2 Internal MinIO API

| Property | Value |
|---|---|
| S3 operation | ListObjectsV2 |
| bucket | Selected bucket |
| prefix | Empty or omitted |
| delimiter | `/` |
| maxKeys | 1,000 |
| continuationToken | Omitted on first request; previous nextContinuationToken on later requests |
| Returned information | CommonPrefixes, optional top-level object keys, continuation information |
| SQL access | None |
| Event payload access | None |

The delimiter groups keys by their first path segment.

For example, a bucket may contain:

```text
550e8400-e29b-41d4-a716-446655440000/event-A.json
550e8400-e29b-41d4-a716-446655440000/event-B.json
660e8400-e29b-41d4-a716-446655440000/event-C.json
logs/application.log
README.txt
```

The returned common prefixes are:

```text
550e8400-e29b-41d4-a716-446655440000/
660e8400-e29b-41d4-a716-446655440000/
logs/
```

InfraGate retains the two UUID prefixes, strips their trailing slashes, and returns the dataset IDs.

The root-level object README.txt and unrelated prefix logs/ are not datasets.

#### 3.2.3 Native Pagination

ListObjectsV2 supports cursor-style pagination rather than direct numeric page access.

| Native field | Meaning |
|---|---|
| delimiter | Groups object keys into common prefixes |
| maxKeys | Maximum returned results for the native request, up to 1,000 |
| commonPrefixes | Grouped object key prefixes |
| isTruncated | Indicates that the native listing has additional results |
| nextContinuationToken | Opaque token for continuing the listing |
| keyCount | Number of returned results in the current native response, not the complete dataset count |

Each grouped prefix counts as one listing result.

Individual root-level object keys may also consume entries in the native response limit.

The native query cannot return an independent, exact total number of valid dataset prefixes.

#### 3.2.4 Conversion Algorithm

1. Validate bucket, index, and size and check global validity.
2. Call ListObjectsV2 on the selected bucket with delimiter=/ and maxKeys=1000.
3. Collect CommonPrefixes from the response.
4. Strip the trailing slash and retain valid dataset UUIDs.
5. Retain each dataset UUID once.
6. If isTruncated=true, repeat the native call using nextContinuationToken.
7. Continue until the complete listing has been retrieved.
8. Sort the distinct dataset IDs lexicographically in memory.
9. Calculate totalCount from the complete filtered list.
10. Select the requested page using index × size.
11. Return the standard REST response with the selected IDs and responseCount.

The complete prefix listing is required to calculate an exact totalCount, even for a request for the first page.

Do not stop after the first native response if it is truncated.

If a native request fails, return a REST error. Do not claim an incomplete totalCount.

#### 3.2.5 Assumptions and Cost

In MVP, we expect normally fewer than 1,000 nonempty datasets.

In the expected clean storage layout, one native request will usually be sufficient.

Even so, follow continuation tokens for any truncated response.

In later versions, we expect no more than 10,000 retained datasets in MinIO.

If the bucket contains only the expected dataset prefixes, the approximate native request counts are:

| Dataset prefixes | Requests with maxKeys=1,000 |
|---:|---:|
| 100 | 1 |
| 1,000 | 1 |
| 2,500 | 3 |
| 10,000 | 10 |

The actual number of native calls can be greater when unrelated prefixes or top-level objects share the bucket.

These are illustrative request counts, not latency guarantees.

The number of individual event objects in each dataset does not directly determine the number of returned grouped prefixes.

MinIO performs grouping internally. InfraGate does not need to enumerate every event key or read every event payload.

This design is sufficiently simple for the MVP and the expected later project scale.

### 3.3 MG1A3 — Check Dataset Emptiness

#### 3.3.1 REST API Contract

```http
GET /api/v1/minio/storage/buckets/{bucket}/datasets/{datasetId}/empty
```

- Path parameters: bucket name and datasetId (UUID).
- Query parameters: None.
- Request body: None.
- Success: HTTP 200.

Example response:

```json
{
  "bucket": "stores.commerce.events",
  "datasetId": "550e8400-e29b-41d4-a716-446655440000",
  "empty": true
}
```

An empty or nonexistent dataset in an existing bucket returns empty=true.

A dataset containing any object under the exact prefix returns empty=false.

#### 3.3.2 Internal MinIO API

| Property | Value |
|---|---|
| S3 operation | ListObjectsV2 |
| bucket | Selected bucket |
| prefix | `{datasetId}/` |
| delimiter | Omitted |
| maxKeys | 1 |
| Returned information | At most one matching object, plus listing completion information |
| SQL access | None |
| Event payload access | None |

The trailing slash is part of the exact prefix and prevents matching adjacent dataset identifiers.

The request must not group objects by a delimiter. Any object under the prefix is sufficient to prove nonemptiness.

#### 3.3.3 Conversion Algorithm

1. Validate the bucket and dataset UUID and check global validity.
2. Construct the exact prefix by appending a slash to datasetId.
3. Call ListObjectsV2 with that prefix and maxKeys=1.
4. If a matching object is returned, return empty=false.
5. If the successful listing is complete and returns no matching objects, return empty=true.

Never interpret an infrastructure error or an incomplete listing as proof of emptiness.

If the service unexpectedly returns a truncated empty response, continue the listing until emptiness or nonemptiness can be established.

A nonexistent bucket returns HTTP 404 rather than empty=true.

A malformed object or zero-byte object is still an object and makes the dataset nonempty.

#### 3.3.4 Assumptions and Cost

The algorithm is the same in MVP and later versions.

It normally requires only one native listing request, regardless of the number of events in the dataset.

It needs neither an exact object count nor a complete listing of all datasets in the bucket.

This does not guarantee constant server-side latency under every workload.

The query reports the observed source state, not a guarantee that the dataset remains empty after the response.

### 3.4 MG1A4 — Asynchronous Cleanup

#### 3.4.1 Purpose and Scope

MG1A4 removes both categories of data associated with a selected MinIO dataset:

- All objects under the dataset's exact MinIO prefix.
- All corresponding enrichment and event-index data in InfraGate PostgreSQL.

One API call submits one asynchronous Clean Job responsible for both categories.

The target dataset identity is the combination of bucket name and dataset UUID.

| Resource | Example |
|---|---|
| Bucket | `stores.commerce.events` |
| Dataset ID | `550e8400-e29b-41d4-a716-446655440000` |
| Exact object key prefix | `550e8400-e29b-41d4-a716-446655440000/` |

The trailing slash is required. It prevents matching objects outside the selected dataset prefix.

Delete every object under the selected prefix, including malformed event objects and unexpected filenames.

Do not validate JSON event content or assume that the SQL index lists every object.

The operation does not:

- Delete or recreate the bucket.
- Delete any unrelated dataset or object.
- Delete Kafka data or the Kafka adapter's SQL rows.
- Modify Tester Tasks, reports, or review flags.
- Delete Ingestor's internal registry or change its runtime settings.

An existing empty bucket or a selected dataset without objects is a valid cleanup target.

Deleting the dataset is not a separate physical directory operation. Cleanup removes the actual matching objects.

#### 3.4.2 REST API Contract

```http
DELETE /api/v1/minio/storage/buckets/{bucket}/datasets/{datasetId}/events
```

| Property | Contract |
|---|---|
| API ID | MG1A4 |
| HTTP method | DELETE |
| Path parameters | bucket (name), datasetId (UUID) |
| Query parameters | None |
| Request body | None |
| Successful admission | HTTP 202 Accepted |
| Success response body | None |
| Execution | Asynchronous Clean Job |

Example request:

```http
DELETE /api/v1/minio/storage/buckets/stores.commerce.events/datasets/550e8400-e29b-41d4-a716-446655440000/events
```

Example admission response:

```http
HTTP/1.1 202 Accepted
```

HTTP 202 confirms admission only. It does not certify MinIO deletion, SQL cleanup, or any terminal status.

The request handler performs fast local validation and admission, without waiting for the job to start or finish.

Use the shared InfraGate error response envelope for request or admission failures.

| HTTP | errorCode | Condition |
|---:|---|---|
| 400 | INVALID_REQUEST | Invalid bucket or dataset parameter |
| 409 | OPERATION_CONFLICT | Another InfraGate job occupies the global execution slot |
| 500 | INTERNAL_ERROR | Global InfraGate validity is false, or another admission failure |
| 500 | OPERATION_TIMEOUT | The synchronous REST operation exceeds its configured timeout |

Infrastructure-dependent validation occurs in the worker. A missing bucket discovered after HTTP 202 is a job failure.

The worker records its outcome when PostgreSQL remains available. It cannot change the already returned HTTP response.

#### 3.4.3 Internal MinIO API

MG1A4 uses the AWS SDK for Java v2 S3 client to communicate with MinIO.

##### 3.4.3.1 ListObjectsV2

Discover the object keys to delete directly from MinIO.

| Parameter | Value |
|---|---|
| Operation | ListObjectsV2 |
| bucket | Selected bucket |
| prefix | `{datasetId}/` |
| delimiter | Omitted |
| maxKeys | 1,000 |
| continuationToken | Omitted for each new deletion batch |

Only actual object keys are needed. Do not retrieve object bodies.

##### 3.4.3.2 DeleteObjects

Submit a batch of the exact object keys obtained from the preceding listing request.

| Parameter | Value |
|---|---|
| Operation | DeleteObjects |
| bucket | Same selected bucket |
| objects | At most 1,000 listed object keys |
| Result | Deletion outcome for requested objects |

Inspect per-object deletion failures. A successful S3 HTTP response alone is insufficient to certify successful batch deletion.

The adapter must stop the Clean Job if any object deletion fails.

The MVP assumes bucket versioning is disabled. Historical object-version removal is outside this specification.

##### 3.4.3.3 Final Emptiness Check

Reuse the native emptiness algorithm approved for MG1A3:

- Call ListObjectsV2 on the same bucket and exact dataset prefix.
- Omit the delimiter.
- Set maxKeys=1.
- Require a successful, complete listing with no matching objects.

An existing object, a failed request, or an incomplete result cannot certify an empty dataset.

The final check is internal to the Clean Job. It is separate from Tester's later independent MG1A3 request.

#### 3.4.4 Asynchronous Execution

Follow MI07: the HTTP handler admits the job; the shared worker runs it; Tester polls through MG2A2.

The status is persisted as DELETING at worker start. Observe successful completion as NOT_ENRICHED.

The two timeouts, shared execution slot, and accepted status timing window are identical to Kafka.

```mermaid
sequenceDiagram
    participant T as Tester
    participant H as InfraGate HTTP handler
    participant W as Shared worker
    participant P as PostgreSQL
    participant M as MinIO

    T->>H: MG1A4 - DELETE events
    H->>W: Admit and submit Clean Job
    H-->>T: HTTP 202 Accepted
    par Worker executes Clean Job
        W->>P: Persist DELETING
        loop Repeat first-page listing
            W->>M: ListObjectsV2, exact prefix
            M-->>W: Up to 1,000 keys
            opt Keys found
                W->>M: DeleteObjects
                M-->>W: Per-object results
            end
        end
        W->>M: Verify dataset prefix empty
        alt Verified empty
            W->>P: Delete event-index rows
            W->>P: Delete enrichment row
        else Cleanup fails
            W->>P: Record FAILED if possible
        end
    and Separate Tester polling Step
        loop Await terminal status
            T->>H: MG2A2 - GET status
            H-->>T: Current persisted status
        end
    end
    opt Cleanup completed successfully
        T->>H: MG1A3 - GET empty
        H->>M: Check exact prefix
        H-->>T: empty=true
    end
```

The diagram shows logical responsibilities. The worker can start before HTTP 202 reaches the client.

Any failure within the worker, including SQL cleanup failure, follows MI08.

#### 3.4.5 Cleanup Algorithm

##### 3.4.5.1 Execution Steps

1. Persist DELETING for the selected dataset. Create its enrichment/status row if absent.
2. Mark the existing enrichment unusable. Retain its associated SQL event-index rows.
3. Call ListObjectsV2 for the exact dataset prefix with maxKeys=1000.
4. If the complete listing returns no objects, exit the deletion loop.
5. Otherwise, call DeleteObjects with the returned object keys.
6. Inspect all deletion results. Fail immediately on any batch or per-object error.
7. Repeat from Step 3, again without a continuation token.
8. Independently verify that the selected prefix is empty, using the MG1A3 algorithm internally.
9. Delete the associated SQL event-index rows.
10. Delete the associated dataset enrichment row.
11. Release the worker slot after the job has stopped.

A successful Clean Job leaves the selected dataset with no matching MinIO objects and no remaining SQL enrichment data.

A missing enrichment row for an existing bucket and dataset is represented by NOT_ENRICHED.

The DELETING status must be persisted before deleting source objects. It renders the previous enrichment unusable.

##### 3.4.5.2 Why Repeat the First Page?

During cleanup, the list of remaining objects changes after every successful deletion batch.

Therefore, always request the first page of the remaining object keys under the exact prefix.

This avoids relying on continuation tokens from a listing whose source data is being deleted.

It also avoids an initial complete enumeration or keeping every dataset key in memory.

The algorithm needs to retain only a bounded batch of object keys at any one time.

##### 3.4.5.3 Example

Assume the selected dataset contains 2,350 objects.

| Iteration | Objects listed | Objects deleted | Objects remaining |
|---:|---:|---:|---:|
| 1 | 1,000 | 1,000 | 1,350 |
| 2 | 1,000 | 1,000 | 350 |
| 3 | 350 | 350 | 0 |
| 4 | 0 | 0 | 0 |

This example requires three deletion calls and four listing calls, followed by final emptiness verification.

Actual request counts can vary with the returned batch sizes and observed source state.

No permanent deletion schedule or extra SQL table is required for this algorithm.

#### 3.4.6 SQL Data Cleanup

The same MG1A4 Clean Job must delete the dataset's MinIO objects and its associated InfraGate SQL data.

Follow the Kafka cleanup ordering:

1. Mark the enrichment DELETING.
2. Complete source deletion and verify the source is empty.
3. Remove the dependent event-index rows.
4. Remove the dataset enrichment/status row.

The parent enrichment row remains present while MinIO cleanup is running.

On successful cleanup, remove both the associated child rows and their parent row.

Related SQL deletion operations may use a transaction to maintain relational consistency.

The final tables are minio_dataset_enrichment and minio_event_index, defined in MI06.

Delete child minio_event_index rows using the selected parent UUID, then delete the parent row.


#### 3.4.7 Failure Handling and Recovery

##### 3.4.7.1 Partial Failures

| Failure | Required outcome |
|---|---|
| MinIO listing fails | Stop; record FAILED if possible; retain SQL data |
| Individual object deletion fails | Stop; record FAILED if possible; retain SQL data |
| Final emptiness verification fails | Stop; record FAILED if possible; retain SQL data |
| Job timeout | Stop; record FAILED if possible; retain remaining evidence |
| SQL cleanup fails | Preserve remaining SQL data; record FAILED if possible |
| Reliable failure outcome cannot be persisted | Set global valid=false |

Previously deleted MinIO objects are not restored. Do not claim that cleanup was atomic across MinIO and PostgreSQL.

The entire selected dataset must be verified empty before deleting its SQL index.

A failed or interrupted cleanup cannot expose the old index as usable.

Retain remaining SQL data for human investigation. Do not automatically retry the job.

An explicit later Clean Job can remove remaining objects and SQL data after investigation while InfraGate remains valid.

If InfraGate becomes globally invalid, operational APIs and new jobs are rejected.

General diagnostic APIs remain accessible. Only a successful manual restart restores global validity in MVP.

##### 3.4.7.2 Interrupted Cleanup

If InfraGate stops while the worker has persisted DELETING, the associated row records the interrupted operation.

On startup, follow the Kafka-style reconciliation policy: mark interrupted cleanup FAILED and retain remaining data.

Do not automatically continue or resume the cleanup.

The user may investigate and initiate an explicit new cleanup after a successful restart where required.

Use the SQL schema in MI06 and the shared startup rules in MI08.

#### 3.4.8 Tester Integration

Tester must establish that Generator and Ingestor are quiescent before submitting cleanup.

Disable new publication and consumption, and wait for any active event operations to finish.

Use three separate TaskSteps:

| Order | API | Purpose | Required result |
|---:|---|---|---|
| 1 | MG1A4 | Submit MinIO Clean Job | HTTP 202 Accepted |
| 2 | MG2A2 | Poll operation status | NOT_ENRICHED |
| 3 | MG1A3 | Independently verify dataset emptiness | empty=true |

Record the attempted cleanup before submitting MG1A4.

The polling Step performs one REST query per invocation, following Tester's existing delayed-repeat policy.

DELETING means cleanup is active. FAILED or a query error causes the relevant Test Step to fail.

Apply the existing Tester polling limits and failure policies. Do not introduce a blocking wait inside the submitting Step.

NOT_ENRICHED alone is not proof of emptiness. MG1A3 must independently inspect the actual MinIO source.

As in Kafka, the previous status may briefly remain visible before the worker begins.

A Tester timeout does not cancel an admitted InfraGate job.

The existing Teardown safety check must account for attempted MinIO Clean Jobs, including lost admission responses.

The corresponding Tester Steps are 15, 16, and 17. The full plan is in MI09.

## 4. MI04 — Enrichment API

### 4.1 Purpose and Scope

The Enrichment API provides an asynchronous mechanism for building an index of the original event IDs in one MinIO dataset.

The SQL index supports numeric, zero-based event pagination without exposing MinIO continuation tokens to Tester.

The original event payloads remain in MinIO.

Enumerate object keys and extract event IDs without downloading event payloads during enrichment (Option A).

This differs from Kafka enrichment, which reads each Kafka record's payload to obtain its original event ID.

MinIO already exposes the event UUID in the deterministic object key.

| Property | Convention |
|---|---|
| Dataset scope | Bucket name and dataset UUID |
| Dataset prefix | `{datasetId}/` |
| Event object key | `{datasetId}/{eventId}.json` |
| Indexed event identity | Original event UUID derived from the object key |
| Object data source | MinIO |
| Index persistence | Shared InfraGate PostgreSQL |

The enrichment does not perform business event validation, compare a dataset with a Scenario, or determine whether a Test passes.

The index represents the actual selected dataset, irrespective of which Test or Generator Scenario owns it.

### 4.2 REST API Contracts

#### 4.2.1 API Summary

| API ID | HTTP method | Path | Success |
|---|---|---|---:|
| MG2A1 | POST | `/api/v1/minio/enrichment/buckets/{bucket}/datasets/{datasetId}/prepare` | 202 |
| MG2A2 | GET | `/api/v1/minio/enrichment/buckets/{bucket}/datasets/{datasetId}/status` | 200 |

The paths are relative to the InfraGate microservice base URL.

Application-level paths do not contain a deployment-specific `/infragate` prefix.

The API IDs are permanent documentation identifiers.

Both endpoints require the shared global InfraGate validity flag to be true.

#### 4.2.2 MG2A1 — Submit Build Job

```http
POST /api/v1/minio/enrichment/buckets/{bucket}/datasets/{datasetId}/prepare
```

| Property | Contract |
|---|---|
| Path parameters | bucket (name), datasetId (UUID) |
| Query parameters | None |
| Request body | None |
| Success | HTTP 202 Accepted |
| Success response body | None |
| Execution | Asynchronous Build Job |

Example request:

```http
POST /api/v1/minio/enrichment/buckets/stores.commerce.events/datasets/550e8400-e29b-41d4-a716-446655440000/prepare
```

Example successful admission:

```http
HTTP/1.1 202 Accepted
```

HTTP 202 confirms only that the job was admitted.

The request handler does not wait for the job to start or finish.

Every successfully admitted Build Job constructs a new index, including an explicit rebuild of a previously READY or FAILED enrichment.

The Build Job uses the shared executor and concurrency rules.

#### 4.2.3 MG2A2 — Retrieve Enrichment Status

```http
GET /api/v1/minio/enrichment/buckets/{bucket}/datasets/{datasetId}/status
```

| Property | Contract |
|---|---|
| Path parameters | bucket (name), datasetId (UUID) |
| Query parameters | None |
| Request body | None |
| Success | HTTP 200 |
| Execution | Synchronous query |

Example READY response:

```json
{
  "bucket": "stores.commerce.events",
  "datasetId": "550e8400-e29b-41d4-a716-446655440000",
  "status": "READY",
  "totalCount": 1000,
  "message": "Enrichment completed successfully."
}
```

Example ENRICHING response:

```json
{
  "bucket": "stores.commerce.events",
  "datasetId": "550e8400-e29b-41d4-a716-446655440000",
  "status": "ENRICHING",
  "totalCount": null,
  "message": "Enrichment started."
}
```

Example FAILED response:

```json
{
  "bucket": "stores.commerce.events",
  "datasetId": "550e8400-e29b-41d4-a716-446655440000",
  "status": "FAILED",
  "totalCount": null,
  "message": "Invalid event object key."
}
```

Example existing bucket without a current enrichment row:

```json
{
  "bucket": "stores.commerce.events",
  "datasetId": "550e8400-e29b-41d4-a716-446655440000",
  "status": "NOT_ENRICHED",
  "totalCount": null
}
```

The status response identifies the selected bucket and dataset.

The message is optional and contains a short human-readable diagnostic.

Do not expose a raw stack trace or sensitive internal details.

The query reads persisted enrichment data. It does not enumerate the dataset objects or wait for a worker.

If the selected bucket exists but there is no enrichment row, return NOT_ENRICHED.

A successful status query of a failed job returns HTTP 200 with status FAILED.

A failed status query returns the applicable shared REST error, not an invented job outcome.

A nonexistent bucket is a resource-not-found condition. It is not an empty dataset in an existing bucket.

### 4.3 Enrichment Status

Both MinIO and Kafka use the same approved enrichment status enum.

| Status | isEnable | totalCount | Meaning |
|---|---|---|---|
| NOT_ENRICHED | false | null | No current usable index |
| ENRICHING | false | null | Build Job in progress |
| READY | true | Exact count | Complete usable event index |
| DELETING | false | null | Clean Job in progress |
| FAILED | false | null | Job failed, was interrupted, or index became invalid |

The enum has an immutable Boolean attribute named isEnable.

Only READY has isEnable=true in the MVP.

Event retrieval requires both global valid=true and an enabled enrichment status.

The isEnable attribute is internal. It is not an additional status-response field or SQL Boolean column.

TotalCount is the exact number of indexed event objects when the current index is enabled.

It is zero for a successfully enriched empty dataset and null when the enrichment is disabled.

#### 4.3.1 Status Lifecycle

```mermaid
stateDiagram-v2
    [*] --> NOT_ENRICHED
    NOT_ENRICHED --> ENRICHING: Build starts
    READY --> ENRICHING: Explicit rebuild starts
    FAILED --> ENRICHING: Explicit Build starts
    ENRICHING --> READY: Complete index committed
    ENRICHING --> FAILED: Failure or interruption
    READY --> FAILED: Detected inconsistency
    NOT_ENRICHED --> DELETING: Clean starts
    READY --> DELETING: Clean starts
    FAILED --> DELETING: Explicit Clean starts
    DELETING --> NOT_ENRICHED: Cleanup succeeds
    DELETING --> FAILED: Failure or interruption
```

The worker persists the running status when it starts.

NOT_ENRICHED can be derived from the absence of an enrichment row after successful cleanup.

The approved SQL representation is defined in MI06.

### 4.4 Asynchronous Execution

Use the common execution and timeout rules in MI07.

The worker persists ENRICHING at start, then builds a replacement index. The submitting REST call returns immediately.

```mermaid
sequenceDiagram
    participant T as Tester
    participant H as InfraGate HTTP handler
    participant W as Shared worker
    participant M as MinIO
    participant P as PostgreSQL

    T->>H: MG2A1 - POST prepare
    H->>W: Admit and submit Build Job
    H-->>T: HTTP 202 Accepted
    par Build Job
        W->>P: Persist ENRICHING; invalidate previous index
        loop Native listing pages
            W->>M: ListObjectsV2 for exact dataset prefix
            M-->>W: Object keys and continuation information
            W->>W: Validate key format; extract event UUIDs
            W->>P: Insert event index rows in batches
        end
        alt Complete and consistent index
            W->>P: Commit READY and exact total count
        else Malformed key or other failure
            W->>P: Record FAILED if possible
        end
    and Separate Tester polling Step
        loop Await terminal result
            T->>H: MG2A2 - GET status
            H-->>T: Current persisted status
        end
    end
```

The diagram shows logical responsibilities. It does not guarantee when the HTTP response reaches Tester relative to worker execution.

### 4.5 Build Job Algorithm

#### 4.5.1 Internal MinIO API

Use the AWS SDK for Java v2 S3 client to enumerate the selected dataset.

| Property | Value |
|---|---|
| S3 operation | ListObjectsV2 |
| bucket | Selected bucket |
| prefix | Exact dataset UUID followed by a slash |
| delimiter | Omitted |
| maxKeys | 1,000 |
| continuationToken | Omitted initially; use the returned nextContinuationToken for later pages |
| Event payload retrieval | None |

For enrichment, follow continuation tokens until the complete listing has been traversed.

Unlike the Clean Job, the Build Job does not delete objects during traversal.

Never call GetObject merely to extract an event ID during the Build Job.

#### 4.5.2 Execution Steps

1. Create or update the selected dataset's enrichment record with status ENRICHING.
2. Invalidate and replace the previous index as part of the rebuild.
3. Clear its prior count and successful-enrichment outcome until the new Build completes.
4. Enumerate objects under the selected exact dataset prefix through ListObjectsV2.
5. Validate every returned object key according to the approved key convention.
6. Extract its original event UUID from the filename.
7. Assign a continuous zero-based position in lexicographic key order and insert an index entry for each valid object.
8. Continue native listing pages until the listing completes.
9. Verify that the SQL index has been completely constructed.
10. Commit READY, the exact indexed count, and the final status metadata.
11. Release the global worker slot after the job has stopped.

Use bounded listing and SQL write batches. Do not collect complete original event payloads.

Stop immediately when an object key is invalid or any other operation fails.

Record FAILED with a diagnostic if PostgreSQL remains usable.

Retain committed partial index rows for investigation.

A subsequent explicit rebuild may replace previously retained rows.

#### 4.5.3 Empty Dataset

An empty dataset within an existing bucket is a valid Build Job target.

If the complete listing returns no objects under the prefix:

- Insert no event-index rows.
- Persist status READY.
- Set totalCount=0.

Do not confuse an existing bucket without objects under the selected prefix with a missing bucket or failed S3 request.

### 4.6 Key Validation

Each indexed key must follow the approved event-storage convention:

```text
{datasetId}/{eventId}.json
```

Example:

```text
550e8400-e29b-41d4-a716-446655440000/a7f00000-0000-4000-8000-000000000001.json
```

The worker verifies that:

- The key belongs to the selected exact dataset prefix.
- The remaining filename matches the required event-UUID JSON naming convention.
- The original event UUID is valid.

An unrelated filename, nested object key, folder-marker object, or invalid event UUID under the selected prefix is not a valid event key.

The first invalid key fails enrichment immediately. Do not silently skip it and mark a partial collection READY.

MVP fails fast: stop at the first invalid key, rather than continuing to build a partial index.

The Build Job does not download, parse, inspect, or validate event JSON content.

The index therefore certifies that the listed object keys were indexed, not that every stored payload is valid.

Payload parsing and UUID consistency checks belong to the later event-details retrieval operation.

The approved Event API response contract and validation details are in MI05.

### 4.7 SQL Enrichment Data

The Build Job writes one parent minio_dataset_enrichment row and associated minio_event_index rows.

The approved SQL model and index construction are in MI06. Store no original event payloads or Ingestor timestamps in SQL.

Use lexicographic object-key order during listing. See MI05 for the approved event-ordering decision.

Mark READY with the exact count only when the complete index is constructed.

An index is usable only while its status has isEnable=true and the shared service valid flag is true.

MG1A4 cleans the MinIO objects as well as the corresponding index and enrichment rows.

### 4.8 Failure Handling and Consistency

Use the approved shared InfraGate REST error codes and envelope.

Fast admission rejects invalid request syntax, global invalidity, or a conflicting active job.

An infrastructure failure discovered after HTTP 202 is represented by the persisted job outcome rather than a changed HTTP response.

| Condition | Required behavior |
|---|---|
| Invalid object key | Stop immediately and record FAILED |
| MinIO listing failure | Stop and record FAILED |
| Missing bucket discovered by worker | Treat as job failure |
| SQL index-write failure | Stop and preserve committed partial rows |
| Job timeout | Stop and record FAILED if possible |
| Failure state cannot be reliably persisted | Set shared global valid=false |
| Interrupted Build on restart | Reconcile to FAILED; preserve remaining data |

An ordinary failed job does not invalidate the entire microservice if a reliable failure outcome can be recorded.

An invalid InfraGate stays running for investigation. It rejects operational requests and new jobs.

Only a successful manual restart restores global validity in MVP.

Do not automatically retry or resume interrupted Build Jobs.

#### 4.8.1 Source Stability

Tester ensures that the selected dataset remains stable during enrichment and subsequent validation.

A sequence of native S3 listing calls is not a transactional dataset snapshot.

A key-only index cannot prove that objects have valid JSON content or have not been overwritten.

InfraGate only detects inconsistencies observable through its own operations.

No continuous monitoring, complete payload scan, or transactional cross-system snapshot is required.

A detected inconsistency fails the corresponding operation and makes an affected index unusable.

### 4.9 Tester Integration

Tester establishes that Generator and Ingestor have completed relevant event operations before submitting enrichment.

Use two separate TaskSteps:

| Order | API | Required behavior |
|---:|---|---|
| 1 | MG2A1 | Submit Build Job and require HTTP 202 Accepted |
| 2 | MG2A2 | Poll status until READY or failure |

Record the attempted Build Job before sending the request.

Each polling invocation performs one synchronous status query.

While ENRICHING, use the existing delayed-repeat mechanism in Tester.

READY is the successful Build result. FAILED, a query error, or exhausted polling limits fails the relevant Test Step.

Do not block the submitting TaskStep waiting for the job.

The existing accepted status timing window applies. Do not add a new coordination system for MVP.

If the Test attempted a Build Job, its Teardown safety check must account for possibly ongoing remote execution.

Tester owns all expected-event assertions and the eventual Test result.

### 4.10 MVP and Future Assumptions

| Topic | MVP | Later versions |
|---|---|---|
| Dataset source | Stable selected MinIO dataset | Same assumption unless requirements change |
| Event enumeration | List all matching object keys | May optimize enumeration if needed |
| Payload retrieval during Build | None | Only reconsider if required |
| SQL index | All valid event IDs | Alternative indexing strategies may be considered |
| Job concurrency | One shared global worker | May support controlled parallel execution |
| Failure policy | Stop at first error | More advanced handling may be introduced |
| Recovery | Manual; no automatic resume | Resumable or automatic recovery may be considered |

Key-only enumeration minimizes storage network traffic and keeps the MVP Build Job simple.

It still needs to enumerate every matching object key to create a complete index and exact count.

The number of native listing calls depends on the dataset's event count and the returned page sizes.

Do not confuse this event-key enumeration with the Storage API's grouped dataset-prefix listing.

## 5. MI05 — Event API

Both MinIO Event APIs use the same normalized response and pagination standards as Kafka.

Use the shared validity gate and require usable enrichment.

### 5.1 Approved REST Map

| API ID | HTTP method | Path | Success |
|---|---|---|---:|
| MG3A1 | GET | `/api/v1/minio/event/summary/buckets/{bucket}/datasets/{datasetId}/events` | 200 |
| MG3A2 | GET | `/api/v1/minio/event/details/buckets/{bucket}/datasets/{datasetId}/events/{eventId}` | 200 |

Paths are relative to the InfraGate service base URL.

Neither API accepts a request body or a dataset filter other than its selected bucket and dataset path.

### 5.2 Pagination Standard

| Parameter | MG3A1 default | MG3A2 default | Constraint |
|---|---:|---:|---|
| index | 0 | 0 | Nonnegative zero-based page index |
| size | 100 | 10 | Integer from 1 to 1,000 |

Both APIs return exactly `index`, `size`, `totalCount`, `responseCount`, and `items`.

TotalCount is the complete number of matches before pagination.

ResponseCount must equal the length of the items array.

A valid page beyond the last match returns HTTP 200 with an empty items array and unchanged totalCount.

A missing event UUID in the details collection returns HTTP 404 EVENT_NOT_FOUND, not an empty successful response.

Validate pagination bounds and safe arithmetic.

### 5.3 MG3A1 — Event Summaries

Example request:

```http
GET /api/v1/minio/event/summary/buckets/stores.commerce.events/datasets/550e8400-e29b-41d4-a716-446655440000/events?index=0&size=100
```

Example response for a dataset containing two indexed events:

```json
{
  "index": 0,
  "size": 100,
  "totalCount": 2,
  "responseCount": 2,
  "items": [
    "a7f00000-0000-4000-8000-000000000001",
    "a7f00000-0000-4000-8000-000000000002"
  ]
}
```

Retrieve the ordered original event UUID strings exclusively from PostgreSQL.

Use an indexed position range, not SQL OFFSET, for summary-page retrieval.

No MinIO listing, GetObject, or repeated dataset scan is required for MG3A1.

A READY enrichment with zero indexed events returns totalCount=0 and an empty items array.

### 5.4 MG3A2 — Event Details

Example request:

```http
GET /api/v1/minio/event/details/buckets/stores.commerce.events/datasets/550e8400-e29b-41d4-a716-446655440000/events/a7f00000-0000-4000-8000-000000000001?index=0&size=10
```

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
        "bucket": "stores.commerce.events",
        "objectKey": "550e8400-e29b-41d4-a716-446655440000/a7f00000-0000-4000-8000-000000000001.json",
        "ingestedAt": "2026-09-20T18:42:10.100Z",
        "storedAt": "2026-09-20T18:42:10.150Z"
      }
    }
  ]
}
```

The example payload is shortened. The actual API returns the complete original Generator event.

MinIO normally has at most one current object for a selected event UUID within a dataset.

Retain the paginated details format even though the matching count is at most one.

A valid event UUID with no SQL match returns 404 EVENT_NOT_FOUND.

If the UUID matches but the requested page is outside the matching collection, return HTTP 200 with totalCount=1 and no items.

Retrieve no object for an empty details page.

### 5.5 Data Mapping

Ingestor stores the original Generator event inside its MinIO JSON envelope:

```json
{
  "event": {
    "eventId": "a7f00000-0000-4000-8000-000000000001",
    "datasetId": "550e8400-e29b-41d4-a716-446655440000",
    "eventSequence": 1
  },
  "metadata": {
    "ingestedAt": "2026-09-20T18:42:10.100Z",
    "storedAt": "2026-09-20T18:42:10.150Z"
  }
}
```

This illustrative envelope abbreviates the event payload.

The normalized event details item has exactly four top-level properties:

| Property | Source |
|---|---|
| eventId | Stored object's event.eventId |
| datasetId | Stored object's event.datasetId |
| payload | Complete original event object |
| metadata | Adapter-specific metadata |

MinIO metadata contains exactly these four fields:

| Field | Source |
|---|---|
| bucket | Actual selected bucket name |
| objectKey | Object key used to retrieve the stored event |
| ingestedAt | Ingestor envelope metadata |
| storedAt | Ingestor envelope metadata |

Place these fields directly inside metadata, without an additional minio wrapper.

Do not modify the original Generator event or inject the Ingestor metadata into it.

### 5.6 Retrieval Algorithm and Validation

1. Validate the request and locate the current usable dataset enrichment.
2. Find matching event UUIDs in its SQL index and apply details pagination.
3. Reconstruct the canonical MinIO key from the selected dataset and event UUIDs.
4. Retrieve the selected object using the native GetObject API.
5. Parse the stored JSON envelope and its original event object.
6. Validate the required event and dataset UUIDs against the expected identifiers.
7. Validate the required Ingestor timestamps.
8. Construct the normalized response object.

A malformed envelope, missing indexed object, mismatched UUID, or invalid required metadata fails the request.

The affected enrichment becomes unusable and is marked FAILED when the outcome can be persisted.

Do not return a partial successful response or silently skip the malformed event.

For a confirmed stale or invalid enrichment, reuse HTTP 409 ENRICHMENT_NOT_READY.

The exact failure-handling contract is summarized in MI08.

### 5.7 MinIO Event Ordering — Approved Option A

The approved MVP index order is lexicographic object-key order, not logical eventSequence order.

Generator generates random UUIDv4 values once while initializing its data.

Their lexical order need not correspond to their publication sequence.

Illustrative events:

| Logical eventSequence | Event UUID (abbreviated) |
|---:|---|
| 1 | 7700... |
| 2 | 1100... |
| 3 | aa00... |

The object-key index therefore has this ordering:

| position | event UUID | Logical sequence for illustration only |
|---:|---|---:|
| 0 | 1100... | 2 |
| 1 | 7700... | 1 |
| 2 | aa00... | 3 |

The logical sequence column above is not stored in InfraGate PostgreSQL.

Tester retrieves event details, sorts by eventSequence, and compares the resulting series to the Generator's expected logical series.

```mermaid
flowchart TD
    G["Generator logical sequence: 1, 2, 3"]
    M["MinIO object-key order: 2, 1, 3"]
    P["InfraGate indexed positions: 2, 1, 3"]
    T["Tester retrieves original event payloads"]
    S["Tester sorts by eventSequence: 1, 2, 3"]
    V["Compare actual and expected series"]
    G --> M --> P --> T --> S --> V
    G -.->|Expected events| V
```

This verifies the expected logical sequence fields and complete event collection.

It does not establish the chronological order of Ingestor's actual writes.

The alternative ordering was considered but deferred:

| Property | Option A — approved MVP | Option B — possible future version |
|---|---|---|
| InfraGate ordering | Object key | eventSequence |
| Download payloads during Build | No | Yes |
| Store eventSequence in SQL | No | Yes |
| Logical ordering responsibility | Tester | InfraGate |
| Build cost and complexity | Lower | Higher |

Use Option A because it preserves key-only enrichment and the separation of infrastructure concerns from Test logic.

Later versions may adopt Option B, but no implementation is required now.

### 5.8 Event Payload Retrieval

Native S3 GetObject retrieves one object at a time.

There is no standard S3 multi-object GetObjects operation analogous to DeleteObjects.

For 100 distinct summary IDs, Tester uses one summary REST request and 100 details REST requests.

InfraGate performs 100 native GetObject calls for those 100 objects.

```mermaid
sequenceDiagram
    participant T as Tester
    participant F as InfraGate
    participant P as PostgreSQL
    participant M as MinIO
    T->>F: MG3A1 - Request 100 event IDs
    F->>P: Read indexed position range
    P-->>F: Ordered UUIDs
    F-->>T: Summary page
    loop Each event UUID
        T->>F: MG3A2 - Request event details
        F->>P: Find matching event UUID
        F->>M: GetObject
        M-->>F: Stored JSON object
        F-->>T: Normalized event details
    end
```

The first Test uses existing repeated per-event TaskSteps, one REST operation per invocation.

No batch retrieval or parallel object retrieval is required in MVP.

| Approach | Tester detail requests | Native GetObject requests |
|---|---:|---:|
| Approved MVP individual retrieval | 100 | 100 |
| Potential future batch retrieval | 1 | 100 |

A future batch API could reduce Tester-to-InfraGate communication overhead.

Controlled concurrent reads could reduce waiting time, without changing the native one-object-per-request behavior.

## 6. MI06 — SQL Persistence

### 6.1 Approved SQL Data Model

The following two tables and three unique constraints define the MinIO adapter persistence contract.

The shared InfraGate PostgreSQL database contains distinct Kafka and MinIO tables.

Use randomly generated UUIDv4 primary keys named id for each table.

#### 6.1.1 minio_dataset_enrichment

| Column | SQL type | Constraints and meaning |
|---|---|---|
| id | UUID | Primary key; randomly generated |
| bucket_name | TEXT | NOT NULL; MinIO bucket |
| dataset_id | UUID | NOT NULL; original dataset UUID |
| status | VARCHAR | NOT NULL; approved enrichment status |
| total_count | BIGINT | Nullable; exact indexed count when READY |
| message | TEXT | Nullable; short status or failure diagnostic |
| updated_at | TIMESTAMPTZ | NOT NULL; latest update |
| enriched_at | TIMESTAMPTZ | Nullable; successful enrichment time |

Enforce UNIQUE (bucket_name, dataset_id).

One row represents the current enrichment for one selected bucket and dataset pair.

NOT_ENRICHED can be derived from the absence of an enrichment row.

The enabled status controls usability, without a redundant SQL enable flag.

#### 6.1.2 minio_event_index

| Column | SQL type | Constraints and meaning |
|---|---|---|
| id | UUID | Primary key; randomly generated |
| dataset_enrichment_id | UUID | NOT NULL; FK to minio_dataset_enrichment.id |
| position | BIGINT | NOT NULL; continuous zero-based indexed position |
| event_id | UUID | NOT NULL; original event UUID |

Approved unique constraints:

```sql
UNIQUE (dataset_enrichment_id, position)
UNIQUE (dataset_enrichment_id, event_id)
```

The first supports numeric ordered pagination. The second supports indexed event-ID lookup.

The original event_id is not globally unique across the table.

In contrast to Kafka, a deterministic MinIO key identifies at most one current event object within a dataset.

#### 6.1.3 Entity Relationship Diagram

```mermaid
erDiagram
    minio_dataset_enrichment ||--o{ minio_event_index : contains

    minio_dataset_enrichment {
        UUID id PK
        TEXT bucket_name
        UUID dataset_id
        VARCHAR status
        BIGINT total_count
        TEXT message
        TIMESTAMPTZ updated_at
        TIMESTAMPTZ enriched_at
    }

    minio_event_index {
        UUID id PK
        UUID dataset_enrichment_id FK
        BIGINT position
        UUID event_id
    }
```

Both adapters use the same general parent-child data pattern, with adapter-specific locators.

#### 6.1.4 Single Source of Truth

Do not repeat bucket_name or dataset_id in minio_event_index.

Do not store object_key as another SQL column.

Reconstruct the object key from the dataset and event UUIDs:

```text
{datasetId}/{eventId}.json
```

This avoids redundant data and preserves a single source of truth.

The Build Job must accept only the canonical event-key representation that can be reconstructed from the stored UUIDs.

In practice, the deterministic key uses the canonical UUID string representation in the existing Generator and Ingestor contract.

If a key with a different representation cannot be reconstructed exactly, fail key validation rather than silently normalizing a source locator.

Do not store event payloads, eventSequence, Ingestor timestamps, or other original event metadata in PostgreSQL.

#### 6.1.5 Rebuild and Cleanup

At Build start, persist ENRICHING and invalidate/remove the old index before inserting replacement rows.

Insert new index entries in batches.

Persist READY, exact count, and completion metadata only after successful complete construction.

A failed Build retains its committed partial rows.

MG1A4 deletes the selected MinIO objects and the associated SQL data through the same Clean Job.

Cleanup order:

1. Persist DELETING, creating a parent row if absent.
2. Delete matching MinIO objects.
3. Verify the exact prefix is empty.
4. Delete associated minio_event_index rows.
5. Delete the minio_dataset_enrichment row.

Remove the child rows before the parent; related SQL deletions can use one transaction.

A successful cleanup leaves no current enrichment row and reports NOT_ENRICHED for the existing bucket.

### 6.2 SQL Index and Pagination

#### 6.2.1 Building the Index in Linear Source Processing

The MVP uses Option A: read only the original event UUID from each object key during enrichment.

Use ListObjectsV2 with the exact prefix, no delimiter, and a maximum of 1,000 keys per native request.

Unlike Clean Job deletion, Build Job enumeration follows continuation tokens through all native pages.

No GetObject request is needed during Build.

As keys are enumerated in lexicographic order:

1. Validate each canonical event object key.
2. Extract its original event UUID.
3. Assign the next continuous position starting at zero.
4. Batch-insert the index rows into PostgreSQL.
5. Continue until the complete listing has been retrieved.

A malformed key fails the entire Build Job immediately.

An empty dataset in an existing bucket can be enriched to READY with totalCount=0.

For N matching event objects:

| Measure | Cost or quantity |
|---|---|
| Object keys processed | N |
| Native listing calls when all pages are full | Approximately ceil(N / 1,000), at least one call |
| Original event payloads downloaded | 0 |
| SQL event-index rows inserted | N |
| Temporary listing memory | Bounded page/batch |
| Index storage | O(N) |

Source enumeration and per-object processing are linear O(N).

SQL B-tree index maintenance introduces additional database work.

Do not claim strictly linear wall-clock execution or constant-time SQL writes.

#### 6.2.2 Efficient Random-Access Pagination

The SQL position allows InfraGate to calculate the requested position range directly.

For a dataset with 1,000,000 indexed events, request:

```http
GET .../events?index=5000&size=100
```

Calculate:

```text
startPosition = index * size = 500000
endPosition = startPosition + size = 500100
```

Use the approved unique index on (dataset_enrichment_id, position).

```sql
SELECT event_id
FROM minio_event_index
WHERE dataset_enrichment_id = :enrichmentId
  AND position >= :startPosition
  AND position < :endPosition
ORDER BY position;
```

The end position is exclusive.

This query selects positions 500000 through 500099 without scanning or skipping all preceding positions.

Validate page arithmetic bounds.

Read the READY status, exact total_count, and page in a consistent SQL observation.

#### 6.2.3 Complexity Comparison

| Pagination method | Random numeric page access | Approximate cost |
|---|---|---|
| Native MinIO continuation token | No direct numeric access | Traverse preceding pages without a suitable cursor |
| SQL LIMIT plus OFFSET | Supported | O(offset + K) |
| Indexed position range | Supported | Approximately O(log N + K) |

N represents indexed records and K represents the requested page size; B-tree cost also depends on the actual combined index size.

Real execution time depends on the query plan, storage, and caching.

The position index is not a constant-time data structure. It avoids linear work proportional to the requested page index.

Use indexed position ranges for event-summary pages, rather than SQL OFFSET.

This also applies to unfiltered Kafka event-summary pages with their continuous SQL positions.

Do not blindly apply a global position range to a filtered Kafka event-ID details collection.

Filtered Kafka duplicate matches have their own logical matching-result order and pagination scope.

#### 6.2.4 Direct Event UUID Lookup

The MinIO unique (dataset_enrichment_id, event_id) index provides direct lookup within one enrichment.

It does not require the position column for lookup by original event UUID.

Details pagination for MinIO is simple because at most one object matches.

The reconstructed object key is used for the actual native GetObject request.

## 7. MI07 — Job Execution

### 7.1 Asynchronous Execution

Both adapters use the same execution standards and patterns.

Use shared Java classes where practical, rather than duplicating generic executor, validity, DTO, and error-handling logic.

This is a design requirement to reuse common logic, not a prescribed Java class hierarchy.

The adapters retain independent MinIO and Kafka clients and SQL repositories.

| Property | Approved shared behavior |
|---|---|
| Global worker | One reusable single-thread worker |
| Concurrent jobs | Maximum one across both adapters |
| Job types | Build and Clean |
| REST admission | Fast, nonblocking with respect to execution |
| Admission success | HTTP 202, no response body |
| REST operation timeout | 20 seconds |
| Build and Clean timeout | Same configurable 300 seconds |
| Active status | Persisted by worker at job start |
| Completion observation | Separate synchronous status polling |
| Job recovery | Manual, no automatic resume |

Reject conflicting admission with HTTP 409 OPERATION_CONFLICT.

Do not queue additional accepted jobs or introduce a separate admission status overlay in MVP.

The previous persisted status may briefly be visible after HTTP 202 and before the worker starts.

That accepted timing limitation applies to both Build and Clean Jobs.

The admitted job is independent of its caller's HTTP request.

An HTTP timeout, disconnect, or Test failure does not cancel admitted background work.

Release the global execution slot only when the worker has actually stopped.

#### 7.1.1 Job Comparison

| Operation | Build | Clean |
|---|---|---|
| Initial persisted status | ENRICHING | DELETING |
| MinIO behavior | Enumerate keys using continuation tokens | Repeated first-page listing and batch deletion |
| SQL behavior | Construct event index | Remove child rows and parent |
| Successful final status | READY | NOT_ENRICHED |
| Failed final status | FAILED | FAILED |

The shared status enum is NOT_ENRICHED, ENRICHING, READY, DELETING, and FAILED.

Only READY has isEnable=true. Global validity remains independent of enrichment status.

The REST handler performs fast synchronous admission. It does not wait for the worker to start or complete.

The worker starts its job timeout upon execution and owns all infrastructure-dependent operations.

No job UUID, cancellation API, per-adapter queue, or new status overlay is required in MVP.

See the Clean Job and Build Job sequence diagrams in MI03 and MI04.

## 8. MI08 — Failure Handling

### 8.1 Shared REST Errors

| HTTP | errorCode | Condition |
|---:|---|---|
| 400 | INVALID_REQUEST | Invalid request, path UUID, bucket input, or pagination |
| 404 | BUCKET_NOT_FOUND | Missing selected bucket observed by an applicable synchronous query |
| 404 | EVENT_NOT_FOUND | No matching indexed event UUID |
| 409 | ENRICHMENT_NOT_READY | Absent, disabled, or observably invalid enrichment |
| 409 | OPERATION_CONFLICT | Another job is active |
| 500 | INTERNAL_ERROR | Unexpected service/infrastructure failure or global invalidity |
| 500 | OPERATION_TIMEOUT | Synchronous operation exceeds its configured timeout |

Use the same error response shape as Kafka:

```json
{
  "errorCode": "ENRICHMENT_NOT_READY",
  "message": "Dataset enrichment is not ready."
}
```

No separate 503 or 504 error categories are required in MVP.

Do not expose raw stack traces, credentials, or complete event payloads in error responses.

A failed asynchronous job is reported as FAILED through a successful status query.

A successful status query of a FAILED job returns HTTP 200.

The original HTTP 202 response cannot be changed after admission.

### 8.2 Fail Fast and Cheap

| Condition | Required handling |
|---|---|
| Invalid object key during Build | Stop immediately and record FAILED |
| Failed native listing | Stop job, preserve partial SQL data, record FAILED |
| Individual object deletion failure | Stop Clean Job and record FAILED |
| Final emptiness verification fails | Do not claim cleanup success |
| SQL cleanup or write fails | Preserve remaining diagnostic evidence |
| Indexed object missing | Reject retrieval; invalidate affected index |
| Invalid JSON object or envelope | Reject retrieval; invalidate affected index |
| Event UUID or dataset UUID mismatch | Reject retrieval; invalidate affected index |
| Required Ingestor timestamp missing or malformed | Reject retrieval; invalidate affected index |
| Reliable SQL state cannot be maintained | Set shared global valid=false |

Preserve committed partial rows for manual investigation.

An ordinary request-side infrastructure failure or timeout does not by itself prove the index is stale.

Fail that request. Invalidate the index when a real source/index inconsistency is observed.

No automatic retry, resume, or recovery algorithm is required.

### 8.3 Required Metadata Validation — Approved Option A

MinIO event-details retrieval requires strict validation of the Ingestor metadata.

Both ingestedAt and storedAt must exist and contain valid ISO-8601 UTC timestamps.

If required metadata is missing or malformed:

- Reject the event-details request.
- Stop validation of that result.
- Mark its enrichment FAILED when persistence is possible.
- Record a useful short diagnostic and detailed application log information.

Do not substitute null timestamps or fabricate missing values.

Do not compare timestamp order, compute processing latency, or add advanced timestamp rules in MVP.

The original Generator event may be otherwise valid. Missing technical metadata is still a violation of the Ingestor storage contract.

Key-only Build does not inspect these timestamps. Validate them only while retrieving the actual object.

### 8.4 Consistency Limitations

The approved MinIO design does not repeatedly scan the whole dataset to verify a previously built index.

Unlike Kafka, MinIO does not provide the inexpensive partition-offset boundary checks used by the Kafka adapter.

MG3A1 obtains results exclusively from SQL.

MG3A2 verifies the selected object and its payload identifiers and required metadata.

A key-only index cannot prove the content of an object has not changed.

New objects or an overwrite may be undetectable through an unrelated summary page.

Tester guarantees stable source data during Build and subsequent validation.

Do not add source fingerprints, periodic scans, object-version tracking, or extra native calls merely to improve MVP detection guarantees.

This is an explicit MVP limitation. Later versions may improve detection if necessary.

### 8.5 Failure Handling and Recovery

The global validity flag belongs to the shared InfraGate process.

Initialize valid=false and enable operational requests only after successful startup checks and reconciliation.

Reconcile interrupted ENRICHING and DELETING rows to FAILED.

Preserve remaining partial SQL rows and source data for investigation.

A normal job failure does not imply global invalidity if a reliable final outcome can be recorded.

If reliable internal state cannot be maintained, set valid=false and reject operational requests and new jobs.

Keep health and state diagnostics accessible. InfraGate must not restart automatically.

Only a successful manual restart after investigation restores validity in MVP.

## 9. MI09 — Tester Integration

### 9.1 Test Scope

The first event-only E2E Test uses 42 logical Steps with asynchronous Kafka and MinIO cleanup and enrichment.

Each cleanup uses three separate Steps: submit the Clean Job, poll the status, and verify source emptiness.

Step 3 queries GG1A2 and requires valid=true. GG1A1 is a general diagnostic API, not an additional Test Step.

MG1A1 and MG1A2 are available for manual investigation and are not used in the first E2E Test.

The [Tester README](https://github.com/orbartal/commerce-etlav-tester) owns the complete Test execution contract.
This section provides the associated InfraGate interactions, ordering, and expected outcomes.

### 9.2 Phase Boundaries

| Phase | First Step | Last Step | Count | Policy |
|---|---:|---:|---:|---|
| SETUP | 1 | 20 | 20 | ON_SUCCESS |
| SCENARIO | 21 | 36 | 16 | ON_SUCCESS |
| TEARDOWN | 37 | 42 | 6 | ALWAYS |
| Total | 1 | 42 | 42 | |

The inclusive SCENARIO boundaries are:

```java
new TestPhases(21, 36)
```

Tester owns the generic TaskExecuter, ScenarioLogic, and Test construction model.

### 9.3 Complete Logical Step List

The following table records the first event-only E2E Test. The Tester README owns its detailed execution contract.

Each logical Step still has fresh TaskStep instances per execution.

| Step index | Phase | Operation | Behavior |
|---:|---|---|---|
| 1 | SETUP | Check Generator readiness | SINGLE |
| 2 | SETUP | Check Ingestor readiness | SINGLE |
| 3 | SETUP | Check InfraGate global validity through GG1A2; require valid=true | SINGLE |
| 4 | SETUP | Retrieve Generator Scenario and expected dataset data | SINGLE |
| 5 | SETUP | Retrieve expected event IDs from Generator | PAGINATION |
| 6 | SETUP | Retrieve expected event details from Generator | PER EVENT |
| 7 | SETUP | Disable Generator publication | SINGLE |
| 8 | SETUP | Disable Ingestor consumption | SINGLE |
| 9 | SETUP | Verify Ingestor is stopped and valid | POLLING |
| 10 | SETUP | Reset Ingestor processing data | SINGLE |
| 11 | SETUP | Verify Ingestor data is empty | SINGLE |
| 12 | SETUP | Submit Kafka Clean Job (KG1A3) | SINGLE |
| 13 | SETUP | Wait for Kafka Clean Job (KG2A2) | POLLING |
| 14 | SETUP | Verify Kafka emptiness (KG1A2) | SINGLE |
| 15 | SETUP | Submit MinIO Clean Job (MG1A4) | SINGLE |
| 16 | SETUP | Wait for MinIO Clean Job (MG2A2) | POLLING |
| 17 | SETUP | Verify MinIO emptiness (MG1A3) | SINGLE |
| 18 | SETUP | Enable Ingestor consumption | SINGLE |
| 19 | SETUP | Verify Ingestor is running and valid | POLLING |
| 20 | SETUP | Enable Generator publication | SINGLE |
| 21 | SCENARIO | Publish Generator Scenario and validate result | SINGLE |
| 22 | SCENARIO | Disable Generator publication | SINGLE |
| 23 | SCENARIO | Wait for expected Ingestor unique-event count | POLLING |
| 24 | SCENARIO | Disable Ingestor consumption | SINGLE |
| 25 | SCENARIO | Verify Ingestor stopped and validate final counters | POLLING |
| 26 | SCENARIO | Retrieve and validate Ingestor event identities | PAGINATION |
| 27 | SCENARIO | Submit Kafka Build Job (KG2A1) | SINGLE |
| 28 | SCENARIO | Wait for Kafka Build Job (KG2A2) | POLLING |
| 29 | SCENARIO | Submit MinIO Build Job (MG2A1) | SINGLE |
| 30 | SCENARIO | Wait for MinIO Build Job (MG2A2) | POLLING |
| 31 | SCENARIO | Retrieve and validate Kafka event summaries (KG3A1) | PAGINATION |
| 32 | SCENARIO | Retrieve and validate Kafka event details (KG3A2) | PER EVENT |
| 33 | SCENARIO | Validate Kafka event ordering | LOCAL |
| 34 | SCENARIO | Retrieve and validate MinIO event summaries (MG3A1) | PAGINATION |
| 35 | SCENARIO | Retrieve and validate MinIO event details (MG3A2) | PER EVENT |
| 36 | SCENARIO | Validate MinIO logical event ordering | LOCAL |
| 37 | TEARDOWN | Disable Generator publication | SINGLE |
| 38 | TEARDOWN | Disable Ingestor consumption | SINGLE |
| 39 | TEARDOWN | Verify Ingestor has stopped processing | POLLING |
| 40 | TEARDOWN | Verify no Test-initiated Kafka job remains active | POLLING |
| 41 | TEARDOWN | Verify no Test-initiated MinIO job remains active | POLLING |
| 42 | TEARDOWN | Generate and persist final report | REPORT |

Readiness Step 3 calls GG1A2 and requires valid=true.

A separate additional health Step is not required.

The Tester README is authoritative for detailed Step behavior, timeouts, invocation limits, and report content.

### 9.4 Execution and Validation Rules

For both adapters, record attempted Build and Clean submissions before sending the request.

The submission Steps require HTTP 202 and never wait for the background operation to finish.

The separate polling Steps use the existing REPEAT_DELAY behavior while the job is running.

Their successful outcomes are:

| Job | Running status | Completion status |
|---|---|---|
| Build | ENRICHING | READY |
| Clean | DELETING | NOT_ENRICHED |

Each cleanup must be followed by an independent emptiness query requiring empty=true.

NOT_ENRICHED alone does not certify emptiness.

Apply existing Test Step timeout and invocation limits. No changes to the generic executor or polling delay are required.

During Teardown, check both types of job only if the Test attempted the relevant adapter operation.

An admission response timeout does not prove that no remote job started.

Retain failure evidence and the existing Tester manual-review policy.

For the first Test, compare the expected and observed event counts, IDs, and the five approved original payload fields:

- eventId
- datasetId
- eventSequence
- eventType
- retailClientId

Kafka order is actual offset order.

MinIO summary order is lexicographic object-key order. Tester sorts retrieved details by eventSequence for logical-order validation.

Strict metadata checking inside InfraGate does not introduce new Tester business assertions on Ingestor timestamps.

### 9.5 Complete InfraGate API Inventory

General APIs:

| ID | Method | Path |
|---|---|---|
| GG1A1 | GET | `/actuator/health` |
| GG1A2 | GET | `/api/v1/state` |

Kafka APIs:

| ID | Method | Path |
|---|---|---|
| KG1A1 | GET | `/api/v1/kafka/topic/topics/{topic}/offsets` |
| KG1A2 | GET | `/api/v1/kafka/topic/topics/{topic}/empty` |
| KG1A3 | DELETE | `/api/v1/kafka/topic/topics/{topic}/events` |
| KG2A1 | POST | `/api/v1/kafka/enrichment/topics/{topic}/prepare` |
| KG2A2 | GET | `/api/v1/kafka/enrichment/topics/{topic}/status` |
| KG3A1 | GET | `/api/v1/kafka/event/summary/topics/{topic}/events` |
| KG3A2 | GET | `/api/v1/kafka/event/details/topics/{topic}/events/{eventId}` |

MinIO APIs:

| ID | Method | Path |
|---|---|---|
| MG1A1 | GET | `/api/v1/minio/storage/buckets` |
| MG1A2 | GET | `/api/v1/minio/storage/buckets/{bucket}/datasets` |
| MG1A3 | GET | `/api/v1/minio/storage/buckets/{bucket}/datasets/{datasetId}/empty` |
| MG1A4 | DELETE | `/api/v1/minio/storage/buckets/{bucket}/datasets/{datasetId}/events` |
| MG2A1 | POST | `/api/v1/minio/enrichment/buckets/{bucket}/datasets/{datasetId}/prepare` |
| MG2A2 | GET | `/api/v1/minio/enrichment/buckets/{bucket}/datasets/{datasetId}/status` |
| MG3A1 | GET | `/api/v1/minio/event/summary/buckets/{bucket}/datasets/{datasetId}/events` |
| MG3A2 | GET | `/api/v1/minio/event/details/buckets/{bucket}/datasets/{datasetId}/events/{eventId}` |

There are 7 Kafka APIs, 8 MinIO APIs, and 2 General APIs.

All four job-admission endpoints return HTTP 202 with an empty response body.

The remaining endpoints are synchronous queries.

The first Test does not require the bucket and dataset listing APIs. Keep them for human manual investigation.

## 10. Configuration and Timeouts

The [main InfraGate README](../README.md) defines shared application configuration, global validity, and deployment.

The [Manager repository](https://github.com/orbartal/commerce-etlav-manager) defines the actual Docker environment.

### 10.1 Technology Stack

| Technology | Responsibility |
|---|---|
| AWS SDK for Java v2 — S3 client | S3-compatible calls to MinIO |
| MinIO | Original ingested event-object storage |
| PostgreSQL | Dataset enrichment status and ordered event-ID index |
| Java and Spring Boot | REST controllers, adapter logic, configuration, and dependency injection |

Use the shared Java, Spring Boot, and SQL technology stack defined in the main README.

### 10.2 MinIO Configuration

The following values are static configuration provided through Spring Boot and the deployment environment.

They are not settings that can be changed by a runtime REST API.

| Configuration | MVP requirement |
|---|---|
| S3 endpoint | MinIO endpoint provided by the Manager deployment |
| S3 authentication | Credentials supplied through the deployment environment |
| S3 region and addressing | Client configuration compatible with the deployed MinIO endpoint |
| Event bucket | Configured event bucket; expected name is stores.commerce.events |
| Object-key format | Canonical dataset UUID / event UUID.json, as defined in Section 1.2 |
| Bucket versioning | Disabled for the MVP event bucket |
| Native object-list page size | At most 1,000 keys |
| Delete batch size | At most 1,000 keys |
| SQL insert batch size | Bounded batches; size selected during implementation |
| Client timeouts | Bounded by the remaining REST or background-job time budget |

The Manager initialization service provisions the bucket before InfraGate handles operational requests.

InfraGate does not create or remove buckets, and it does not require hard-coded MinIO addresses or credentials.

Configure the S3 client for the deployment's endpoint, region, addressing, and authentication requirements.

Do not log or publish access credentials. Grant only the storage permissions needed by the adapter.

For local deployment, prefer credentials whose deletion permissions are scoped to test storage. No new RBAC feature is required.

MG1A1 reports the actual accessible bucket list. The configured event bucket remains a deployment convention.

The selected bucket and canonical dataset UUID define the scope of each dataset-specific operation.

### 10.3 PostgreSQL Configuration

Both adapters use the shared InfraGate PostgreSQL instance, with separate adapter-specific tables.

Create or migrate the two MinIO tables and their constraints before enabling operational requests.

Supply connection details through the deployment environment. Do not duplicate event payloads in SQL.

The shared startup checks validate SQL access, required tables, and applicable MinIO connectivity.

Reconcile interrupted Build and Clean Jobs using the failure-handling rules in Section 8.

### 10.4 Timeouts and Concurrency

| Configuration | Default | Scope |
|---|---:|---|
| REST operation timeout | 20 seconds | One synchronous API operation |
| Background job timeout | 300 seconds | One Build or Clean Job |
| Global concurrent jobs | 1 | Kafka and MinIO combined |

The two timeouts are independently configurable static values. The MVP concurrency limit is one job.

Both adapters share the same single-thread worker and validity flag.

A Build or Clean Job starts its timeout when the worker begins execution.

On timeout, stop starting new work, terminate active client operations where supported, and record failure.

The job must no longer be able to modify storage or SQL before the execution slot is released.

A Tester-side timeout or disconnect does not cancel a previously admitted InfraGate job.

Tester polling and TaskStep configuration belong to Tester, not InfraGate.

## 11. Verification Scenarios

These are planned verification cases for the MinIO adapter implementation.

They specify expected behavior, not completed or executed test results.

### 11.1 Unit Tests

| Subject | Expected verification |
|---|---|
| Resource identity | Bucket and dataset UUID identify exactly one dataset scope |
| Canonical key | Reconstruct and validate the exact dataset/event UUID key |
| Invalid keys | Reject malformed UUIDs, extra path segments, folder markers, and invalid suffixes during Build |
| Prefix filtering | Ignore non-UUID top-level prefixes when listing datasets |
| Numeric pagination | Validate defaults, range, arithmetic, counts, and out-of-range pages |
| SQL position range | Return the correct zero-based range without skipping preceding rows |
| Status enum | Only READY has isEnable=true |
| Event normalization | Return original payload unchanged with the four MinIO metadata fields |
| Error mapping | Return the documented HTTP code, errorCode, and message |

Use representative tests for identifiers, zero and nonzero counts, and page boundaries.

### 11.2 Integration Tests

Use an actual MinIO test bucket and the InfraGate PostgreSQL schema in the local integration environment.

| Scenario | Expected behavior |
|---|---|
| List accessible buckets | MG1A1 reports the actual bucket names and complete totalCount |
| List dataset prefixes | MG1A2 filters invalid prefixes and returns deterministic pages and exact count |
| Truncated native listing | Follow continuation tokens across pages; never return an incomplete totalCount |
| Absent or empty dataset | MG1A3 returns empty=true when the bucket exists |
| Nonempty dataset | MG1A3 returns empty=false for any object under the exact prefix |
| Missing bucket | Synchronous resource query returns 404 BUCKET_NOT_FOUND |
| Cleanup of populated dataset | MG1A4 returns 202; worker deletes source objects and then related SQL rows |
| Cleanup of empty dataset | Job completes with NOT_ENRICHED and source emptiness confirmed |
| Multiple delete batches | Clear the entire selected prefix and preserve unrelated objects |
| Build with valid event keys | MG2A1 returns 202; complete key-only Build reaches READY with exact totalCount |
| Empty Build | READY with totalCount=0 and no child rows |
| Explicit rebuild | Replace the previous index and record the new outcome |
| Event summary | MG3A1 returns indexed IDs in lexicographic key order, without GetObject |
| Deep page | MG3A1 uses the indexed position range and returns the correct IDs regardless of prior requests |
| Event details | MG3A2 reads the selected object, validates it, and returns the normalized paginated result |
| Missing indexed event ID | MG3A2 returns 404 EVENT_NOT_FOUND |
| Out-of-range matching details page | HTTP 200 with unchanged totalCount, no items, and no object retrieval |
| Repeated write to same key | One current MinIO object and one index row for that dataset/event ID |

Verify that the Build Job does not read event payloads.

Verify that the summary query reads its result from SQL without native source enumeration.

### 11.3 Concurrency Tests

- Submit a supported job while another Kafka or MinIO job is active. Require HTTP 409 OPERATION_CONFLICT.
- Verify that both adapter types share one worker and that admission does not wait for infrastructure execution.
- Verify that a synchronous query or background timeout does not release the slot while work can continue.
- Verify that operational requests are rejected when global valid=false, while General diagnostics remain accessible.

The accepted interval between admission and the worker's first status update is an MVP limitation.

Do not require a new reservation or status-overlay feature to eliminate this interval.

### 11.4 Failure and Recovery Tests

| Failure case | Expected behavior |
|---|---|
| Invalid object key during Build | Stop at the first invalid key; record FAILED and preserve committed partial rows |
| Listing failure during Build | FAILED; no successful partial index |
| Per-object deletion failure | Stop cleanup; preserve remaining SQL evidence |
| Post-deletion emptiness check fails | Do not remove enrichment data or report successful cleanup |
| SQL failure | Preserve remaining evidence and mark FAILED when reliable persistence is available |
| Reliable internal state cannot be maintained | Global valid=false; no automatic recovery |
| Interrupted Build or Clean | Startup reconciliation marks the operation FAILED without resuming it |
| Missing indexed source object | Reject retrieval and invalidate the affected enrichment |
| Invalid stored JSON or UUID mismatch | Reject retrieval and invalidate the affected enrichment |
| Missing or malformed required timestamps | Reject retrieval and record FAILED if persistence remains available |
| Ordinary temporary request error | Return the appropriate error; do not claim an inconsistency without evidence |

A successful manual restart restores global validity only after successful startup checks and reconciliation.

No Test should assume automatic job retries or automatic restoration of deleted objects.

### 11.5 E2E Verification

The first event-only Test validates Generator, Kafka, Ingestor, and MinIO through the participating services.

Tester uses InfraGate for Kafka and MinIO instead of communicating through native clients.

Section 9 records the 42-Step execution plan. The Tester repository defines its detailed logic and reports.

Verify stable-source assumptions, exact counts and event identity, and logical ordering using the five selected fields.

Do not add a MinIO full-dataset consistency scan merely to improve the approved MVP detection limits.

## 12. References

### Project Documentation

- [CommerceETLAV InfraGate — shared specification](../README.md)
- [CommerceETLAV InfraGate — Kafka adapter](infra-gate-kafka.md)
- [CommerceETLAV Manager](https://github.com/orbartal/commerce-etlav-manager)
- [CommerceETLAV Tester](https://github.com/orbartal/commerce-etlav-tester)
- [CommerceETLAV Generator](https://github.com/orbartal/commerce-etlav-generator)
- [CommerceETLAV Ingestor](https://github.com/orbartal/commerce-etlav-ingestor)

### External Documentation

- [Amazon S3 ListBuckets API](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListBuckets.html)
- [Amazon S3 ListObjectsV2 API](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html)
- [Amazon S3 DeleteObjects API](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html)
- [Amazon S3 GetObject API](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)
- [Amazon S3 — Organizing objects using prefixes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-prefixes.html)
- [MinIO — S3 API compatibility](https://docs.min.io/aistor/developers/s3-api-compatibility/)

Exact dependency versions and deployment values are selected during implementation.
