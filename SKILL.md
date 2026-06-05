---
name: cloudflare-data-platform-skill
description: Prescriptive instructions for building on Cloudflare's serverless data platform (Pipelines, R2 Data Catalog, R2 SQL). Covers streaming ingest, batch loading, Iceberg table management, SQL queries, and end-to-end pipeline patterns.
---

# Cloudflare Data Platform Skill

**Purpose:** Prescriptive instructions for an LLM to provision and build applications against Cloudflare's serverless data platform — Pipelines (streaming ingest), R2 Data Catalog (managed Iceberg catalog), and R2 SQL (distributed query engine). Follow these instructions exactly to get a working data pipeline on the first attempt.

**Last verified:** June 2026. All products are in open beta. Pricing has been announced for all three products but billing is not yet enabled.

---

## Table of Contents

1. [Decision Tree: What Are You Building?](#1-decision-tree-what-are-you-building)
2. [Prerequisites and Credentials](#2-prerequisites-and-credentials)
3. [Infrastructure Setup](#3-infrastructure-setup)
4. [R2 Data Catalog API](#4-r2-data-catalog-api)
5. [Streaming Ingest with Pipelines](#5-streaming-ingest-with-pipelines)
6. [Batch Data Management with PySpark + Iceberg](#6-batch-data-management-with-pyspark--iceberg)
7. [Batch Data Management with PyIceberg](#7-batch-data-management-with-pyiceberg)
8. [Querying with R2 SQL](#8-querying-with-r2-sql)
9. [R2 SQL Complete Reference](#9-r2-sql-complete-reference)
10. [Complex Types (Structs, Arrays, Maps)](#10-complex-types-structs-arrays-maps)
11. [Worker Patterns](#11-worker-patterns)
12. [Table Maintenance and Compaction](#12-table-maintenance-and-compaction)
13. [Observability and Monitoring](#13-observability-and-monitoring)
14. [End-to-End Architecture Patterns](#14-end-to-end-architecture-patterns)
15. [Pricing](#15-pricing)
16. [Critical Gotchas (Read Before Building)](#16-critical-gotchas-read-before-building)

---

## 1. Decision Tree: What Are You Building?

Use this to jump to the right section.

```
Q: Do you need to stream events in real-time?
├─ YES → Section 3 (Infrastructure) → Section 5 (Pipelines) → Section 8 (R2 SQL)
└─ NO
   Q: Do you need to load existing data (CSV, Parquet, DB exports)?
   ├─ YES (Python preferred) → Section 3 → Section 7 (PyIceberg)
   ├─ YES (need transforms) → Section 3 → Section 6 (PySpark)
   └─ NO
      Q: Do you need to query existing Iceberg tables?
      ├─ YES (analytics, JOINs, aggregations) → Section 8 (R2 SQL)
      └─ YES (write-back, complex ETL, Spark ecosystem) → Section 6 (PySpark)

Q: Do you need to ingest Cloudflare logs (HTTP, firewall, DNS, Workers)?
└─ YES → Section 5 (Pipelines — Logpush destination)

Q: Do you need a dashboard or API over the data?
└─ YES → Section 11 (Worker Patterns)

Q: Do you need to manage catalog metadata programmatically?
└─ YES → Section 4 (R2 Data Catalog API)
```

### Common End-to-End Flows

| I want to... | Steps |
|---|---|
| Stream events → query with SQL | Setup infra → Create pipeline → Query with R2 SQL |
| Load CSV/Parquet → query with SQL | Setup infra → PySpark or PyIceberg load → Query with R2 SQL |
| Build a real-time dashboard | Setup infra → Pipeline for ingest → Worker serving R2 SQL queries |
| Transform data between tables | Setup infra → PySpark INSERT INTO SELECT |
| Join data across tables | Setup infra → Load data → R2 SQL JOINs (or PySpark for write-back) |
| Ingest Cloudflare logs | Setup infra → Configure Logpush with Pipelines destination |
| Connect external engine (Snowflake, DuckDB, Trino) | Setup infra → Use catalog URI + token with that engine's Iceberg connector |
| Provision infra with Terraform | Use `cloudflare_pipeline_stream`, `cloudflare_pipeline_sink`, `cloudflare_pipeline` resources |

---

## 2. Prerequisites and Credentials

### What You Need

1. A Cloudflare account with an R2 subscription (Workers Paid plan for Pipelines)
2. Node.js 16.17+ installed (for wrangler CLI)
3. An R2 API token with the correct permissions

### Creating an API Token

Go to Cloudflare dashboard → R2 Object Storage → Manage R2 API tokens → Create API token.

**Permissions by product:**

| Permission | Level | What It Enables |
|---|---|---|
| **R2 Storage** | Admin Read & Write | Bucket creation, object read/write, PySpark/PyIceberg data access. **Admin Write is required even for read-only data access** (open beta limitation). |
| **R2 Data Catalog** | Read & Write | Catalog management, namespace/table creation, maintenance config. Requires Admin Write on R2 Storage as well. |
| **R2 SQL** | Read | Querying Iceberg tables via R2 SQL API and wrangler CLI. |
| **Pipelines** | Read | List and inspect streams, sinks, and pipelines. |
| **Pipelines** | Send | Send events to stream HTTP endpoints. Not needed if using Worker bindings. |
| **Pipelines** | Edit | Create, update, and delete streams, sinks, and pipelines. |

**Simplest setup (single token for everything):** Select Admin Read & Write for R2 Storage, Read & Write for R2 Data Catalog, Read for R2 SQL, and Edit + Send for Pipelines. Scope the token to your specific bucket(s).

**Minimum permissions by use case:**

| I want to... | Permissions needed |
|---|---|
| Only query existing tables with R2 SQL | R2 Storage (Admin Read & Write), R2 SQL (Read) |
| Load data with PySpark/PyIceberg | R2 Storage (Admin Read & Write), R2 Data Catalog (Read & Write) |
| Create and manage pipelines | R2 Storage (Admin Read & Write), R2 Data Catalog (Read & Write), Pipelines (Edit, Send) |
| Full end-to-end (ingest + query) | All of the above + R2 SQL (Read) |

> **Open beta limitation:** R2 Storage requires Admin Read & Write even for read-only operations like R2 SQL queries and PySpark reads. This may change in GA.

This single token is used for: Pipeline sink auth, R2 SQL queries, PySpark/PyIceberg catalog access, wrangler CLI operations, R2 Data Catalog API calls, and GraphQL Analytics.

### Credential Placeholders Used Throughout This Document

| Placeholder | Description | Example Format |
|---|---|---|
| `$ACCOUNT_ID` | 32-char hex Cloudflare account ID | `3373913d44dd5202317188ae01300bd6` |
| `$API_TOKEN` | Cloudflare API token | `j6TKOnQwnyak...` |
| `$BUCKET_NAME` | R2 bucket name (hyphens allowed) | `my-analytics` |
| `$WAREHOUSE` | Catalog warehouse name | `{ACCOUNT_ID}_{BUCKET_NAME}` |
| `$CATALOG_URI` | Iceberg REST catalog endpoint | `https://catalog.cloudflarestorage.com/{ACCOUNT_ID}/{BUCKET_NAME}` |
| `$S3_ACCESS_KEY` | S3-compatible access key ID | From API token creation |
| `$S3_SECRET_KEY` | S3-compatible secret access key | From API token creation |
| `$S3_ENDPOINT` | S3-compatible endpoint | `https://{ACCOUNT_ID}.r2.cloudflarestorage.com/` |

**The warehouse name format is always `{ACCOUNT_ID}_{BUCKET_NAME}`** with hyphens preserved from the bucket name.

---

## 3. Infrastructure Setup

### Step 1: Create an R2 Bucket

```bash
npx wrangler r2 bucket create $BUCKET_NAME
```

### Step 2: Enable R2 Data Catalog

```bash
npx wrangler r2 bucket catalog enable $BUCKET_NAME
```

This outputs the **Warehouse name** and **Catalog URI**. Save both.

### Step 3: Enable Compaction (recommended)

```bash
npx wrangler r2 bucket catalog compaction enable $BUCKET_NAME \
  --target-size 128 \
  --token $API_TOKEN
```

### Step 4: Enable Snapshot Expiration (recommended)

```bash
npx wrangler r2 bucket catalog snapshot-expiration enable $BUCKET_NAME \
  --token $API_TOKEN \
  --older-than-days 7 \
  --retain-last 10
```

### Step 5: Verify Setup (via API)

```bash
curl -s "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/r2-catalog/$BUCKET_NAME" \
  -H "Authorization: Bearer $API_TOKEN"
```

Expected: `"status": "active"` with `compaction.state: "enabled"`.

### Programmatic Setup via API (Alternative)

Enable catalog:
```bash
curl -s -X POST "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/r2-catalog/$BUCKET_NAME/enable" \
  -H "Authorization: Bearer $API_TOKEN"
```

Store catalog credentials (required for compaction to access files):
```bash
curl -s -X POST "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/r2-catalog/$BUCKET_NAME/credential" \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"token": "'$API_TOKEN'"}'
```

---

## 4. R2 Data Catalog API

The R2 Data Catalog exposes a REST API for managing catalogs, namespaces, tables, and maintenance configuration. Base URL: `https://api.cloudflare.com/client/v4`

All requests require: `Authorization: Bearer $API_TOKEN`

### Catalog Management

**List all catalogs:**
```bash
curl -s "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/r2-catalog" \
  -H "Authorization: Bearer $API_TOKEN"
```

**Get catalog details:**
```bash
curl -s "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/r2-catalog/$BUCKET_NAME" \
  -H "Authorization: Bearer $API_TOKEN"
```

**Enable catalog:**
```bash
curl -s -X POST "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/r2-catalog/$BUCKET_NAME/enable" \
  -H "Authorization: Bearer $API_TOKEN"
```

**Disable catalog** (preserves data and metadata):
```bash
curl -s -X POST "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/r2-catalog/$BUCKET_NAME/disable" \
  -H "Authorization: Bearer $API_TOKEN"
```

### Namespace Management

**List namespaces:**
```bash
curl -s "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/r2-catalog/$BUCKET_NAME/namespaces" \
  -H "Authorization: Bearer $API_TOKEN"
```

Response: `{"namespaces": [["ns1"], ["ns2"]], "next_page_token": null}`

**With details and UUIDs:**
```bash
curl -s "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/r2-catalog/$BUCKET_NAME/namespaces?return_uuids=true&return_details=true" \
  -H "Authorization: Bearer $API_TOKEN"
```

**List child namespaces** (use `%1F` as separator for nested):
```bash
curl -s "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/r2-catalog/$BUCKET_NAME/namespaces?parent=my_namespace" \
  -H "Authorization: Bearer $API_TOKEN"
```

**Paginated:**
```bash
curl -s "...namespaces?page_size=10&page_token=$NEXT_PAGE_TOKEN" \
  -H "Authorization: Bearer $API_TOKEN"
```

### Table Management

**List tables in namespace:**
```bash
curl -s "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/r2-catalog/$BUCKET_NAME/namespaces/my_namespace/tables" \
  -H "Authorization: Bearer $API_TOKEN"
```

**With details (shows metadata_location, storage location):**
```bash
curl -s "...namespaces/my_namespace/tables?return_uuids=true&return_details=true" \
  -H "Authorization: Bearer $API_TOKEN"
```

**Nested namespace** (use `%1F` separator):
```bash
curl -s "...namespaces/parent%1Fchild/tables" \
  -H "Authorization: Bearer $API_TOKEN"
```

### Maintenance Configuration

**Get catalog-level maintenance config:**
```bash
curl -s "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/r2-catalog/$BUCKET_NAME/maintenance-configs" \
  -H "Authorization: Bearer $API_TOKEN"
```

**Update catalog-level maintenance config** (all fields optional):
```bash
curl -s -X POST "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/r2-catalog/$BUCKET_NAME/maintenance-configs" \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "compaction": {
      "state": "enabled",
      "target_size_mb": "256"
    },
    "snapshot_expiration": {
      "state": "enabled",
      "min_snapshots_to_keep": 10,
      "max_snapshot_age": "7d"
    }
  }'
```

**Get table-level maintenance config:**
```bash
curl -s "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/r2-catalog/$BUCKET_NAME/namespaces/my_namespace/tables/my_table/maintenance-configs" \
  -H "Authorization: Bearer $API_TOKEN"
```

**Update table-level maintenance config:**
```bash
curl -s -X POST "...namespaces/my_namespace/tables/my_table/maintenance-configs" \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "compaction": {
      "state": "enabled",
      "target_size_mb": "128"
    }
  }'
```

### API Error Format

```json
{
  "success": false,
  "errors": [{"code": 10000, "message": "Authentication error"}],
  "messages": []
}
```

| HTTP Status | Meaning |
|---|---|
| 400 | Bad request (invalid parameters) |
| 401 | Authentication failed |
| 403 | Insufficient permissions |
| 404 | Resource not found |
| 409 | Conflict (e.g., catalog already enabled) |
| 500 | Internal server error |

---

## 5. Streaming Ingest with Pipelines

Pipelines has three components: **Stream** (receives events), **Sink** (writes to R2/Data Catalog), **Pipeline** (SQL connecting stream to sink).

### Option A: Interactive Setup (Simplest)

```bash
npx wrangler pipelines setup
```

Follow the prompts. This creates all three resources and optionally creates the R2 bucket and enables the catalog if they don't exist.

### Option B: Wrangler CLI (Explicit)

**1. Create a schema file** (`schema.json`):

> **CRITICAL:** The schema must be a JSON object with a `"fields"` array. Each field has `name`, `type`, and `required`.

```json
{
  "fields": [
    {"name": "event_id", "type": "string", "required": true},
    {"name": "timestamp", "type": "string", "required": false},
    {"name": "amount", "type": "float64", "required": false},
    {"name": "category", "type": "string", "required": false}
  ]
}
```

**Supported schema types:** `string`, `bool`, `int32`, `int64`, `float32`, `float64`, `timestamp`, `json`, `binary`, `list`, `struct`

For `list` type, include `"items": {"type": "string"}`. For `struct` type, include nested `"fields"` array.

**2. Create stream:**
```bash
npx wrangler pipelines streams create my_stream --schema-file schema.json
```

**3. Create sink (R2 Data Catalog):**
```bash
npx wrangler pipelines sinks create my_sink \
  --type r2-data-catalog \
  --bucket $BUCKET_NAME \
  --namespace my_namespace \
  --table my_table \
  --catalog-token $API_TOKEN \
  --compression zstd \
  --roll-interval 300
```

> The sink creates the namespace and table automatically if they don't exist. **Sinks cannot target existing Iceberg tables.**

**4. Create pipeline:**
```bash
npx wrangler pipelines create my_pipeline \
  --sql "INSERT INTO my_sink SELECT * FROM my_stream"
```

### Option C: REST API (Programmatic)

```
BASE_URL: https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/pipelines/v1
```

**Create Stream:**
```bash
curl -X POST "$BASE_URL/streams" \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "my_stream",
    "http": {"enabled": true, "authentication": false},
    "schema": {
      "fields": [
        {"name": "event_id", "type": "string", "required": true},
        {"name": "timestamp", "type": "string", "required": false},
        {"name": "amount", "type": "float64", "required": false},
        {"name": "category", "type": "string", "required": false}
      ]
    }
  }'
```

**Create Sink:**

> **CRITICAL: REST API field names differ from CLI flags.** Read carefully:

```bash
curl -X POST "$BASE_URL/sinks" \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "my_sink",
    "type": "r2_data_catalog",
    "config": {
      "bucket": "'$BUCKET_NAME'",
      "namespace": "my_namespace",
      "table_name": "my_table",
      "token": "'$API_TOKEN'",
      "rolling_policy": {"interval_seconds": 300}
    },
    "format": {"type": "parquet"}
  }'
```

| REST API field | CLI equivalent | Gotcha |
|---|---|---|
| `"type": "r2_data_catalog"` (underscores) | `--type r2-data-catalog` (hyphens) | **Different!** |
| `"table_name"` in config | `--table` | **Different key name!** |
| `"token"` in config | `--catalog-token` | **Different key name!** |
| `"format": {"type": "parquet"}` | Implied | **Required in REST, omitted in CLI!** |

**Create Pipeline:**
```bash
curl -X POST "$BASE_URL/pipelines" \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "my_pipeline",
    "sql": "INSERT INTO my_sink SELECT * FROM my_stream;"
  }'
```

**List and Get Resources:**
```bash
# List all resources
curl -s "$BASE_URL/streams" -H "Authorization: Bearer $API_TOKEN"
curl -s "$BASE_URL/sinks" -H "Authorization: Bearer $API_TOKEN"
curl -s "$BASE_URL/pipelines" -H "Authorization: Bearer $API_TOKEN"

# Get a single resource by ID
curl -s "$BASE_URL/streams/{stream-id}" -H "Authorization: Bearer $API_TOKEN"
curl -s "$BASE_URL/sinks/{sink-id}" -H "Authorization: Bearer $API_TOKEN"
curl -s "$BASE_URL/pipelines/{pipeline-id}" -H "Authorization: Bearer $API_TOKEN"
```

> The list pipelines response is especially useful for debugging — it includes `status` and `failure_reason` for each pipeline.

**Pipeline Lifecycle States:**

| Status | Meaning |
|---|---|
| `running` | Pipeline is active and processing events |
| `initializing` | Pipeline is starting up (may take a few minutes after creation or after recovering from an error) |
| `failed` | Pipeline has stopped due to an error. Check `failure_reason` for details (e.g., expired token, deleted bucket, disabled catalog) |

> **Note on sink inspection:** When you `GET` a sink, the `schema.fields` array will be empty (`[]`). This is expected — the sink inherits its schema from the stream via the pipeline SQL, not from its own config.

### Verifying Pipeline Health

After creating a pipeline and sending data, use this sequence to verify end-to-end data flow:

```bash
# Step 1: Check pipeline is running (not "initializing" or "failed")
curl -s "$BASE_URL/pipelines/{pipeline-id}" \
  -H "Authorization: Bearer $API_TOKEN" | python3 -c "
import sys, json
p = json.load(sys.stdin)['result']
print(f\"Status: {p['status']}\")
if p.get('failure_reason'): print(f\"Failure: {p['failure_reason']}\")
"

# Step 2: Poll for table creation in the catalog (may take 3-7 minutes on first flush)
curl -s "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/r2-catalog/$BUCKET_NAME/namespaces/my_namespace/tables" \
  -H "Authorization: Bearer $API_TOKEN"

# Step 3: Once the table appears, verify data with R2 SQL
curl -s -X POST \
  "https://api.sql.cloudflarestorage.com/api/v1/accounts/$ACCOUNT_ID/r2-sql/query/$BUCKET_NAME" \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  -H "cf-kirby-execution-mode: ddf" \
  -d '{"query": "SELECT COUNT(*) AS total FROM my_namespace.my_table"}'
```

> **Expect 3-7 minutes** from first event send to first queryable data, even with a short roll interval. The pipeline must warm up, create the namespace and table in the catalog, and flush its first Parquet file. Subsequent flushes are much faster.

### Sending Events

**Via HTTP endpoint:**
```bash
# Batch of events (preferred)
curl -X POST https://{stream-id}.ingest.cloudflare.com \
  -H "Content-Type: application/json" \
  -d '[
    {"event_id": "evt-1", "timestamp": "2026-03-01T12:00:00Z", "amount": 29.99, "category": "Electronics"},
    {"event_id": "evt-2", "timestamp": "2026-03-01T12:01:00Z", "amount": 14.99, "category": "Books"}
  ]'

# Single event (auto-wrapped in array)
curl -X POST https://{stream-id}.ingest.cloudflare.com \
  -H "Content-Type: application/json" \
  -d '{"event_id": "evt-3", "amount": 9.99}'
```

**Via Worker binding:**

wrangler.jsonc:
```jsonc
{
  "pipelines": [
    {"stream": "<STREAM_ID>", "binding": "MY_STREAM"}
  ]
}
```

> **Note:** The binding field was renamed from `"pipeline"` to `"stream"` in June 2026. The old `"pipeline"` field is deprecated but still accepted.

Worker code:
```typescript
await env.MY_STREAM.send([
  { event_id: crypto.randomUUID(), amount: 29.99, category: "Electronics" }
]);
```

### Pipeline SQL Transformations

Pipelines SQL supports row-level transforms only — no GROUP BY, no aggregation.

```sql
-- Simple passthrough
INSERT INTO my_sink SELECT * FROM my_stream;

-- Filter events
INSERT INTO my_sink SELECT * FROM my_stream WHERE amount > 10;

-- Select specific fields with transforms
INSERT INTO my_sink
SELECT
  event_id,
  UPPER(category) AS category,
  amount * 1.1 AS amount_with_tax
FROM my_stream;

-- WITH clause (CTE) is supported
WITH filtered AS (
  SELECT event_id, amount FROM my_stream WHERE amount > 50
)
INSERT INTO my_sink SELECT * FROM filtered;

-- UNNEST arrays (one per SELECT)
SELECT UNNEST(tags) AS tag FROM my_stream;
```

### Logpush as a Pipelines Source

Pipelines is available as a native Logpush destination. You can send Cloudflare logs directly to Pipelines to ingest, transform with SQL, and store as Parquet or Iceberg tables in R2.

**Supported Logpush datasets:**

| Scope | Datasets |
|---|---|
| Zone | `http_requests`, `firewall_events`, `dns_logs` |
| Account | `workers_trace_events` |

**Example: Logpush with SQL transformation:**
```sql
INSERT INTO http_logs_sink
SELECT
  ClientIP,
  EdgeResponseStatus,
  to_timestamp_micros(EdgeStartTimestamp) AS event_time,
  upper(ClientRequestMethod) AS method,
  sha256(ClientIP) AS hashed_ip
FROM http_logs_stream
WHERE EdgeResponseStatus >= 400;
```

Pipelines SQL supports string functions, regex, hashing, JSON extraction, timestamp conversion, conditional expressions, and more. Configure via Dashboard (**Logpush** → **Create a Logpush job** → **Pipelines** destination) or API.

### Terraform (Infrastructure as Code)

Pipelines resources can be managed with Terraform using the Cloudflare provider:

```hcl
resource "cloudflare_pipeline_stream" "my_stream" {
  account_id = var.cloudflare_account_id
  name       = "my_stream"
  format     = { type = "json" }
  schema = {
    fields = [{
      name     = "value"
      type     = "json"
      required = true
    }]
  }
  http           = { enabled = true, authentication = false, cors = {} }
  worker_binding = { enabled = false }
}

resource "cloudflare_pipeline_sink" "my_sink" {
  account_id = var.cloudflare_account_id
  name       = "my_sink"
  type       = "r2_data_catalog"
  format     = { type = "parquet" }
  schema     = { fields = [] }
  config = {
    account_id = var.cloudflare_account_id
    bucket     = cloudflare_r2_bucket.pipeline_bucket.name
    table_name = "my_table"
    token      = var.catalog_token
  }
}

resource "cloudflare_pipeline" "my_pipeline" {
  account_id = var.cloudflare_account_id
  name       = "my_pipeline"
  sql        = "INSERT INTO ${cloudflare_pipeline_sink.my_sink.name} SELECT * FROM ${cloudflare_pipeline_stream.my_stream.name}"
}
```

### Deleting Pipeline Resources (REST API)

> `wrangler pipelines delete` defaults to "no" in non-interactive environments. Use the REST API for automated cleanup.

```bash
# Delete in reverse order: pipeline → sink → stream
curl -X DELETE "$BASE_URL/pipelines/{pipeline-id}" -H "Authorization: Bearer $API_TOKEN"
curl -X DELETE "$BASE_URL/sinks/{sink-id}" -H "Authorization: Bearer $API_TOKEN"
curl -X DELETE "$BASE_URL/streams/{stream-id}" -H "Authorization: Bearer $API_TOKEN"
```

> **WARNING:** Deleting a stream permanently removes all buffered events and deletes dependent pipelines.

### Pipelines Limits

| Resource | Limit |
|---|---|
| Streams per account | 20 |
| Sinks per account | 20 |
| Pipelines per account | 20 |
| Max payload per request | 1 MB |
| Max ingest rate per stream | 5 MB/s |

### Critical Pipelines Behavior

- **Data visibility delay:** Data is NOT queryable immediately. Default roll interval is 300 seconds (~5 min). For demos/testing, set `--roll-interval 10` but this creates many small files.
- **First-flush warm-up:** Even with `--roll-interval 10`, the **first** data flush takes 3-7 minutes due to pipeline warm-up, namespace creation, and initial table creation overhead. Subsequent rolls are faster. For integration tests, poll with retries for at least 5 minutes before expecting data.
- **Everything is immutable after creation.** Cannot modify stream schema, pipeline SQL, or sink config. Must delete and recreate.
- **Pipelines automatically adds an `__ingest_ts` TIMESTAMP column** to the Iceberg table, partitioned by day. You do NOT define this in your schema.
- **JSON-only input.** No Avro, Protobuf, CSV.
- **Schema validation is deferred.** Invalid events are accepted during ingestion but silently dropped during processing. Monitor via GraphQL error metrics.
- **Sinks cannot target existing tables.** The sink creates the table.
- **Unstructured streams** (no schema) store all data in a single `value` column.

---

## 6. Batch Data Management with PySpark + Iceberg

PySpark is the primary tool for: batch loading, creating derived tables, transforms between tables, table maintenance, write-back operations, and any ETL that requires the Spark ecosystem. Note: R2 SQL now supports JOINs, subqueries, and window functions for read-only analytics.

### Spark Session Configuration

```python
from pyspark.sql import SparkSession

# Replace these with your values
TOKEN = "$API_TOKEN"
WAREHOUSE = "$WAREHOUSE"                    # e.g., "abc123_my-analytics"
CATALOG_URI = "$CATALOG_URI"               # e.g., "https://catalog.cloudflarestorage.com/abc123/my-analytics"
S3_ACCESS_KEY = "$S3_ACCESS_KEY"           # Optional: needed for orphan file removal
S3_SECRET_KEY = "$S3_SECRET_KEY"           # Optional: needed for orphan file removal
S3_ENDPOINT = "$S3_ENDPOINT"              # e.g., "https://abc123.r2.cloudflarestorage.com/"

spark = SparkSession.builder \
    .appName("CloudflareDataPlatform") \
    .config('spark.driver.memory', '4g') \
    .config('spark.executor.memory', '4g') \
    .config('spark.jars.packages',
        'org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,'
        'org.apache.iceberg:iceberg-aws-bundle:1.6.1,'
        'org.apache.hadoop:hadoop-aws:3.3.4,'
        'com.amazonaws:aws-java-sdk-bundle:1.12.262') \
    .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.r2dc", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.r2dc.type", "rest") \
    .config("spark.sql.catalog.r2dc.uri", CATALOG_URI) \
    .config("spark.sql.catalog.r2dc.warehouse", WAREHOUSE) \
    .config("spark.sql.catalog.r2dc.token", TOKEN) \
    .config("spark.sql.catalog.r2dc.header.X-Iceberg-Access-Delegation", "vended-credentials") \
    .config("spark.sql.catalog.r2dc.s3.remote-signing-enabled", "false") \
    .config("spark.sql.defaultCatalog", "r2dc") \
    .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY) \
    .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY) \
    .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .getOrCreate()

spark.sql("USE r2dc")
```

**Critical config requirements:**
- `X-Iceberg-Access-Delegation: vended-credentials` is **required**
- `s3.remote-signing-enabled` must be `false` when using vended credentials
- Iceberg version must be `1.6.1`
- First startup takes ~30-60 seconds for JAR downloads (cached after)
- S3 credentials are optional for reads/writes (vended credentials handle that) but **required for orphan file removal**

### Creating Namespaces and Tables

```python
# Create namespace
spark.sql("CREATE NAMESPACE IF NOT EXISTS my_namespace")

# Create table — MUST be partitioned for R2 SQL compatibility
spark.sql("""
CREATE TABLE IF NOT EXISTS my_namespace.my_table (
    __ingest_ts TIMESTAMP,
    event_id STRING,
    category STRING,
    amount DOUBLE
) PARTITIONED BY (days(__ingest_ts))
""")
```

> **Partitioning recommended for large tables.** Include `PARTITIONED BY (days(__ingest_ts))` or another time-based partition for tables with >1000 files. Unpartitioned tables are supported in R2 SQL for smaller datasets.

### Loading Data

```python
# From CSV
df = spark.read.option("header", "true").option("inferSchema", "true").csv("data.csv")
df.writeTo("my_namespace.my_table").using("iceberg").append()

# From Parquet
df = spark.read.parquet("data.parquet")
df.writeTo("my_namespace.my_table").using("iceberg").append()

# From another table (INSERT INTO SELECT)
spark.sql("""
INSERT INTO my_namespace.target_table
SELECT col1, col2, col3
FROM my_namespace.source_table
WHERE some_condition
""")

# From Python-generated DataFrame
from pyspark.sql.types import *
from pyspark.sql import functions as F

rows = [
    ("2026-03-01T12:00:00", "evt-1", "Electronics", 29.99),
    ("2026-03-01T12:01:00", "evt-2", "Books", 14.99),
]
schema = StructType([
    StructField("__ingest_ts", StringType()),
    StructField("event_id", StringType()),
    StructField("category", StringType()),
    StructField("amount", DoubleType()),
])
df = spark.createDataFrame(rows, schema)
df = df.withColumn("__ingest_ts", F.to_timestamp("__ingest_ts"))
df.writeTo("my_namespace.my_table").append()
```

### Updating and Deleting Data

```python
# Delete rows matching a condition
spark.sql("DELETE FROM my_namespace.my_table WHERE amount < 0")

# Overwrite a partition
spark.sql("""
INSERT OVERWRITE my_namespace.my_table
SELECT * FROM my_namespace.staging_table
""")
```

### Dropping Tables

```python
# Drop catalog entry only (files remain in R2)
spark.sql("DROP TABLE IF EXISTS my_namespace.my_table")

# Drop catalog entry AND delete all files from R2
spark.sql("DROP TABLE IF EXISTS my_namespace.my_table PURGE")
```

### Inspecting Table Metadata

```python
spark.sql("SELECT * FROM my_namespace.my_table.snapshots").show()
spark.sql("SELECT * FROM my_namespace.my_table.manifests").show()
spark.sql("SELECT * FROM my_namespace.my_table.files").show()
spark.sql("SELECT * FROM my_namespace.my_table.history").show()
```

---

## 7. Batch Data Management with PyIceberg

PyIceberg is a lighter-weight Python alternative to PySpark for catalog operations and data loading. No JVM required.

### Installation

```bash
pip install pyiceberg pyarrow pandas
```

### Connecting to R2 Data Catalog

```python
from pyiceberg.catalog.rest import RestCatalog

catalog = RestCatalog(
    name="my_catalog",
    warehouse="$WAREHOUSE",
    uri="$CATALOG_URI",
    token="$API_TOKEN",
)
```

### Creating Namespaces and Tables

```python
import pyarrow as pa

# Create namespace
catalog.create_namespace_if_not_exists("my_namespace")

# Create table from PyArrow schema
schema = pa.schema([
    ("id", pa.int64()),
    ("name", pa.string()),
    ("amount", pa.float64()),
])

table = catalog.create_table(
    ("my_namespace", "my_table"),
    schema=schema,
)
```

### Loading Data

```python
# Create PyArrow table
data = pa.table({
    "id": [1, 2, 3],
    "name": ["Alice", "Bob", "Charlie"],
    "amount": [80.0, 92.5, 88.0],
})

# Append data
table.append(data)

# Read data back
result = table.scan().to_arrow()
print(result.to_pandas())
```

### Listing and Loading Existing Tables

```python
# List namespaces
namespaces = catalog.list_namespaces()

# List tables in a namespace
tables = catalog.list_tables("my_namespace")

# Load existing table
table = catalog.load_table(("my_namespace", "my_table"))
```

---

## 8. Querying with R2 SQL

R2 SQL is a serverless, distributed query engine (built on Apache DataFusion). It queries Iceberg tables stored in R2 Data Catalog. **Read-only.** Supports JOINs, subqueries, window functions, and multi-table queries.

### Via Wrangler CLI

```bash
# Set auth token
export WRANGLER_R2_SQL_AUTH_TOKEN=$API_TOKEN

# Query
npx wrangler r2 sql query "$WAREHOUSE" \
  "SELECT category, COUNT(*) AS cnt FROM my_namespace.my_table GROUP BY category ORDER BY cnt DESC LIMIT 10"
```

### Via REST API (Python)

```python
import requests, time

ACCOUNT_ID = "$ACCOUNT_ID"
BUCKET = "$BUCKET_NAME"
API_URL = f"https://api.sql.cloudflarestorage.com/api/v1/accounts/{ACCOUNT_ID}/r2-sql/query/{BUCKET}"

HEADERS = {
    "Authorization": f"Bearer $API_TOKEN",
    "Content-Type": "application/json",
    "cf-kirby-execution-mode": "ddf",    # ALWAYS include this header
}

def r2sql(query, retries=3):
    """Execute R2 SQL query with retry logic for transient errors."""
    for attempt in range(retries):
        try:
            resp = requests.post(
                API_URL, headers=HEADERS,
                json={"query": query}, timeout=180
            )
            if resp.status_code == 200:
                body = resp.json()
                return body["result"]["rows"], body["result"]["metrics"]
            if resp.status_code in (500, 502, 503) and attempt < retries - 1:
                time.sleep(3)
                continue
            return None, resp.json()
        except requests.exceptions.Timeout:
            if attempt < retries - 1:
                time.sleep(3)
                continue
            return None, {"error": "timeout"}
    return None, {"error": "max retries"}

# Usage
rows, metrics = r2sql("""
    SELECT category, COUNT(*) AS cnt, AVG(amount) AS avg_amount
    FROM my_namespace.my_table
    GROUP BY category
    ORDER BY cnt DESC
    LIMIT 10
""")
```

### Via REST API (curl)

```bash
curl -X POST \
  "https://api.sql.cloudflarestorage.com/api/v1/accounts/$ACCOUNT_ID/r2-sql/query/$BUCKET_NAME" \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  -H "cf-kirby-execution-mode: ddf" \
  -d '{"query": "SELECT COUNT(*) AS total FROM my_namespace.my_table"}'
```

### Response Format

Success:
```json
{
  "success": true,
  "result": {
    "request_id": "dqe-prod-01EXAMPLE",
    "schema": [
      {"name": "category", "descriptor": {"type": {"name": "string"}, "nullable": false}},
      {"name": "cnt", "descriptor": {"type": {"name": "int64"}, "nullable": false}}
    ],
    "rows": [
      {"category": "Electronics", "cnt": 12345},
      {"category": "Books", "cnt": 9876}
    ],
    "metrics": {
      "r2_requests_count": 5,
      "files_scanned": 29,
      "bytes_scanned": 12345678,
      "cache_hits": 0
    }
  }
}
```

Error:
```json
{
  "success": false,
  "errors": [{"code": 40003, "message": "unsupported feature: OFFSET clause is not supported"}]
}
```

### Critical R2 SQL Rules

1. **ALWAYS include `cf-kirby-execution-mode: ddf` header.** Without it, you get a legacy backend missing most functions and features.
2. **ALWAYS implement retries** (2-3 attempts, 3-second delay). The distributed engine occasionally returns 500/502/503 on first attempt. This is expected.
3. **Partitioned tables recommended.** Unpartitioned tables are supported for small datasets (<1000 files), but partitioned tables perform better at scale.
4. **Default LIMIT is 500.** Maximum LIMIT is 10,000.

---

## 9. R2 SQL Complete Reference

### Supported SQL Syntax

```sql
-- Full query structure
SELECT [DISTINCT] column_list | expression | aggregation_function
FROM namespace_name.table_name
[JOIN namespace_name.table_name ON condition]
[WHERE conditions]
[GROUP BY column_list]
[HAVING conditions]
[ORDER BY expression [ASC | DESC]]
[LIMIT number]

-- JOINs (all types supported)
SELECT columns
FROM namespace.table1 alias1
[INNER | LEFT | RIGHT | FULL OUTER | CROSS] JOIN namespace.table2 alias2
  ON alias1.column = alias2.column
[WHERE conditions]

-- Implicit join
SELECT columns
FROM namespace.table1 alias1, namespace.table2 alias2
WHERE alias1.column = alias2.column

-- Multi-way joins (3+ tables)
SELECT z.domain, h.method, f.action, COUNT(*) AS cnt
FROM namespace.zones z
INNER JOIN namespace.http_requests h ON z.zone_id = h.zone_id
INNER JOIN namespace.firewall_events f ON z.zone_id = f.zone_id
GROUP BY z.domain, h.method, f.action
ORDER BY cnt DESC
LIMIT 20

-- Subqueries (IN, EXISTS, scalar, derived tables)
SELECT * FROM namespace.table1
WHERE id IN (SELECT id FROM namespace.table2 WHERE condition)

SELECT * FROM namespace.table1 t1
WHERE EXISTS (SELECT 1 FROM namespace.table2 t2 WHERE t2.id = t1.id)

SELECT col1, (SELECT COUNT(*) FROM namespace.table2 t2 WHERE t2.id = t1.id) AS cnt
FROM namespace.table1 t1

-- Derived tables (subqueries in FROM)
SELECT sub.domain, sub.total
FROM (
    SELECT domain, COUNT(*) AS total
    FROM namespace.zones z
    INNER JOIN namespace.http_requests h ON z.zone_id = h.zone_id
    GROUP BY domain
) sub
WHERE sub.total > 1000

-- CTEs (can reference different tables, include JOINs)
WITH cte_name AS (
    SELECT ... FROM namespace.table WHERE ...
)
SELECT ... FROM cte_name

-- Multi-table CTEs with JOINs
WITH top_zones AS (
    SELECT zone_id, COUNT(*) AS req_count
    FROM namespace.http_requests
    GROUP BY zone_id
    ORDER BY req_count DESC LIMIT 50
),
zone_threats AS (
    SELECT zone_id, COUNT(*) AS threat_count
    FROM namespace.firewall_events
    WHERE risk_score > 0.5
    GROUP BY zone_id
)
SELECT tz.zone_id, tz.req_count, COALESCE(zt.threat_count, 0) AS threats
FROM top_zones tz
LEFT JOIN zone_threats zt ON tz.zone_id = zt.zone_id
ORDER BY tz.req_count DESC LIMIT 20

-- Window functions
SELECT domain, plan,
    ROW_NUMBER() OVER (PARTITION BY plan ORDER BY domain) AS rn
FROM namespace.zones
LIMIT 10

-- Schema discovery
SHOW DATABASES;
SHOW NAMESPACES;
SHOW TABLES IN namespace_name;
DESCRIBE namespace_name.table_name;

-- Execution plan
EXPLAIN SELECT ...;
EXPLAIN FORMAT JSON SELECT ...;
```

### What Does NOT Work

| Feature | Error / Behavior | Workaround |
|---|---|---|
| OFFSET | "unsupported feature: OFFSET clause" | Use cursor-based pagination with WHERE + ORDER BY |
| UNION / INTERSECT / EXCEPT | "sql parser error: Expected: end of statement, found: UNION" | Run separate queries, combine client-side |
| LATERAL derived tables | Not supported | Subqueries in FROM cannot reference columns from other tables in the same FROM |
| ARRAY_AGG / STRING_AGG | Blocked (memory safety) | No alternative in R2 SQL |
| INSERT / UPDATE / DELETE | "only read-only queries" | Use PySpark or PyIceberg |
| CREATE / DROP / ALTER | "only read-only queries" | Use PySpark, PyIceberg, or wrangler |
| UNNEST / PIVOT / UNPIVOT | Not supported | — |
| SELECT without FROM | "query must reference at least one table" | Must reference a table |

### What IS Now Supported (Previously Unavailable)

| Feature | Added | Notes |
|---|---|---|
| **JOINs** (INNER, LEFT, RIGHT, FULL OUTER, CROSS, implicit) | May 2026 | Multi-way joins (3+ tables) also supported |
| **Subqueries** (IN, NOT IN, EXISTS, NOT EXISTS, scalar, derived tables) | May 2026 | Derived tables can be joined with other derived tables |
| **SELECT DISTINCT** | May 2026 | Works on all column types |
| **COUNT(DISTINCT col)** | May 2026 | Works; use `approx_distinct()` for better performance on large datasets |
| **Window functions** (ROW_NUMBER, RANK, etc. with OVER/PARTITION BY) | May 2026 | — |
| **Multi-table CTEs** | May 2026 | CTEs can reference different tables and include JOINs |
| **JSON functions** | Apr 2026 | `json_get_str`, `json_get_int`, `json_get_bool`, `json_contains`, etc. |
| **EXPLAIN FORMAT JSON** | Apr 2026 | Returns structured JSON for programmatic analysis |
| **Unpartitioned tables** | Apr 2026 | Supported for tables with <1000 files; partitioning still recommended at scale |

### Expressions

```sql
-- Literals
SELECT 42 AS int_val, 3.14 AS float_val, 'hello' AS str_val, TRUE AS bool_val

-- Arithmetic: +, -, *, /, %
SELECT amount * 1.1 AS with_tax, amount % 10 AS remainder

-- String concatenation
SELECT first_name || ' ' || last_name AS full_name

-- CASE WHEN (searched)
SELECT CASE WHEN amount > 1000 THEN 'high' WHEN amount > 100 THEN 'medium' ELSE 'low' END AS tier

-- CASE (simple)
SELECT CASE region WHEN 'North' THEN 'N' WHEN 'South' THEN 'S' ELSE 'Other' END AS code

-- Type casting
SELECT CAST(amount AS INT), TRY_CAST(val AS INT), amount::INT

-- EXTRACT
SELECT EXTRACT(YEAR FROM ts) AS yr, EXTRACT(MONTH FROM ts) AS mo

-- Comparisons: =, !=, <>, <, >, <=, >=
-- Null checks: IS NULL, IS NOT NULL
-- Boolean checks: IS TRUE, IS FALSE, IS UNKNOWN
-- Range: BETWEEN ... AND ..., NOT BETWEEN
-- List: IN ('a', 'b'), NOT IN (...)
-- Pattern: LIKE, NOT LIKE, ILIKE, NOT ILIKE, SIMILAR TO
-- Logical: AND, OR, NOT
```

### 33 Aggregate Functions

**Basic (6):** `COUNT(*)`, `COUNT(column)`, `SUM`, `AVG`/`mean`, `MIN`, `MAX`

**Approximate (5):**
- `approx_percentile_cont(col, percentile)` — T-Digest, 0.0-1.0
- `approx_percentile_cont_with_weight(col, weight_col, percentile)` — weighted
- `approx_median(col)` — equivalent to approx_percentile_cont(col, 0.5)
- `approx_distinct(col)` — HyperLogLog
- `approx_top_k(col, k)` — returns JSON array of `[{"value": ..., "count": ...}]`

**Statistical (16):** `var`/`var_samp`, `var_pop`, `stddev`/`stddev_samp`, `stddev_pop`, `covar_samp`/`covar`, `covar_pop`, `corr`, `regr_slope`, `regr_intercept`, `regr_count`, `regr_r2`, `regr_avgx`, `regr_avgy`, `regr_sxx`, `regr_syy`, `regr_sxy`

**Bitwise (3):** `bit_and`, `bit_or`, `bit_xor`

**Boolean (2):** `bool_and`, `bool_or`

**Positional (2):** `first_value(col ORDER BY ...)`, `last_value(col ORDER BY ...)`

### 173+ Scalar Functions (Categorized)

**Core:** `nullif`, `coalesce`, `nvl`/`ifnull`, `nvl2`, `greatest`, `least`, `arrow_typeof`, `arrow_cast`, `named_struct`, `get_field`, `struct`/`row`

**Datetime:** `current_date`/`today`, `current_time`, `now`/`current_timestamp`, `date_part`/`datepart`/`extract`, `date_trunc`/`datetrunc`, `date_bin`, `from_unixtime`, `make_date`, `make_time`, `to_char`/`date_format`, `to_date`, `to_timestamp`, `to_timestamp_seconds`/`millis`/`micros`/`nanos`, `to_unixtime`, `to_local_time`, `to_time`

**Math:** `abs`, `ceil`, `floor`, `round`, `trunc`, `sqrt`, `cbrt`, `power`/`pow`, `exp`, `ln`, `log`, `log2`, `log10`, `sin`, `cos`, `tan`, `asin`, `acos`, `atan`, `atan2`, `sinh`, `cosh`, `tanh`, `acosh`, `asinh`, `atanh`, `cot`, `degrees`, `radians`, `pi`, `random`, `factorial`, `gcd`, `lcm`, `signum`, `isnan`, `iszero`, `nanvl`

**String:** `ascii`, `bit_length`, `btrim`/`trim`, `chr`, `concat`, `concat_ws`, `contains`, `ends_with`, `levenshtein`, `lower`, `ltrim`, `octet_length`, `repeat`, `replace`, `rtrim`, `split_part`, `starts_with`, `to_hex`, `upper`, `uuid`

**Unicode:** `character_length`/`length`/`char_length`, `find_in_set`, `initcap`, `left`, `lpad`, `reverse`, `right`, `rpad`, `strpos`/`instr`/`position`, `substr`/`substring`, `substr_index`/`substring_index`, `translate`

**Regex:** `regexp_count`, `regexp_instr`, `regexp_like`, `regexp_match`, `regexp_replace`

**Crypto:** `digest`, `md5`, `sha224`, `sha256`, `sha384`, `sha512`

**Encoding:** `encode`, `decode` (base64)

**JSON:** `json_get_str(col, key, ...)`, `json_get_int(col, key, ...)`, `json_get_float(col, key, ...)`, `json_get_bool(col, key, ...)`, `json_contains(col, key)`, `json_length(col)`

> JSON functions accept variadic path arguments for nested access: `json_get_int(doc, 'user', 'profile', 'level')` extracts `doc.user.profile.level`.

**Array (46):** `make_array`, `array_to_string`, `string_to_array`, `range`, `generate_series`, `array_dims`, `cardinality`, `array_ndims`, `array_append`, `array_prepend`, `array_concat`, `array_except`, `array_element`, `array_pop_back`, `array_pop_front`, `array_slice`, `array_any_value`, `array_has`, `array_has_all`, `array_has_any`, `empty`, `array_length`, `flatten`, `array_max`, `array_min`, `array_sort`, `array_repeat`, `array_resize`, `array_reverse`, `array_distinct`, `array_intersect`, `array_union`, `array_position`, `array_positions`, `array_remove`, `array_remove_all`, `array_remove_n`, `array_replace`, `array_replace_n`, `array_replace_all`, and more

**Map (4 working):** `map`, `map_keys`, `map_values`, `map_extract`

> **BUG:** `map_entries()` fails on stored map columns (error 80001). Use `map_keys()`, `map_values()`, or `map_extract()` instead.

**Window Functions:** `ROW_NUMBER()`, `RANK()`, `DENSE_RANK()`, `NTILE()`, `LAG()`, `LEAD()`, `FIRST_VALUE()`, `LAST_VALUE()` with `OVER (PARTITION BY ... ORDER BY ...)`

### Data Types

| Type | Description | Example |
|---|---|---|
| integer | Whole numbers | 1, 42, -10 |
| float | Decimal numbers | 1.5, 3.14 |
| string | Text values | 'hello', 'GET' |
| boolean | True/false | true, false |
| timestamp | RFC3339 | '2025-09-24T01:00:00Z' |
| date | Date values | '2025-09-24' |
| struct | Named fields | `struct_col['field']` |
| array | Ordered list (1-indexed) | `array_col[1]` |
| map | Key-value pairs | `map_keys(map_col)` |

---

## 10. Complex Types (Structs, Arrays, Maps)

### Creating Tables with Complex Types (PySpark)

```python
spark.sql("""
CREATE TABLE my_namespace.events_complex (
    __ingest_ts     TIMESTAMP,
    event_id        STRING,

    -- Struct
    pricing         STRUCT<price: DOUBLE, discount: DOUBLE, is_free: BOOLEAN>,

    -- Array
    tags            ARRAY<STRING>,
    scores          ARRAY<DOUBLE>,

    -- Map
    metadata        MAP<STRING, STRING>,

    -- Nested: struct containing array
    details         STRUCT<name: STRING, categories: ARRAY<STRING>>,

    -- Array of structs
    line_items      ARRAY<STRUCT<sku: STRING, qty: INT, price: DOUBLE>>
) PARTITIONED BY (days(__ingest_ts))
""")
```

### Populating Complex Types from Flat Tables

```python
spark.sql("""
INSERT INTO my_namespace.events_complex
SELECT
    __ingest_ts,
    event_id,
    named_struct('price', price, 'discount', discount_pct, 'is_free', is_free) AS pricing,
    split(tags_csv, ',') AS tags,
    array(CAST(score1 AS DOUBLE), CAST(score2 AS DOUBLE)) AS scores,
    map('source', source, 'region', COALESCE(region, 'unknown')) AS metadata,
    named_struct('name', name, 'categories', split(categories_csv, ',')) AS details,
    NULL AS line_items
FROM my_namespace.events_flat
""")
```

### Querying Complex Types in R2 SQL

**Structs** — bracket notation or `get_field()`:
```sql
SELECT pricing['price'] AS price, get_field(pricing, 'discount') AS disc
FROM my_namespace.events_complex
WHERE pricing['price'] > 50
LIMIT 10
```

**Arrays** — 1-indexed:
```sql
SELECT tags[1] AS first_tag, array_length(tags) AS num_tags,
       array_to_string(tags, ', ') AS all_tags
FROM my_namespace.events_complex
LIMIT 10
```

**Maps** — use `map_keys`, `map_values`, `map_extract`:
```sql
-- DO NOT use map_entries() on stored columns — it fails with error 80001
SELECT map_keys(metadata) AS keys,
       map_values(metadata) AS vals,
       map_extract(metadata, 'source') AS src
FROM my_namespace.events_complex
LIMIT 10
```

**Structs in GROUP BY, aggregation, ORDER BY:**
```sql
SELECT pricing['is_free'] AS free,
       COUNT(*) AS cnt,
       AVG(pricing['price']) AS avg_price
FROM my_namespace.events_complex
GROUP BY pricing['is_free']
ORDER BY cnt DESC
```

---

## 11. Worker Patterns

### Dashboard Worker Querying R2 SQL

```typescript
interface Env {
  ACCOUNT_ID: string;
  BUCKET: string;
  R2_SQL_TOKEN: string;
}

async function queryR2SQL(env: Env, query: string): Promise<any> {
  const url = `https://api.sql.cloudflarestorage.com/api/v1/accounts/${env.ACCOUNT_ID}/r2-sql/query/${env.BUCKET}`;

  for (let attempt = 0; attempt < 3; attempt++) {
    const resp = await fetch(url, {
      method: "POST",
      headers: {
        "Authorization": `Bearer ${env.R2_SQL_TOKEN}`,
        "Content-Type": "application/json",
        "cf-kirby-execution-mode": "ddf",
      },
      body: JSON.stringify({ query }),
    });

    if (resp.ok) {
      const data: any = await resp.json();
      return data.result;
    }

    if ([500, 502, 503].includes(resp.status) && attempt < 2) {
      await new Promise(r => setTimeout(r, 3000));
      continue;
    }

    throw new Error(`R2 SQL error: ${resp.status} ${await resp.text()}`);
  }
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);

    if (url.pathname === "/api/analytics") {
      const result = await queryR2SQL(env, `
        SELECT category, COUNT(*) AS cnt, round(AVG(amount), 2) AS avg_amount
        FROM my_namespace.my_table
        GROUP BY category
        ORDER BY cnt DESC
        LIMIT 10
      `);
      return Response.json(result.rows);
    }

    return new Response("Not found", { status: 404 });
  },
};
```

Store secrets:
```bash
npx wrangler secret put R2_SQL_TOKEN
npx wrangler secret put ACCOUNT_ID
npx wrangler secret put BUCKET
```

### Worker Sending Events to Pipeline

wrangler.jsonc:
```jsonc
{
  "name": "my-collector",
  "pipelines": [
    {"stream": "<STREAM_ID>", "binding": "EVENT_STREAM"}
  ],
  "triggers": {
    "crons": ["*/5 * * * *"]
  }
}
```

Worker:
```typescript
export default {
  async scheduled(event: ScheduledEvent, env: Env, ctx: ExecutionContext) {
    // Collect data from external API
    const resp = await fetch("https://api.example.com/data");
    const items: any[] = await resp.json();

    // Transform into event schema
    const events = items.map(item => ({
      event_id: crypto.randomUUID(),
      timestamp: new Date().toISOString(),
      category: item.type,
      amount: item.value,
    }));

    // Send to pipeline
    await env.EVENT_STREAM.send(events);
  },

  async fetch(request: Request, env: Env): Promise<Response> {
    return new Response("OK");
  },
};
```

### Typed Pipeline Bindings

After creating a pipeline with a schema, run `npx wrangler types` to generate TypeScript types for your pipeline bindings:

```typescript
// Generated in worker-configuration.d.ts
declare namespace Cloudflare {
  type MyStreamRecord = {
    event_id: string;
    amount?: number;
    category?: string;
  };
  interface Env {
    EVENT_STREAM: import("cloudflare:pipelines").Pipeline<Cloudflare.MyStreamRecord>;
  }
}
```

---

## 12. Table Maintenance and Compaction

### Why Maintenance Matters

Query performance depends on file count more than row count. A table with 200 small files takes 4-9 seconds per query. After compaction to 10 large files, the same data queries in 1-3 seconds.

### Automatic Maintenance (Recommended)

R2 Data Catalog provides automatic compaction and snapshot expiration:

```bash
# Enable catalog-level compaction (all tables)
npx wrangler r2 bucket catalog compaction enable $BUCKET_NAME \
  --target-size 128 \
  --token $API_TOKEN

# Enable for a specific table
npx wrangler r2 bucket catalog compaction enable $BUCKET_NAME my_namespace my_table \
  --target-size 256

# Enable snapshot expiration
npx wrangler r2 bucket catalog snapshot-expiration enable $BUCKET_NAME \
  --token $API_TOKEN \
  --older-than-days 7 \
  --retain-last 10

# Disable if needed
npx wrangler r2 bucket catalog compaction disable $BUCKET_NAME
npx wrangler r2 bucket catalog snapshot-expiration disable $BUCKET_NAME
```

**Target file size guidance:**
| Workload | Recommended Target |
|---|---|
| Latency-sensitive queries | 64-128 MB |
| Streaming ingest | 128-256 MB |
| OLAP / large scans | 256-512 MB |

**Current limitations (open beta):**
- Compacts up to 2 GB worth of files per hour per table
- Only Parquet format supported
- Min target: 64 MB, Max target: 512 MB

> **Snapshot expiration now removes unreferenced data files** (as of April 2026). Previously, snapshot expiration only cleaned up metadata files (manifests, manifest lists). Now, when a snapshot is expired, any data files no longer referenced by retained snapshots are automatically deleted from R2 storage. This eliminates the need for manual `remove_orphan_files` operations in most cases.

### Manual Maintenance via PySpark

```python
# Rewrite manifests (metadata compaction)
spark.sql("CALL r2dc.system.rewrite_manifests(table => 'my_namespace.my_table')")

# Expire old snapshots
spark.sql("""
CALL r2dc.system.expire_snapshots(
    table => 'my_namespace.my_table',
    older_than => TIMESTAMP '2026-02-01 00:00:00.000000'
)
""")

# Remove orphan files (REQUIRES S3 credentials — vended credentials won't work)
spark.sql("""
CALL r2dc.system.remove_orphan_files(
    table => 'my_namespace.my_table',
    older_than => TIMESTAMP '2026-02-28 00:00:00.000000'
)
""")
```

### Maintenance via API

```bash
# Update compaction settings
curl -s -X POST \
  "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/r2-catalog/$BUCKET_NAME/maintenance-configs" \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"compaction": {"state": "enabled", "target_size_mb": "256"}}'

# Disable snapshot expiration for a specific table
curl -s -X POST \
  "https://api.cloudflare.com/client/v4/accounts/$ACCOUNT_ID/r2-catalog/$BUCKET_NAME/namespaces/my_namespace/tables/my_table/maintenance-configs" \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"snapshot_expiration": {"state": "disabled"}}'
```

---

## 13. Observability and Monitoring

### Pipelines Metrics (GraphQL Analytics API)

> **Token scope:** The same R2 API token used for pipelines and R2 SQL works for GraphQL Analytics. No additional scopes are needed. The Cloudflare GraphQL API also accepts global API keys (`X-Auth-Email` + `X-Auth-Key` headers) as an alternative to Bearer tokens.

```bash
curl -X POST "https://api.cloudflare.com/client/v4/graphql" \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "query": "query { viewer { accounts(filter: {accountTag: \"'$ACCOUNT_ID'\"}) { pipelinesSinkAdaptiveGroups(filter: {sinkId: \"SINK-UUID-WITH-DASHES\", datetime_geq: \"2026-03-01T00:00:00Z\"}, limit: 10) { sum { recordsWritten bytesWritten filesWritten rowGroupsWritten uncompressedBytesWritten } dimensions { datetime pipelineId sinkId } } } } }"
  }'
```

**Available datasets:**

| Dataset | What It Shows | Sum Fields | Dimension Fields |
|---|---|---|---|
| `pipelinesIngestionAdaptiveGroups` | Records/bytes ingested into streams | `ingestedRecords`, `ingestedBytes` | `datetime`, `pipelineId` |
| `pipelinesOperatorAdaptiveGroups` | Records/bytes processed by pipelines, decode errors | `recordsIn`, `bytesIn`, `decodeErrors` | `datetime`, `pipelineId`, `streamId` |
| `pipelinesDeliveryAdaptiveGroups` | Bytes delivered to sinks | `deliveredBytes` | `datetime`, `pipelineId` |
| `pipelinesSinkAdaptiveGroups` | Records/bytes/files written to sinks | `recordsWritten`, `bytesWritten`, `filesWritten`, `rowGroupsWritten`, `uncompressedBytesWritten` | `datetime`, `pipelineId`, `sinkId` |
| `pipelinesUserErrorsAdaptiveGroups` | Schema validation failures (dropped events) | `count` | `datetime`, `errorType`, `errorFamily`, `pipelineId` |
| `pipelinesUserErrorsAdaptive` | Detailed error descriptions (last 24h only) | — | `datetime`, `errorDetails`, `errorFamily`, `errorType`, `pipelineId`, `sampleInterval` |

> **All dimension types also include `date`, `datetimeHour`, and `datetimeMinute` variants** for time-based grouping.

**Error types tracked:** `missing_field`, `type_mismatch`, `parse_failure`, `null_value`

> **Sink IDs require UUID format with dashes for GraphQL**, but wrangler may show them without dashes. Manually insert dashes: `b909fe6e544844abbd63f6dcbc81d602` → `b909fe6e-5448-44ab-bd63-f6dcbc81d602`

**Example: Check ingestion metrics for a pipeline:**
```bash
curl -X POST "https://api.cloudflare.com/client/v4/graphql" \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "query": "query { viewer { accounts(filter: {accountTag: \"'$ACCOUNT_ID'\"}) { pipelinesIngestionAdaptiveGroups(filter: {pipelineId: \"PIPELINE-UUID-WITH-DASHES\", datetime_geq: \"2026-03-01T00:00:00Z\"}, limit: 10) { sum { ingestedRecords ingestedBytes } dimensions { datetimeHour } } } } }"
  }'
```

### R2 Data Catalog Metrics (GraphQL Analytics API)

R2 Data Catalog exposes two GraphQL datasets for monitoring catalog operations and table maintenance:

**`r2CatalogDataOperationsAdaptiveGroups`** — Tracks Iceberg REST API requests:

| Metric | Field | Aggregation | Description |
|---|---|---|---|
| Request count | `count` | count | Total REST API requests |
| Request body bytes | `requestBodyBytes` | sum | Total bytes in request bodies |
| Request duration | `requestDurationMs` | sum, avg, quantiles | Duration in milliseconds |

**Dimensions:** `warehouseName`, `operation` (e.g., `load-table`, `list-namespaces`, `commit-table`), `namespaceName`, `tableName`, `httpStatus`, `datetime`, `date`, `datetimeHour`, `datetimeMinute`, `datetimeFiveMinutes`, `datetimeFifteenMinutes`

**`r2CatalogTableMaintenanceAdaptiveGroups`** — Tracks compaction and snapshot expiration jobs:

| Metric | Field | Aggregation | Description |
|---|---|---|---|
| Job count | `count` | count | Total maintenance jobs |
| Files processed | `filesProcessed` | sum | Input files processed |
| Files output | `filesOutput` | sum | Output files created |
| Input bytes | `inputBytes` | sum | Bytes read by jobs |
| Output bytes | `outputBytes` | sum | Bytes written by jobs |
| Job duration | `jobDurationMs` | sum, avg, quantiles | Duration in milliseconds |

**Example: Query catalog operations by warehouse:**
```bash
curl -X POST "https://api.cloudflare.com/client/v4/graphql" \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "query": "query { viewer { accounts(filter: {accountTag: \"'$ACCOUNT_ID'\"}) { r2CatalogDataOperationsAdaptiveGroups(filter: {warehouseName: \"'$BUCKET_NAME'\", datetime_geq: \"2026-06-01T00:00:00Z\"}, limit: 10) { count dimensions { operation datetimeHour } } } } }"
  }'
```

**Dashboard metrics:** The R2 Data Catalog dashboard **Metrics** tab displays five charts: Bytes Compacted, Files Compacted, Catalog Requests, Storage Size, and Snapshots Expired.

### R2 SQL Per-Query Metrics

Every R2 SQL response includes:
```json
"metrics": {
  "r2_requests_count": 5,
  "files_scanned": 29,
  "bytes_scanned": 12345678,
  "cache_hits": 0
}
```

> **Note:** There is no dedicated R2 SQL GraphQL analytics dataset. R2 SQL observability comes only from per-query response metrics. The `r2OperationsAdaptiveGroups` dataset tracks R2 bucket operations (reads/writes), not SQL queries specifically.

Use `EXPLAIN SELECT ...` or `EXPLAIN FORMAT JSON SELECT ...` for execution plans showing predicate pushdown and file pruning. `EXPLAIN FORMAT JSON` returns structured JSON for programmatic analysis and observability integrations.

### Monitoring Silent Failures

> **Silent data loss can occur.** If a Pipeline sink's target bucket is deleted or its token expires, events are accepted by the stream but silently lost. The only clue: `recordsWritten > 0` but `filesWritten = 0` in sink metrics.

**Always verify:**
1. Data appears in R2 bucket within the roll interval
2. Sink metrics show `filesWritten > 0`
3. R2 SQL queries return expected row counts

---

## 14. End-to-End Architecture Patterns

### Pattern A: Streaming Analytics Dashboard

```
External APIs → Collector Worker (Cron) → Pipeline (Stream→Sink) → R2 (Iceberg) → Dashboard Worker → R2 SQL
```

**Steps:**
1. Create R2 bucket + enable catalog (Section 3)
2. Create pipeline with schema (Section 5)
3. Create Collector Worker with Cron Trigger + Pipeline binding (Section 11)
4. Create Dashboard Worker querying R2 SQL (Section 11)
5. Enable compaction (Section 12)

### Pattern B: Batch ETL + Analytics

```
CSV/Parquet/DB → PySpark (load + transform) → R2 (Iceberg) → R2 SQL or Spark queries
```

**Steps:**
1. Create R2 bucket + enable catalog (Section 3)
2. Create namespace + partitioned table via PySpark (Section 6)
3. Load data via PySpark (Section 6)
4. Query via R2 SQL (Section 8) or Spark for JOINs
5. Enable compaction (Section 12)

### Pattern C: Multi-Source Data Lake

```
Source A → Pipeline A ──┐
Source B → Pipeline B ──┼→ R2 Bucket (multiple Iceberg tables) → R2 SQL (JOINs)
Source C → PySpark    ──┘                                       → Spark (write-back)
Logpush  → Pipeline D──┘                                       → DuckDB / Trino / Snowflake
```

**Steps:**
1. Create R2 bucket + enable catalog
2. Create multiple pipelines writing to different namespace.table combinations
3. Optionally configure Logpush with Pipelines destination for Cloudflare logs
4. Load batch data via PySpark into additional tables
5. Query across tables with R2 SQL JOINs
6. Use Spark/DuckDB/Trino for write-back operations or complex ETL (connect to catalog URI)

### Pattern D: Cloudflare Logs Analytics

```
Cloudflare Edge → Logpush → Pipelines (transform SQL) → R2 (Iceberg) → R2 SQL queries
```

**Steps:**
1. Create R2 bucket + enable catalog (Section 3)
2. Configure Logpush with Pipelines destination via Dashboard or API
3. Define SQL transforms to filter, reshape, or redact log fields (Section 5)
4. Query logs with R2 SQL, including JOINs across log datasets (Section 8)
5. Build Dashboard Worker for real-time log analytics (Section 11)

### Connecting External Engines

Any Iceberg-compatible engine can read/write the same tables using:
- **Catalog URI:** `https://catalog.cloudflarestorage.com/$ACCOUNT_ID/$BUCKET_NAME`
- **Warehouse:** `$ACCOUNT_ID_$BUCKET_NAME`
- **Token:** Your API token
- **Protocol:** Iceberg REST Catalog

---

## 15. Pricing

All three products have published pricing. **Billing is not yet enabled — Cloudflare will provide at least 30 days notice before charging.**

### Pipelines Pricing

| Dimension | Workers Free | Workers Paid |
|---|---|---|
| **Streams (ingress)** | Unlimited | Unlimited (free) |
| **SQL transforms** | 1 GB / month included | 50 GB / month included, then $0.04 / GB |
| **Sinks — JSON** | 1 GB / month included | 50 GB / month included, then $0.03 / GB |
| **Sinks — Parquet / Iceberg** | 1 GB / month included | 50 GB / month included, then $0.06 / GB |

> Sink egress is measured on uncompressed data. SQL transform pricing covers stateless transforms only (filter, reshape, unnest, cast, compute). Future stateful operations (aggregations, joins) may be priced separately.

### R2 SQL Pricing

| Dimension | Free Plan | Paid Plan |
|---|---|---|
| **Data scanned** | 1 GB / month | 10 GB / month included, then $0.0025 / GB ($2.50 / TB) |

- Data scanned = compressed bytes read from R2 storage (matches on-disk Parquet file sizes)
- Minimum per query: 10 MB
- `EXPLAIN`, `SHOW`, `DESCRIBE` are free (no data scanned)
- Failed queries (syntax errors, system errors caught before/during execution) are not charged

### R2 Data Catalog Pricing

| Dimension | Free Tier | Price |
|---|---|---|
| **Catalog operations** | 1M ops / month | $9.00 / million operations |
| **Compaction — data processed** | 10 GB / month | $0.005 / GB |
| **Compaction — objects processed** | 1M objects / month | $2.00 / million objects |

> Catalog operations include metadata requests like creating tables, reading table metadata, and updating properties. Compaction charges apply only when automatic compaction is enabled.

Standard R2 storage and operations charges apply separately to all products.

---

## 16. Critical Gotchas (Read Before Building)

### Pipelines

| # | Gotcha | Impact |
|---|---|---|
| 1 | **Everything is immutable after creation.** Cannot modify stream schema, pipeline SQL, or sink config. | Must delete and recreate. Plan schema carefully. |
| 2 | **Sinks cannot target existing tables.** | Sink creates its own table. Use PySpark to write to existing tables. |
| 3 | **Silent data loss on sink failures.** Deleted bucket or expired token = events accepted but lost. | Monitor `filesWritten` in sink metrics. |
| 4 | **Data visibility delay: ~5 minutes** (default 300s roll interval). First flush takes 3-7 min even with short roll intervals due to pipeline warm-up. | For testing, set `--roll-interval 10` (creates many small files). See "Verifying Pipeline Health" in Section 5. |
| 5 | **Pipelines adds `__ingest_ts` automatically.** | Do not define it in your schema. It appears as a TIMESTAMP column partitioned by day. |
| 6 | **Stream, sink, and pipeline names must use underscores** (`my_stream`, `my_sink`, `my_pipeline`); bucket names use hyphens (`my-bucket`). | Inconsistent naming rules across resource types. |
| 7 | **`wrangler pipelines delete` defaults to "no" non-interactively.** | Use REST API `DELETE` for automation. |
| 8 | **REST API sink field names differ from CLI flags.** | See the table in Section 5. `r2_data_catalog` vs `r2-data-catalog`, `table_name` vs `table`, `token` vs `catalog-token`. |
| 9 | **Schema validation is deferred.** Invalid events are accepted but silently dropped during processing. | Monitor errors via GraphQL `pipelinesUserErrorsAdaptiveGroups`. |
| 10 | **Metrics take 5-10 minutes to populate** after pipeline creation. | Don't panic if metrics are empty immediately. |
| 11 | **Wrangler binding field renamed from `pipeline` to `stream`** (June 2026). | Old `"pipeline"` field is deprecated but still accepted. Update configs to use `"stream"`. |
| 12 | **Pipelines is a native Logpush destination.** | Can ingest `http_requests`, `firewall_events`, `dns_logs`, and `workers_trace_events` datasets. |
| 13 | **Terraform resources available** for Pipelines. | `cloudflare_pipeline_stream`, `cloudflare_pipeline_sink`, `cloudflare_pipeline`. |

### R2 SQL

| # | Gotcha | Impact |
|---|---|---|
| 14 | **ALWAYS use `cf-kirby-execution-mode: ddf` header.** | Without it, you get a legacy backend missing most functions and features. |
| 15 | **Partition tables with >1000 files.** | Unpartitioned tables now work for small datasets. For large tables (>1000 files), always `PARTITIONED BY (days(...))`. |
| 16 | **ALWAYS implement retries** (2-3 attempts, 3s delay). | 500/502/503 on first attempt is normal for the distributed engine. |
| 17 | **`map_entries()` fails on stored map columns** (error 80001). | Use `map_keys()`, `map_values()`, `map_extract()` instead. |
| 18 | **JOINs, subqueries, window functions, DISTINCT all work now** (as of May 2026). | Previous single-table limitation is gone. Multi-table queries are fully supported. |
| 19 | **Multi-way JOINs on large tables may exceed resource limits.** | Use WHERE filters to reduce intermediate result sizes. Join through dimension tables rather than cross-joining large fact tables. Be cautious with `COUNT(DISTINCT)` across multi-way joins. |
| 20 | **Default LIMIT is 500, max is 10,000.** | Use cursor-based pagination with WHERE + ORDER BY for larger result sets. |
| 21 | **`now()` / `current_time()` quantized to 10ms** boundaries. | Security measure, not a bug. |
| 22 | **R2 SQL requires `WRANGLER_R2_SQL_AUTH_TOKEN` env var for wrangler CLI.** | Does not use the OAuth session from `wrangler login`. |
| 23 | **Performance depends on file count.** 200 small files = 4-9s/query; 10 compacted files = 1-3s. | Enable compaction. |
| 24 | **UNION / INTERSECT / EXCEPT not supported.** | Run separate queries and combine results client-side. |
| 25 | **OFFSET not supported.** | Use cursor-based pagination with WHERE + ORDER BY. |

### PySpark / Iceberg

| # | Gotcha | Impact |
|---|---|---|
| 26 | **Orphan file removal requires S3 credentials.** Vended credentials produce `NoAuthWithAWSException`. | Include S3 access/secret keys in Spark config for orphan removal. Note: snapshot expiration now automatically removes unreferenced data files, reducing the need for manual orphan cleanup. |
| 27 | **First Spark session startup: ~30-60s** for JAR downloads. | Cached after first run. |
| 28 | **Iceberg version must be `1.6.1`** | Must match what R2 Data Catalog supports. |
| 29 | **`X-Iceberg-Access-Delegation: vended-credentials` is required.** | Without it, catalog authentication fails. |

### R2 Data Catalog API

| # | Gotcha | Impact |
|---|---|---|
| 30 | **Nested namespace separator in URLs is `%1F`** (Unit Separator). | Not `/` or `.` — use `parent%1Fchild` in URL paths. |
| 31 | **Compaction requires a stored credential.** | Must call the credential endpoint to store an API token for compaction to use. The new dashboard setup wizard creates this automatically. |
| 32 | **Compaction runs up to 2 GB per hour per table** during open beta. | Large backlogs of small files take time to compact. |
| 33 | **Snapshot expiration now removes data files** (as of April 2026). | Previously only cleaned metadata. Now handles both metadata and data file cleanup automatically. |

---

*End of Cloudflare Data Platform Skill — Last updated June 2026*
