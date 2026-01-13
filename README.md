# PMC Articles Discovery Engine Datastore

Syncs 2.15M PubMed Central articles from BigQuery to Vertex AI Search (Discovery Engine) with daily incremental updates.

## Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                     BigQuery Public Dataset                                  │
│        bigquery-public-data.pmc_open_access_commercial.articles              │
│                        (~2.26 million articles)                              │
└─────────────────────────────────────┬───────────────────────────────────────┘
                                      │
      ┌───────────────────────────────┴───────────────────────────────┐
      │                                                               │
      ▼                                                               ▼
┌─────────────────────┐                                   ┌─────────────────────┐
│  INITIAL LOAD       │                                   │  DAILY SYNC         │
│  (one-time)         │                                   │  (automated)        │
│                     │                                   │                     │
│  1. BQ Remote Func  │                                   │  Cloud Scheduler    │
│     exports to GCS  │                                   │  ↓ (3 AM UTC)       │
│     (2.15M files)   │                                   │  Cloud Workflow     │
│                     │                                   │  ↓                  │
│  2. Cloud Run Job   │                                   │  export_changes     │
│     imports to DE   │                                   │  ↓                  │
│     (41 batches)    │                                   │  Import to DE       │
└─────────────────────┘                                   └─────────────────────┘
                                      │
                                      ▼
                      ┌───────────────────────────────┐
                      │    Discovery Engine Datastore  │
                      │    pmc-articles                │
                      │    (semantic search ready)     │
                      └───────────────────────────────┘
```

---

## Quick Start (TL;DR)

```bash
# 1. Run SQL to create tables
bq query --use_legacy_sql=false < sql/create_hash_tracking_table.sql

# 2. Export articles to GCS (see Phase 2)

# 3. Create batch tracking table (CRITICAL!)
bq query --use_legacy_sql=false "
CREATE TABLE IF NOT EXISTS \`wz-capricorn-adk.pmc_articles.import_batch_status\` (
  batch_id INT64,
  status STRING,
  success_count INT64,
  error STRING,
  updated_at TIMESTAMP
)"

# 4. Deploy and run import job (SAFER settings!)
cd import_job
gcloud run jobs deploy pmc-import-job --source=. --region=us-central1 \
  --memory=1Gi --cpu=1 --task-timeout=3600 \
  --max-retries=1 --tasks=41 --parallelism=10
gcloud run jobs execute pmc-import-job --region=us-central1

# 5. Check progress (re-run job until all 41 batches SUCCESS)
bq query "SELECT COUNT(*) as completed FROM pmc_articles.import_batch_status WHERE status='SUCCESS'"
```

---

## ⚠️ CRITICAL LESSONS LEARNED

### Discovery Engine Rate Limits

| Setting | WRONG ❌ | RIGHT ✅ | Why |
|---------|----------|----------|-----|
| `parallelism` | 41 | **5-10** | 41 parallel imports overwhelms DE indexing |
| `max-retries` | 10 | **1-2** | Each retry creates a new DE operation → pile-up |

**What happens with wrong settings:**
- 41 parallel tasks hit DE simultaneously
- DE can't index fast enough → "temporarily exhausted" errors
- Each task retries 10 times → 410 duplicate operations queued!
- Massive indexing backlog, hours to clear

**Correct approach:**
- Low parallelism (5-10) prevents overwhelming DE
- Low retries (1-2) prevents operation pile-up
- Job is idempotent (BQ tracking) - just re-run to catch failures

### Batch Size Matters

**PMC116-124 are 46K-57K files EACH.** They cannot be paired!

| Prefix | Files | Can Pair? |
|--------|-------|-----------|
| PMC100-115 | 18K-24K | ✅ Yes (2 per batch) |
| PMC116-124 | 46K-57K | ❌ No (each alone) |
| PMC125-129 | 27K-33K | ✅ Yes (combine) |
| PMC13-99 | 4K-24K | ✅ Yes (4 per batch) |

---

## Phase 1: Prerequisites & Setup

### Enable APIs

```bash
PROJECT_ID="your-project-id"

gcloud services enable \
  discoveryengine.googleapis.com \
  cloudfunctions.googleapis.com \
  cloudbuild.googleapis.com \
  run.googleapis.com \
  workflows.googleapis.com \
  cloudscheduler.googleapis.com \
  bigquery.googleapis.com \
  bigqueryconnection.googleapis.com \
  storage.googleapis.com \
  --project=$PROJECT_ID
```

### Grant IAM Permissions

⚠️ **IMPORTANT: Enterprise/Government Project Considerations**

In enterprise or government GCP projects, organization policies often **block unauthenticated Cloud Functions**. This means:
- `--allow-unauthenticated` flag is **not allowed**
- Cloud Functions require authenticated invocation
- Service accounts calling functions need explicit **Cloud Run Invoker** permission

#### Complete IAM Permission Matrix

| # | Service Account | Role | Purpose | When to Grant |
|---|-----------------|------|---------|---------------|
| 1 | `{PROJECT_NUMBER}-compute@developer.gserviceaccount.com` | `roles/discoveryengine.admin` | Cloud Run Job imports to Discovery Engine | Phase 1 Setup |
| 2 | `{PROJECT_NUMBER}-compute@developer.gserviceaccount.com` | `roles/storage.objectCreator` | Cloud Function writes to GCS bucket | Phase 1 Setup |
| 3 | `{PROJECT_NUMBER}-compute@developer.gserviceaccount.com` | `roles/bigquery.dataEditor` | Cloud Run Job writes to batch tracking table | Phase 1 Setup |
| 4 | BQ Connection SA (auto-created) | `roles/run.invoker` | BQ Remote Function calls Cloud Function | Phase 2 (after BQ Connection created) |
| 5 | `{PROJECT_NUMBER}-compute@developer.gserviceaccount.com` | `roles/run.invoker` | Workflow calls export function | Phase 4 Setup |
| 6 | `{PROJECT_NUMBER}-compute@developer.gserviceaccount.com` | `roles/workflows.invoker` | Scheduler triggers Workflow | Phase 4 Setup |

#### Step-by-Step IAM Setup

```bash
PROJECT_ID="your-project-id"
PROJECT_NUMBER=$(gcloud projects describe $PROJECT_ID --format='value(projectNumber)')

# =============================================================================
# PHASE 1 IAM BINDINGS (run during initial setup)
# =============================================================================

# 1. Compute SA → Discovery Engine Admin (for Cloud Run Job importing to DE)
gcloud projects add-iam-policy-binding $PROJECT_ID \
  --member="serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com" \
  --role="roles/discoveryengine.admin"

# 2. Compute SA → Storage Object Creator (for Cloud Function writing to GCS)
gcloud projects add-iam-policy-binding $PROJECT_ID \
  --member="serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com" \
  --role="roles/storage.objectCreator"

# 3. Compute SA → BigQuery Data Editor (for Cloud Run Job writing batch status)
gcloud projects add-iam-policy-binding $PROJECT_ID \
  --member="serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com" \
  --role="roles/bigquery.dataEditor"

# =============================================================================
# PHASE 2 IAM BINDINGS (run after BQ Connection is created - see deploy.sh)
# =============================================================================

# 4. BQ Connection SA → Cloud Run Invoker
# This is handled automatically by deploy.sh in bq_remote_function/

# =============================================================================
# PHASE 4 IAM BINDINGS (run during daily sync setup)
# =============================================================================

# 5. Compute SA → Cloud Run Invoker (for Workflow calling export function)
gcloud projects add-iam-policy-binding $PROJECT_ID \
  --member="serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com" \
  --role="roles/run.invoker"

# 6. Compute SA → Workflows Invoker (for Scheduler triggering Workflow)
gcloud projects add-iam-policy-binding $PROJECT_ID \
  --member="serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com" \
  --role="roles/workflows.invoker"
```

#### BQ Remote Function Authentication Flow

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  BigQuery Query                                                              │
│  SELECT pmc_articles.write_article_to_gcs(...)                              │
└─────────────────────────┬───────────────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  BQ Connection (CLOUD_RESOURCE type)                                         │
│  Has its own service account: bq-abc123@gcp-sa-bigquery...                  │
│  This SA needs: roles/run.invoker                                            │
└─────────────────────────┬───────────────────────────────────────────────────┘
                          │ Authenticated HTTP call
                          ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  Cloud Function Gen2 (backed by Cloud Run)                                   │
│  Deployed WITHOUT --allow-unauthenticated                                    │
│  Verifies caller has run.invoker permission                                  │
└─────────────────────────┬───────────────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  GCS Bucket                                                                  │
│  Function's SA (compute@) has storage.objectCreator                          │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Create Discovery Engine Datastore

```bash
curl -X POST \
  -H "Authorization: Bearer $(gcloud auth print-access-token)" \
  -H "Content-Type: application/json" \
  -H "x-goog-user-project: wz-capricorn-adk" \
  "https://us-discoveryengine.googleapis.com/v1alpha/projects/wz-capricorn-adk/locations/us/collections/default_collection/dataStores?dataStoreId=pmc-articles" \
  -d '{
    "displayName": "PMC Articles",
    "industryVertical": "GENERIC",
    "solutionTypes": ["SOLUTION_TYPE_SEARCH"],
    "contentConfig": "CONTENT_REQUIRED",
    "documentProcessingConfig": {
      "chunkingConfig": {
        "layoutBasedChunkingConfig": {
          "chunkSize": 500,
          "includeAncestorHeadings": true
        }
      }
    }
  }'
```

### Create GCS Bucket

```bash
gsutil mb -l us gs://wz-capricorn-adk-pmc-articles
```

### Create BigQuery Dataset & Tables

Run `sql/create_hash_tracking_table.sql`:
- Creates `pmc_articles.article_hashes` table (tracks sync state)
- Creates `articles_deduped` view (dedupes source data)
- Creates `current_hashes` view (computes MD5 hashes)
- Creates `changed_articles` view (finds new/updated articles)

---

## Phase 2: Initial Export to GCS (BQ Remote Function)

The BQ Remote Function approach leverages BigQuery's parallel execution for fast export.

### Step 2.1: Deploy the Cloud Function (Authenticated)

⚠️ **Enterprise projects**: Deploy WITHOUT `--allow-unauthenticated`

```bash
cd bq_remote_function

PROJECT_ID="your-project-id"
REGION="us-central1"
FUNCTION_NAME="pmc-write-to-gcs"

# Deploy function - NO --allow-unauthenticated flag!
gcloud functions deploy ${FUNCTION_NAME} \
  --gen2 \
  --runtime=python311 \
  --region=${REGION} \
  --source=. \
  --entry-point=process_batch \
  --trigger-http \
  --memory=4096MB \
  --cpu=2 \
  --timeout=540s \
  --min-instances=10 \
  --max-instances=1000 \
  --concurrency=80 \
  --project=${PROJECT_ID}
```

### Step 2.2: Create BQ Connection

```bash
PROJECT_ID="your-project-id"
REGION="us-central1"
CONNECTION_ID="pmc-gcs-writer"

# Create BigQuery connection
bq mk --connection \
  --connection_type='CLOUD_RESOURCE' \
  --location=${REGION} \
  --project_id=${PROJECT_ID} \
  ${CONNECTION_ID}

# Get the connection's service account
BQ_SA=$(bq show --connection --format=prettyjson --location=${REGION} ${PROJECT_ID}.${REGION}.${CONNECTION_ID} | jq -r '.cloudResource.serviceAccountId')
echo "BQ Connection Service Account: ${BQ_SA}"
```

### Step 2.3: Grant Invoker Permission to BQ Connection

```bash
PROJECT_ID="your-project-id"
REGION="us-central1"
FUNCTION_NAME="pmc-write-to-gcs"

# Get BQ Connection SA from previous step, or re-fetch:
BQ_SA=$(bq show --connection --format=prettyjson --location=${REGION} ${PROJECT_ID}.${REGION}.pmc-gcs-writer | jq -r '.cloudResource.serviceAccountId')

# Grant Cloud Run Invoker to BQ Connection SA (for Gen2 functions backed by Cloud Run)
gcloud run services add-iam-policy-binding ${FUNCTION_NAME} \
  --region=${REGION} \
  --member="serviceAccount:${BQ_SA}" \
  --role="roles/run.invoker" \
  --project=${PROJECT_ID}
```

### Step 2.4: Create BQ Remote Function in SQL

```sql
-- Create the remote function in BigQuery
-- Replace PROJECT_ID, REGION, and function URL with your values

CREATE OR REPLACE FUNCTION `PROJECT_ID.pmc_articles.write_article_to_gcs`(
  pmc_id STRING,
  title STRING,
  author STRING,
  article_text STRING,
  pmid STRING,
  license STRING,
  pmc_link STRING,
  article_citation STRING,
  last_updated STRING,
  retracted STRING,
  article_file STRING
) RETURNS STRING
REMOTE WITH CONNECTION `PROJECT_ID.REGION.pmc-gcs-writer`
OPTIONS (
  endpoint = 'https://REGION-PROJECT_ID.cloudfunctions.net/pmc-write-to-gcs'
);
```

**Summary of what gets created:**
- Cloud Function: `pmc-write-to-gcs` (authenticated)
- BQ Connection: `pmc-gcs-writer`
- BQ Remote Function: `pmc_articles.write_article_to_gcs()`

### Run Initial Export

```sql
-- This exports ~2.15M articles to GCS as individual JSON files
-- Takes ~30-60 minutes with BigQuery's parallel execution
SELECT 
  pmc_articles.write_article_to_gcs(
    pmc_id, title, author, article_text, pmid, license, 
    pmc_link, article_citation, CAST(last_updated AS STRING), retracted, article_file
  ) as result,
  pmc_id
FROM (
  SELECT DISTINCT pmc_id, title, author, article_text, pmid, license,
         pmc_link, article_citation, last_updated, retracted, article_file
  FROM `bigquery-public-data.pmc_open_access_commercial.articles`
  WHERE pmc_id IS NOT NULL AND article_text IS NOT NULL
)
```

### Backfill Hash Tracking Table

```sql
-- After export, populate the tracking table
INSERT INTO `wz-capricorn-adk.pmc_articles.article_hashes` 
(pmc_id, content_hash, last_synced, source_last_updated, title)
SELECT 
  pmc_id,
  content_hash,
  CURRENT_TIMESTAMP(),
  CAST(last_updated AS TIMESTAMP),
  title
FROM `wz-capricorn-adk.pmc_articles.current_hashes`
```

---

## Phase 3: Initial Import to Discovery Engine (Wildcard Cloud Run Job)

**CRITICAL LIMITATION**: Discovery Engine has a **100K document limit per API call**.

### Why Wildcard Patterns?

With 2.15M documents, we can't import all at once. Our solution:
- Use GCS wildcard patterns like `gs://bucket/articles/PMC100*.json`
- Group files by PMC ID prefix (PMC100, PMC101, etc.)
- Each prefix < 100K files, so each wildcard import succeeds
- **41 total batches** cover all 2.15M files

### Prefix Distribution (verified via BigQuery)

| Batch | Prefixes | Files | Notes |
|-------|----------|-------|-------|
| 0-7 | PMC100-115 (pairs) | 39K-48K | Pairs of 2 |
| 8-16 | PMC116-124 | 46K-57K | **Each alone!** |
| 17 | PMC125-129 | 89K | Combined |
| 18-39 | PMC13-99, PMC2 | 4K-92K | Groups of 3-4 |

**Total: 41 batches**, all verified under 100K files each via BQ query.

### Create Batch Tracking Table (CRITICAL!)

```sql
-- This table tracks which batches have succeeded
-- The job skips already-completed batches (idempotent re-runs)
CREATE TABLE IF NOT EXISTS `wz-capricorn-adk.pmc_articles.import_batch_status` (
  batch_id INT64,
  status STRING,        -- 'SUCCESS' or 'FAILED'
  success_count INT64,  -- Documents imported
  error STRING,         -- Error message if failed
  updated_at TIMESTAMP
);
```

### Deploy Import Job (SAFE SETTINGS!)

```bash
cd import_job

gcloud run jobs deploy pmc-import-job \
  --source=. \
  --region=us-central1 \
  --project=wz-capricorn-adk \
  --memory=1Gi \
  --cpu=1 \
  --task-timeout=3600 \
  --max-retries=1 \
  --tasks=41 \
  --parallelism=10
```

⚠️ **Settings Explained:**
- `--tasks=41`: 41 batches to import
- `--parallelism=10`: Max 10 concurrent (prevents overwhelming DE)
- `--max-retries=1`: 1 retry only (prevents operation pile-up)
- `--task-timeout=3600`: 1 hour per batch (enough for ~90K files)

### Execute Import Job

```bash
gcloud run jobs execute pmc-import-job \
  --region=us-central1 \
  --project=wz-capricorn-adk \
  --async
```

### Monitor Progress

```sql
-- Check how many batches completed
SELECT 
  status, 
  COUNT(*) as count,
  SUM(success_count) as total_docs
FROM `wz-capricorn-adk.pmc_articles.import_batch_status`
GROUP BY status;

-- See which batches failed
SELECT batch_id, error, updated_at
FROM `wz-capricorn-adk.pmc_articles.import_batch_status`
WHERE status = 'FAILED'
ORDER BY batch_id;
```

### Re-run Until Complete

The job is **idempotent** - it skips already-successful batches. Keep running until all 41 succeed:

```bash
# Check if complete
bq query --project_id=wz-capricorn-adk --use_legacy_sql=false \
  "SELECT COUNT(*) as completed FROM pmc_articles.import_batch_status WHERE status='SUCCESS'"

# If < 41, re-run
gcloud run jobs execute pmc-import-job --region=us-central1 --project=wz-capricorn-adk --async
```

---

## Phase 4: Daily Incremental Sync (Automated)

### Deploy Export Changes Function

```bash
cd export_changes
gcloud functions deploy pmc-export-changes \
  --gen2 \
  --runtime=python311 \
  --region=us-central1 \
  --source=. \
  --entry-point=export_changed_articles \
  --memory=4096MB \
  --timeout=540s \
  --project=wz-capricorn-adk
```

### Deploy Status Check Function

```bash
gcloud functions deploy pmc-sync-status \
  --gen2 \
  --runtime=python311 \
  --region=us-central1 \
  --source=. \
  --entry-point=get_sync_status \
  --memory=512MB \
  --timeout=60s \
  --project=wz-capricorn-adk
```

### Deploy Workflow

```bash
gcloud workflows deploy pmc-sync \
  --location=us-central1 \
  --source=workflows/pmc_sync_workflow.yaml \
  --project=wz-capricorn-adk
```

### Create Cloud Scheduler (3 AM UTC Daily)

```bash
gcloud scheduler jobs create http pmc-daily-sync \
  --location=us-central1 \
  --schedule="0 3 * * *" \
  --uri="https://workflowexecutions.googleapis.com/v1/projects/wz-capricorn-adk/locations/us-central1/workflows/pmc-sync/executions" \
  --http-method=POST \
  --message-body='{"argument": "{}"}' \
  --oauth-service-account-email=422869413971-compute@developer.gserviceaccount.com \
  --project=wz-capricorn-adk
```

---

## How Daily Sync Works

1. **Scheduler triggers** workflow at 3 AM UTC
2. **Workflow checks** `changed_articles` view for new/updated articles
3. **If changes exist:**
   - Export function writes new JSON files to GCS
   - Workflow imports URIs to DE with `INCREMENTAL` mode
   - INCREMENTAL = same `pmc_id` gets **replaced** (updated, no duplicates)
4. **Hash table updated** with new content hashes

**About INCREMENTAL mode:**
- Same ID + same content → skips (no work)
- Same ID + different content → **replaces** (updates article)
- New ID → adds

---

## File Structure

```
pmc_articles_datastore/
├── README.md                          # This file
├── sql/
│   └── create_hash_tracking_table.sql # BQ schema for change detection
├── bq_remote_function/                # PHASE 2: Initial GCS export
│   ├── main.py                        # Cloud Function for BQ → GCS
│   ├── deploy.sh                      # Deployment script
│   └── requirements.txt
├── import_job/                        # PHASE 3: Initial DE import (WILDCARD)
│   ├── main.py                        # Cloud Run Job (41 batches, wildcards)
│   ├── Procfile
│   └── requirements.txt
├── export_changes/                    # PHASE 4: Daily sync export
│   ├── main.py                        # Cloud Function for change detection
│   └── requirements.txt
├── workflows/
│   └── pmc_sync_workflow.yaml         # Daily sync orchestration
└── scripts/
    └── query_pmc_datastore.sh         # Test search queries
```

---

## Key Design Decisions

### Why Wildcard Patterns?
- Discovery Engine limit: 100K docs per API call
- 2.15M docs can't fit in one call
- Wildcards match many files with one URI
- PMC ID prefixes create natural groupings under 100K each

### Why Content Hash?
The source `last_updated` field is unreliable (often NULL or stale). We compute `MD5(title + article_text)` to detect actual content changes.

### Why INCREMENTAL Mode?
Discovery Engine's `reconciliationMode: "INCREMENTAL"` uses document `id` as unique key. Same ID = replace. This makes imports idempotent (safe to retry) and handles updates.

### Why BQ Batch Tracking?
- Cloud Run Jobs can fail or timeout
- BQ table records SUCCESS/FAILED per batch
- Job skips successful batches on re-run
- Keep re-running until all 41 batches succeed = guaranteed complete

### Why Low Parallelism (10)?
- Discovery Engine indexing has limits
- Too many parallel imports → indexing backlog → "temporarily exhausted" errors
- 10 concurrent is a safe balance of speed vs. stability

### Why Low Max-Retries (1)?
- Each retry creates a NEW Discovery Engine operation
- With max-retries=10, a failing batch creates 10 duplicate ops
- Better to fail fast and re-run the whole job

---

## Monitoring & Troubleshooting

### Check Discovery Engine Document Count

```bash
# Via Console: Cloud Console > Discovery Engine > pmc-articles > Overview
# Shows "Number of documents: X"
```

### Check GCS File Count

```bash
gsutil ls gs://wz-capricorn-adk-pmc-articles/articles/ | wc -l
```

### Check Import Batch Status

```sql
-- All batches with status
SELECT batch_id, status, success_count, updated_at
FROM `wz-capricorn-adk.pmc_articles.import_batch_status`
ORDER BY batch_id;

-- Summary
SELECT status, COUNT(*) as batches, SUM(success_count) as docs
FROM `wz-capricorn-adk.pmc_articles.import_batch_status`
GROUP BY status;
```

### Check DE Operations (how many pending?)

```bash
curl -s -H "Authorization: Bearer $(gcloud auth print-access-token)" \
  -H "x-goog-user-project: wz-capricorn-adk" \
  "https://us-discoveryengine.googleapis.com/v1alpha/projects/wz-capricorn-adk/locations/us/collections/default_collection/dataStores/pmc-articles/branches/default_branch/operations" \
  | jq '[.operations[] | select(.done != true)] | length'
```

### Test Search Query

```bash
./scripts/query_pmc_datastore.sh "diabetes treatment"
```

### View Scheduler History

```bash
gcloud scheduler jobs describe pmc-daily-sync \
  --location=us-central1 --project=wz-capricorn-adk
```

### View Workflow Executions

```bash
gcloud workflows executions list pmc-sync \
  --location=us-central1 --project=wz-capricorn-adk
```

---

## BQ Tables Reference

| Table | Purpose |
|-------|---------|
| `pmc_articles.article_hashes` | Tracks all articles with content hash for change detection |
| `pmc_articles.import_batch_status` | Tracks which import batches (0-40) have succeeded |
| `pmc_articles.current_hashes` (view) | Computes current MD5 hashes from source |
| `pmc_articles.changed_articles` (view) | Finds articles that need sync |

---

## Estimated Timeline

| Phase | Duration | Notes |
|-------|----------|-------|
| Phase 1: Setup | 15 min | APIs, IAM, Datastore |
| Phase 2: GCS Export | 30-60 min | BQ Remote Function, parallel |
| Phase 3: DE Import | 1-2 hours | 41 batches, parallelism=10 |
| Phase 4: Daily Sync | Ongoing | Automated at 3 AM UTC |
