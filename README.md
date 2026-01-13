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
│     (38 batches)    │                                   │  Import to DE       │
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

# 4. Deploy and run import job
cd import_job
gcloud run jobs deploy pmc-import-job --source=. --region=us-central1 \
  --memory=1Gi --cpu=1 --task-timeout=3600 --max-retries=10 --tasks=38 --parallelism=1
gcloud run jobs execute pmc-import-job --region=us-central1

# 5. Check progress (re-run job until all 38 batches SUCCESS)
bq query "SELECT COUNT(*) as completed FROM pmc_articles.import_batch_status WHERE status='SUCCESS'"
```

---

## Phase 1: Prerequisites & Setup

### Enable APIs

```bash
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
  --project=wz-capricorn-adk
```

### Grant IAM Permissions

```bash
PROJECT_ID="wz-capricorn-adk"
PROJECT_NUMBER=$(gcloud projects describe $PROJECT_ID --format='value(projectNumber)')

# Cloud Run Job needs Discovery Engine access
gcloud projects add-iam-policy-binding $PROJECT_ID \
  --member="serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com" \
  --role="roles/discoveryengine.admin"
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

### Deploy the Remote Function

```bash
cd bq_remote_function
./deploy.sh
```

This creates:
- Cloud Function: `pmc-write-to-gcs`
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
- 38 total batches cover all 2.15M files

### Prefix Distribution (verified via BigQuery)

| Prefix Type | Prefixes | Files per prefix | Strategy |
|-------------|----------|------------------|----------|
| PMC10x, PMC11x, PMC12x | 30 (6-char) | 20K-57K each | 2 per batch |
| PMC13-PMC99 | 87 (5-char) | 4K-25K each | 4 per batch |
| PMC2x | 1 (4-char) | 44K | 1 batch |

**Total: 38 batches**, all under 100K files each.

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

### Deploy Import Job

```bash
cd import_job

gcloud run jobs deploy pmc-import-job \
  --source=. \
  --region=us-central1 \
  --project=wz-capricorn-adk \
  --memory=1Gi \
  --cpu=1 \
  --task-timeout=3600 \
  --max-retries=10 \
  --tasks=38 \
  --parallelism=1
```

**Why parallelism=1?** Rate limits. Discovery Engine has API rate limits that cause failures with parallel requests.

**Why max-retries=10?** Transient failures happen. Retries + idempotent INCREMENTAL mode = eventual success.

### Execute Import Job

```bash
gcloud run jobs execute pmc-import-job \
  --region=us-central1 \
  --project=wz-capricorn-adk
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

The job is **idempotent** - it skips already-successful batches. Keep running until all 38 succeed:

```bash
# Check if complete
bq query --project_id=wz-capricorn-adk --use_legacy_sql=false \
  "SELECT COUNT(*) as completed FROM pmc_articles.import_batch_status WHERE status='SUCCESS'"

# If < 38, re-run
gcloud run jobs execute pmc-import-job --region=us-central1 --project=wz-capricorn-adk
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
   - INCREMENTAL = same `pmc_id` gets replaced (no duplicates)
4. **Hash table updated** with new content hashes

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
│   ├── main.py                        # Cloud Run Job (38 batches, uses wildcards)
│   ├── Procfile
│   └── requirements.txt
├── export_changes/                    # PHASE 4: Daily sync export
│   ├── main.py                        # Cloud Function for change detection
│   └── requirements.txt
├── workflows/
│   └── pmc_sync_workflow.yaml         # Daily sync orchestration
└── scripts/
    ├── initial_wildcard_import.py     # Local test script for wildcards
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
Discovery Engine's `reconciliationMode: "INCREMENTAL"` uses document `id` as unique key. Same ID = replace. This makes imports idempotent (safe to retry).

### Why BQ Batch Tracking?
- Cloud Run Jobs retry up to 10 times, but failures can still happen
- BQ table records SUCCESS/FAILED per batch
- Job skips successful batches on re-run
- Keep re-running until all 38 batches succeed = guaranteed complete

### Why BQ Remote Function for Export?
- BigQuery handles parallelization automatically
- Much faster than serial Cloud Function calls
- 2.15M exports in ~30-60 minutes

---

## Monitoring & Troubleshooting

### Check Discovery Engine Document Count

```bash
curl -s -H "Authorization: Bearer $(gcloud auth print-access-token)" \
  "https://us-discoveryengine.googleapis.com/v1alpha/projects/wz-capricorn-adk/locations/us/collections/default_collection/dataStores/pmc-articles" \
  | jq '.documentCount'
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
| `pmc_articles.import_batch_status` | Tracks which import batches (0-37) have succeeded |
| `pmc_articles.current_hashes` (view) | Computes current MD5 hashes from source |
| `pmc_articles.changed_articles` (view) | Finds articles that need sync |

---

## Estimated Timeline

| Phase | Duration | Notes |
|-------|----------|-------|
| Phase 1: Setup | 15 min | APIs, IAM, Datastore |
| Phase 2: GCS Export | 30-60 min | BQ Remote Function, parallel |
| Phase 3: DE Import | 2-4 hours | 38 batches, 1 at a time |
| Phase 4: Daily Sync | Ongoing | Automated at 3 AM UTC |
