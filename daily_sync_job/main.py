"""
@file main.py
@brief Cloud Run Job for daily incremental sync to Discovery Engine

@details Simple flow:
  1. Read from pending_changes view (PENDING records in changed_articles_log)
  2. Batch into groups of 100 URIs (DE limit per call)
  3. Each task submits its batch to DE
  4. Update changed_articles_log status to SUBMITTED
  5. Update article_hashes with new content hash

Usage:
  # Deploy
  gcloud run jobs deploy pmc-daily-sync \
    --source=. \
    --region=us-central1 \
    --project=gps-gemini-for-government-1582 \
    --memory=1Gi \
    --cpu=1 \
    --task-timeout=600 \
    --max-retries=0
  
  # Execute (tasks = ceil(pending_count / 100))
  gcloud run jobs execute pmc-daily-sync \
    --region=us-central1 \
    --tasks=<N> \
    --parallelism=<N>

@author williszhang@
@date 2026-01-14
"""

import os
import json
import time
import sys
from datetime import datetime, timezone
from typing import List, Dict
import requests
from google.auth import default
from google.auth.transport.requests import Request
from google.cloud import bigquery

# Configuration
PROJECT_ID = os.getenv("PROJECT_ID", "gps-gemini-for-government-1582")
LOCATION = os.getenv("DE_LOCATION", "us")
DATA_STORE_ID = os.getenv("DATA_STORE_ID", "pmc-articles")
BUCKET_NAME = os.getenv("BUCKET_NAME", "gps-gemini-for-government-1582-pmc-articles")
DATASET = os.getenv("DATASET", "pmc_articles")

# Cloud Run Job task info
TASK_INDEX = int(os.environ.get("CLOUD_RUN_TASK_INDEX", 0))
TASK_COUNT = int(os.environ.get("CLOUD_RUN_TASK_COUNT", 1))

# DE limits
DE_URI_LIMIT = 100  # Max URIs per import call


def log(msg: str, level: str = "INFO"):
    """Structured logging for Cloud Run."""
    print(json.dumps({
        "severity": level,
        "message": msg,
        "task_index": TASK_INDEX,
        "timestamp": datetime.now(timezone.utc).isoformat()
    }), flush=True)


def get_access_token() -> str:
    """Get OAuth2 access token for API calls."""
    credentials, _ = default()
    credentials.refresh(Request())
    return credentials.token


def get_pending_pmc_ids(bq_client: bigquery.Client) -> List[Dict]:
    """
    Get list of PENDING PMC IDs from pending_changes view.
    Returns list of dicts with pmc_id, new_hash, detected_date.
    """
    query = f"""
    SELECT pmc_id, new_hash, detected_date
    FROM `{PROJECT_ID}.{DATASET}.pending_changes`
    ORDER BY pmc_id
    """
    
    result = bq_client.query(query).result()
    records = [{"pmc_id": row.pmc_id, "new_hash": row.new_hash, 
                "detected_date": str(row.detected_date)} for row in result]
    log(f"Found {len(records)} pending articles to sync")
    return records


def create_batches(records: List[Dict], batch_size: int = DE_URI_LIMIT) -> List[List[Dict]]:
    """Split records into batches of batch_size."""
    batches = []
    for i in range(0, len(records), batch_size):
        batches.append(records[i:i + batch_size])
    return batches


def import_uris(uris: List[str], access_token: str) -> Dict:
    """Submit a batch of explicit URIs to Discovery Engine."""
    url = (
        f"https://{LOCATION}-discoveryengine.googleapis.com/v1alpha/"
        f"projects/{PROJECT_ID}/locations/{LOCATION}/collections/default_collection/"
        f"dataStores/{DATA_STORE_ID}/branches/default_branch/documents:import"
    )
    
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json",
        "x-goog-user-project": PROJECT_ID
    }
    
    body = {
        "gcsSource": {
            "inputUris": uris,
            "dataSchema": "content"
        },
        "reconciliationMode": "INCREMENTAL"
    }
    
    log(f"Submitting {len(uris)} URIs to DE")
    
    response = requests.post(url, headers=headers, json=body, timeout=300)
    
    if response.status_code == 200:
        result = response.json()
        operation_id = result.get("name", "")
        log(f"Submitted: operation={operation_id.split('/')[-1]}")
        return {"success": True, "operation_id": operation_id}
    else:
        log(f"Submit FAILED: {response.status_code} - {response.text[:500]}", "ERROR")
        return {"success": False, "error": response.text}


def update_changed_articles_log(bq_client: bigquery.Client, pmc_ids: List[str], 
                                 status: str, operation_id: str = None):
    """Update status in changed_articles_log for processed records."""
    if not pmc_ids:
        return
    
    op_id_sql = f"'{operation_id}'" if operation_id else "NULL"
    
    query = f"""
    UPDATE `{PROJECT_ID}.{DATASET}.changed_articles_log`
    SET 
        status = '{status}',
        processed_at = CURRENT_TIMESTAMP(),
        de_operation_id = {op_id_sql}
    WHERE pmc_id IN UNNEST(@pmc_ids)
      AND status = 'PENDING'
    """
    
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ArrayQueryParameter("pmc_ids", "STRING", pmc_ids)
        ]
    )
    
    bq_client.query(query, job_config=job_config).result()
    log(f"Updated changed_articles_log: {len(pmc_ids)} records -> {status}")


def update_article_hashes(bq_client: bigquery.Client, records: List[Dict]):
    """
    Update article_hashes table with new content hashes.
    This marks these articles as synced.
    """
    if not records:
        return
    
    pmc_ids = [r["pmc_id"] for r in records]
    sync_timestamp = datetime.now(timezone.utc).isoformat()
    
    query = f"""
    MERGE `{PROJECT_ID}.{DATASET}.article_hashes` T
    USING (
        SELECT 
            pmc_id,
            content_hash,
            TIMESTAMP('{sync_timestamp}') as last_synced,
            CAST(last_updated AS TIMESTAMP) as source_last_updated,
            title
        FROM `{PROJECT_ID}.{DATASET}.current_hashes`
        WHERE pmc_id IN UNNEST(@pmc_ids)
    ) S
    ON T.pmc_id = S.pmc_id
    WHEN MATCHED THEN
        UPDATE SET 
            content_hash = S.content_hash,
            last_synced = S.last_synced,
            source_last_updated = S.source_last_updated,
            title = S.title
    WHEN NOT MATCHED THEN
        INSERT (pmc_id, content_hash, last_synced, source_last_updated, title)
        VALUES (S.pmc_id, S.content_hash, S.last_synced, S.source_last_updated, S.title)
    """
    
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ArrayQueryParameter("pmc_ids", "STRING", pmc_ids)
        ]
    )
    
    bq_client.query(query, job_config=job_config).result()
    log(f"Updated article_hashes for {len(pmc_ids)} articles")


def main():
    bq_client = bigquery.Client(project=PROJECT_ID)
    
    # Get all pending records and create batches
    all_records = get_pending_pmc_ids(bq_client)
    
    if not all_records:
        log("No pending articles to sync. Exiting.")
        return
    
    batches = create_batches(all_records, DE_URI_LIMIT)
    total_batches = len(batches)
    
    log(f"Total pending: {len(all_records)}, Batches: {total_batches}, This task: {TASK_INDEX}")
    
    # Validate task assignment
    if TASK_INDEX >= total_batches:
        log(f"Task {TASK_INDEX} has no batch (only {total_batches} batches). Exiting.")
        return
    
    # Get this task's batch
    batch_records = batches[TASK_INDEX]
    batch_pmc_ids = [r["pmc_id"] for r in batch_records]
    batch_uris = [f"gs://{BUCKET_NAME}/articles/{pmc_id}.json" for pmc_id in batch_pmc_ids]
    
    log(f"Task {TASK_INDEX}/{total_batches}: Processing {len(batch_pmc_ids)} articles")
    
    # Stagger startup to avoid rate limits
    stagger_delay = TASK_INDEX * 2
    if stagger_delay > 0:
        log(f"Stagger delay: {stagger_delay}s")
        time.sleep(stagger_delay)
    
    access_token = get_access_token()
    
    # Submit to DE
    result = import_uris(batch_uris, access_token)
    
    if not result["success"]:
        # Mark as FAILED in changed_articles_log
        update_changed_articles_log(bq_client, batch_pmc_ids, "FAILED")
        log(f"FAILED to submit: {result.get('error')}", "ERROR")
        sys.exit(1)
    
    operation_id = result["operation_id"]
    
    # Mark as SUBMITTED in changed_articles_log
    update_changed_articles_log(bq_client, batch_pmc_ids, "SUBMITTED", operation_id)
    
    # Update article_hashes with new content hashes
    update_article_hashes(bq_client, batch_records)
    
    log(f"SUCCESS: Task {TASK_INDEX} complete ({len(batch_pmc_ids)} articles synced)")


if __name__ == "__main__":
    main()
