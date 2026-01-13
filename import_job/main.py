"""
@file main.py
@brief Cloud Run Job for importing PMC articles to Discovery Engine using wildcards

@details Each task imports ONE batch of wildcard patterns (2 prefixes ~80K files each).
  - Total: 38 tasks (15 for PMC10-12, 23 for rest)
  - Each batch is under 100K files (DE limit)
  - Uses INCREMENTAL mode (safe to re-run)
  - Polls until complete, exits 1 on failure (triggers retry)

Deploy:
  gcloud run jobs deploy pmc-import-job \
    --source=. --region=us-central1 --project=wz-capricorn-adk \
    --memory=1Gi --cpu=1 --task-timeout=3600 --max-retries=5 \
    --tasks=38 --parallelism=1

Execute:
  gcloud run jobs execute pmc-import-job --region=us-central1 --project=wz-capricorn-adk

@author williszhang@
@date 2026-01-12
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
PROJECT_ID = os.getenv("PROJECT_ID", "wz-capricorn-adk")
LOCATION = os.getenv("DE_LOCATION", "us")
DATA_STORE_ID = os.getenv("DATA_STORE_ID", "pmc-articles")
BUCKET_NAME = os.getenv("BUCKET_NAME", f"{PROJECT_ID}-pmc-articles")

# Cloud Run Job task info
TASK_INDEX = int(os.environ.get("CLOUD_RUN_TASK_INDEX", 0))
TASK_COUNT = int(os.environ.get("CLOUD_RUN_TASK_COUNT", 1))

# Batches: each is (prefix1, prefix2) to keep under 100K files per request
# 6-char prefixes for PMC10*, PMC11*, PMC12* (max 57K each) - paired = ~80K
BATCHES = [
    # Task 0-14: PMC10x, PMC11x, PMC12x (6-char, 2 per batch)
    ("PMC100", "PMC101"),  # 0
    ("PMC102", "PMC103"),  # 1
    ("PMC104", "PMC105"),  # 2
    ("PMC106", "PMC107"),  # 3
    ("PMC108", "PMC109"),  # 4
    ("PMC110", "PMC111"),  # 5
    ("PMC112", "PMC113"),  # 6
    ("PMC114", "PMC115"),  # 7
    ("PMC116", "PMC117"),  # 8
    ("PMC118", "PMC119"),  # 9
    ("PMC120", "PMC121"),  # 10
    ("PMC122", "PMC123"),  # 11
    ("PMC124", "PMC125"),  # 12
    ("PMC126", "PMC127"),  # 13
    ("PMC128", "PMC129"),  # 14
    
    # Task 15-37: Other PMC* (5-char, 4 per batch ~80K)
    ("PMC13", "PMC14", "PMC15", "PMC16"),  # 15
    ("PMC17", "PMC18", "PMC19", "PMC20"),  # 16
    ("PMC21", "PMC22", "PMC23", "PMC24"),  # 17
    ("PMC25", "PMC26", "PMC27", "PMC28"),  # 18
    ("PMC29", "PMC30", "PMC31", "PMC32"),  # 19
    ("PMC33", "PMC34", "PMC35", "PMC36"),  # 20
    ("PMC37", "PMC38", "PMC39", "PMC40"),  # 21
    ("PMC41", "PMC42", "PMC43", "PMC44"),  # 22
    ("PMC45", "PMC46", "PMC47", "PMC48"),  # 23
    ("PMC49", "PMC50", "PMC51", "PMC52"),  # 24
    ("PMC53", "PMC54", "PMC55", "PMC56"),  # 25
    ("PMC57", "PMC58", "PMC59", "PMC60"),  # 26
    ("PMC61", "PMC62", "PMC63", "PMC64"),  # 27
    ("PMC65", "PMC66", "PMC67", "PMC68"),  # 28
    ("PMC69", "PMC70", "PMC71", "PMC72"),  # 29
    ("PMC73", "PMC74", "PMC75", "PMC76"),  # 30
    ("PMC77", "PMC78", "PMC79", "PMC80"),  # 31
    ("PMC81", "PMC82", "PMC83", "PMC84"),  # 32
    ("PMC85", "PMC86", "PMC87", "PMC88"),  # 33
    ("PMC89", "PMC90", "PMC91", "PMC92"),  # 34
    ("PMC93", "PMC94", "PMC95", "PMC96"),  # 35
    ("PMC97", "PMC98", "PMC99"),           # 36
    ("PMC2",),                              # 37 - PMC2* alone (44K)
]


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


def import_batch(prefixes: tuple, access_token: str) -> Dict:
    """Submit a batch of wildcard patterns to Discovery Engine."""
    uris = [f"gs://{BUCKET_NAME}/articles/{p}*.json" for p in prefixes]
    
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
    
    log(f"Submitting: {prefixes} -> {len(uris)} wildcard patterns")
    
    response = requests.post(url, headers=headers, json=body, timeout=300)
    
    if response.status_code == 200:
        result = response.json()
        operation_id = result.get("name", "")
        log(f"Submitted: operation={operation_id.split('/')[-1]}")
        return {"success": True, "operation_id": operation_id}
    else:
        log(f"Submit FAILED: {response.status_code} - {response.text[:500]}", "ERROR")
        return {"success": False, "error": response.text}


def poll_operation(operation_id: str, access_token: str, timeout_seconds: int = 3000) -> Dict:
    """Poll a DE operation until complete or timeout."""
    url = f"https://{LOCATION}-discoveryengine.googleapis.com/v1alpha/{operation_id}"
    headers = {
        "Authorization": f"Bearer {access_token}",
        "x-goog-user-project": PROJECT_ID
    }
    
    start_time = time.time()
    poll_interval = 30
    
    while time.time() - start_time < timeout_seconds:
        try:
            response = requests.get(url, headers=headers, timeout=60)
            if response.status_code == 200:
                result = response.json()
                if result.get("done", False):
                    if "error" in result:
                        return {"done": True, "success": False, "error": result["error"]}
                    
                    metadata = result.get("metadata", {})
                    success_count = int(metadata.get("successCount", 0))
                    failure_count = int(metadata.get("failureCount", 0))
                    return {
                        "done": True, 
                        "success": failure_count == 0,
                        "successCount": success_count,
                        "failureCount": failure_count
                    }
                else:
                    elapsed = int(time.time() - start_time)
                    log(f"Processing... ({elapsed}s)")
            else:
                log(f"Poll error: {response.status_code}", "WARNING")
        except Exception as e:
            log(f"Poll exception: {e}", "WARNING")
        
        time.sleep(poll_interval)
    
    return {"done": False, "success": False, "error": "Timeout"}


def check_batch_completed(bq_client: bigquery.Client, batch_id: int) -> bool:
    """Check if batch already completed successfully."""
    query = f"""
    SELECT COUNT(*) as cnt
    FROM `{PROJECT_ID}.pmc_articles.import_batch_status`
    WHERE batch_id = {batch_id} AND status = 'SUCCESS'
    """
    try:
        result = list(bq_client.query(query).result())
        return result[0].cnt > 0
    except Exception:
        return False  # Table may not exist yet


def record_batch_status(bq_client: bigquery.Client, batch_id: int, status: str, 
                        success_count: int = 0, error: str = None):
    """Record batch completion status to BQ for tracking."""
    query = f"""
    MERGE `{PROJECT_ID}.pmc_articles.import_batch_status` t
    USING (SELECT {batch_id} as batch_id) s
    ON t.batch_id = s.batch_id
    WHEN MATCHED THEN UPDATE SET 
        status = '{status}',
        success_count = {success_count},
        error = {f"'{error[:500]}'" if error else 'NULL'},
        updated_at = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT (batch_id, status, success_count, error, updated_at)
        VALUES ({batch_id}, '{status}', {success_count}, {f"'{error[:500]}'" if error else 'NULL'}, CURRENT_TIMESTAMP())
    """
    try:
        bq_client.query(query).result()
    except Exception as e:
        log(f"Failed to record status: {e}", "WARNING")


def main():
    if TASK_INDEX >= len(BATCHES):
        log(f"Task {TASK_INDEX} has no batch (only {len(BATCHES)} batches). Exiting.")
        return
    
    batch = BATCHES[TASK_INDEX]
    bq_client = bigquery.Client(project=PROJECT_ID)
    
    # Check if already completed - skip if so (idempotent)
    if check_batch_completed(bq_client, TASK_INDEX):
        log(f"Task {TASK_INDEX} already completed. Skipping.")
        return
    
    log(f"Starting task {TASK_INDEX}/{len(BATCHES)}: {batch}")
    
    access_token = get_access_token()
    
    # Submit batch
    result = import_batch(batch, access_token)
    
    if not result["success"]:
        record_batch_status(bq_client, TASK_INDEX, "FAILED", error=result.get("error", ""))
        log(f"Task {TASK_INDEX} FAILED to submit: {result.get('error')}", "ERROR")
        sys.exit(1)
    
    # Poll for completion
    operation_id = result["operation_id"]
    poll_result = poll_operation(operation_id, access_token)
    
    if poll_result.get("success"):
        record_batch_status(bq_client, TASK_INDEX, "SUCCESS", poll_result.get("successCount", 0))
        log(f"Task {TASK_INDEX} SUCCESS: {poll_result.get('successCount', 0)} docs imported")
    else:
        record_batch_status(bq_client, TASK_INDEX, "FAILED", error=str(poll_result))
        log(f"Task {TASK_INDEX} FAILED: {poll_result}", "ERROR")
        sys.exit(1)


if __name__ == "__main__":
    main()
