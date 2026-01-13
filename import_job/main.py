"""
@file main.py
@brief Cloud Run Job for importing PMC articles to Discovery Engine using wildcards

@details Each task imports ONE prefix batch (safely under 100K files).
  - Each large prefix (PMC116-127) is its own batch
  - Smaller prefixes can be paired
  - Uses INCREMENTAL mode (safe to re-run)
  - Staggered startup to avoid rate limits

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
PROJECT_ID = os.getenv("PROJECT_ID", "gps-gemini-for-government-1582")
LOCATION = os.getenv("DE_LOCATION", "us")
DATA_STORE_ID = os.getenv("DATA_STORE_ID", "pmc-articles")
# Use existing bucket with pre-exported documents
BUCKET_NAME = os.getenv("BUCKET_NAME", "gps-gemini-for-government-1582-pmc-articles")

# Cloud Run Job task info
TASK_INDEX = int(os.environ.get("CLOUD_RUN_TASK_INDEX", 0))
TASK_COUNT = int(os.environ.get("CLOUD_RUN_TASK_COUNT", 1))

# BATCHES: Each tuple contains prefixes that sum to <100K files
# Based on actual counts from BQ:
# - PMC100-115: 18K-24K each (can pair 2)
# - PMC116-124: 46K-57K each (ALONE!)
# - PMC125-129: small (combine)
# - PMC13-99: 15K-24K each (can group 4)
# - PMC2: 44K alone
BATCHES = [
    # PMC100-115: pairs of 2 (~40-48K each)
    ("PMC100", "PMC101"),  # 0: 22K+21K = 43K
    ("PMC102", "PMC103"),  # 1: 21K+23K = 44K
    ("PMC104", "PMC105"),  # 2: 22K+21K = 43K
    ("PMC106", "PMC107"),  # 3: 24K+24K = 48K
    ("PMC108", "PMC109"),  # 4: 23K+22K = 45K
    ("PMC110", "PMC111"),  # 5: 22K+21K = 43K
    ("PMC112", "PMC113"),  # 6: 24K+20K = 44K
    ("PMC114", "PMC115"),  # 7: 19K+20K = 39K
    
    # PMC116-124: EACH ALONE (46K-57K each)
    ("PMC116",),  # 8: 46K
    ("PMC117",),  # 9: 55K
    ("PMC118",),  # 10: 51K
    ("PMC119",),  # 11: 53K
    ("PMC120",),  # 12: 51K
    ("PMC121",),  # 13: 57K
    ("PMC122",),  # 14: 50K
    ("PMC123",),  # 15: 54K
    ("PMC124",),  # 16: 56K
    
    # PMC125-129: combine (33K+27K+29K+0.2K = 89K)
    ("PMC125", "PMC126", "PMC127", "PMC128", "PMC129"),  # 17: 89K
    
    # PMC13-79: groups of 4 (~60-80K each)
    ("PMC13", "PMC14", "PMC15", "PMC16"),  # 18
    ("PMC17", "PMC18", "PMC19", "PMC20"),  # 19
    ("PMC21", "PMC22", "PMC23", "PMC24"),  # 20
    ("PMC25", "PMC26", "PMC27", "PMC28"),  # 21
    ("PMC29", "PMC30", "PMC31", "PMC32"),  # 22
    ("PMC33", "PMC34", "PMC35", "PMC36"),  # 23
    ("PMC37", "PMC38", "PMC39", "PMC40"),  # 24
    ("PMC41", "PMC42", "PMC43", "PMC44"),  # 25
    ("PMC45", "PMC46", "PMC47", "PMC48"),  # 26
    ("PMC49", "PMC50", "PMC51", "PMC52"),  # 27
    ("PMC53", "PMC54", "PMC55", "PMC56"),  # 28
    ("PMC57", "PMC58", "PMC59", "PMC60"),  # 29
    ("PMC61", "PMC62", "PMC63", "PMC64"),  # 30
    ("PMC65", "PMC66", "PMC67", "PMC68"),  # 31
    ("PMC69", "PMC70", "PMC71", "PMC72"),  # 32
    ("PMC73", "PMC74", "PMC75", "PMC76"),  # 33
    ("PMC77", "PMC78", "PMC79"),           # 34: 3 prefixes
    
    # PMC80-99: groups of 4 (~75-90K each)
    ("PMC80", "PMC81", "PMC82", "PMC83"),  # 35: 76K
    ("PMC84", "PMC85", "PMC86", "PMC87"),  # 36: 83K
    ("PMC88", "PMC89", "PMC90", "PMC91"),  # 37: 85K
    ("PMC92", "PMC93", "PMC94", "PMC95"),  # 38: 89K
    ("PMC96", "PMC97", "PMC98", "PMC99"),  # 39: 92K
    
    # PMC2: alone
    ("PMC2",),  # 40: 44K
]
# Total: 41 batches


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


def check_batch_status(bq_client: bigquery.Client, batch_id: int) -> Dict:
    """
    Check if batch already completed or is in progress.
    Returns: {"status": "SUCCESS|SUBMITTED|FAILED|NONE", "operation_id": "..."}
    """
    query = f"""
    SELECT status, COALESCE(error, '') as operation_id
    FROM `{PROJECT_ID}.pmc_articles.import_batch_status`
    WHERE batch_id = {batch_id}
    ORDER BY updated_at DESC
    LIMIT 1
    """
    try:
        result = list(bq_client.query(query).result())
        if result:
            return {"status": result[0].status, "operation_id": result[0].operation_id}
        return {"status": "NONE", "operation_id": ""}
    except Exception:
        return {"status": "NONE", "operation_id": ""}  # Table may not exist yet


def record_batch_status(bq_client: bigquery.Client, batch_id: int, status: str, 
                        success_count: int = 0, error: str = None):
    """Record batch completion status to BQ for tracking."""
    error_escaped = error.replace("'", "''")[:500] if error else None
    query = f"""
    MERGE `{PROJECT_ID}.pmc_articles.import_batch_status` t
    USING (SELECT {batch_id} as batch_id) s
    ON t.batch_id = s.batch_id
    WHEN MATCHED THEN UPDATE SET 
        status = '{status}',
        success_count = {success_count},
        error = {f"'{error_escaped}'" if error_escaped else 'NULL'},
        updated_at = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT (batch_id, status, success_count, error, updated_at)
        VALUES ({batch_id}, '{status}', {success_count}, {f"'{error_escaped}'" if error_escaped else 'NULL'}, CURRENT_TIMESTAMP())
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
    
    # Check batch status for true idempotency
    batch_status = check_batch_status(bq_client, TASK_INDEX)
    
    if batch_status["status"] == "SUCCESS":
        log(f"Task {TASK_INDEX} already completed successfully. Skipping.")
        return
    
    access_token = get_access_token()
    operation_id = None
    
    if batch_status["status"] == "SUBMITTED" and batch_status["operation_id"]:
        # Resume polling existing operation instead of submitting again
        operation_id = batch_status["operation_id"]
        log(f"Task {TASK_INDEX} resuming poll for existing operation: {operation_id.split('/')[-1]}")
    else:
        # New submission - apply stagger delay
        stagger_delay = TASK_INDEX * 7
        log(f"Task {TASK_INDEX} waiting {stagger_delay}s before starting (stagger delay)...")
        time.sleep(stagger_delay)
        
        log(f"Starting task {TASK_INDEX}/{len(BATCHES)}: {batch}")
        
        # Submit batch to Discovery Engine
        result = import_batch(batch, access_token)
        
        if not result["success"]:
            record_batch_status(bq_client, TASK_INDEX, "FAILED", error=result.get("error", ""))
            log(f"Task {TASK_INDEX} FAILED to submit: {result.get('error')}", "ERROR")
            sys.exit(1)
        
        operation_id = result["operation_id"]
        
        # Record SUBMITTED status with operation_id BEFORE polling
        # This enables resume-on-retry if polling times out
        record_batch_status(bq_client, TASK_INDEX, "SUBMITTED", error=operation_id)
        log(f"Recorded SUBMITTED status with operation_id for resume capability")
    
    # Poll for completion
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
