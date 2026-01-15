"""
@file main.py
@brief Cloud Function to export changed PMC articles to GCS

@details This function:
  1. Queries the changed_articles view to find new/updated articles
  2. Exports those articles as individual JSON files to GCS
  3. Updates the hash tracking table after successful export
  4. Returns a summary of what was exported

The function can be triggered:
  - Via HTTP (for manual runs or Cloud Scheduler)
  - Via Pub/Sub (for event-driven automation)

Query params / JSON body:
  - mode: "changed" (default) or "full" (for initial bulk load)
  - batch_size: Number of articles to process per batch (default: 10000)
  - dry_run: If true, don't write to GCS or update hashes (default: false)

@author williszhang@
@date 2026-01-12
"""

import json
import functions_framework
from flask import jsonify
from google.cloud import storage
from google.cloud import bigquery
from datetime import datetime
import sys

def log(msg):
    """Print to stdout for Cloud Logging visibility."""
    print(msg, flush=True)

# Configuration
PROJECT_ID = "gps-gemini-for-government-1582"
BUCKET_NAME = "gps-gemini-for-government-1582-pmc-articles"
DATASET = "pmc_articles"
BATCH_SIZE = 10000  # Process in batches to manage memory
DE_URI_LIMIT = 100  # Discovery Engine max URIs per import call


def get_bq_client():
    """Get BigQuery client."""
    return bigquery.Client(project=PROJECT_ID)


def get_gcs_client():
    """Get GCS client."""
    return storage.Client(project=PROJECT_ID)


def export_articles_to_gcs(articles: list, bucket, prefix: str = "articles/", batch_id: str = None) -> dict:
    """
    Export articles to GCS as individual JSON files.
    
    Args:
        articles: List of article dictionaries
        bucket: GCS bucket object
        prefix: GCS path prefix
        
    Returns:
        dict with success_count and error_count
    """
    success_count = 0
    error_count = 0
    total = len(articles)
    start_time = datetime.utcnow()
    
    for idx, article in enumerate(articles):
        # Log progress every 1000 articles
        if idx > 0 and idx % 1000 == 0:
            elapsed = (datetime.utcnow() - start_time).total_seconds()
            rate = idx / elapsed if elapsed > 0 else 0
            eta = (total - idx) / rate if rate > 0 else 0
            log(f"Progress: {idx}/{total} ({idx*100/total:.1f}%) - Rate: {rate:.1f} articles/sec - ETA: {eta:.0f}s")
        
        try:
            pmc_id = article['pmc_id']
            
            # Build Discovery Engine compatible JSON document
            doc = {
                "id": pmc_id,
                "structData": {
                    "pmc_id": pmc_id,
                    "title": article.get('title') or "",
                    "author": article.get('author') or "",
                    "pmid": article.get('pmid') or "",
                    "license": article.get('license') or "",
                    "pmc_link": article.get('pmc_link') or "",
                    "article_citation": article.get('article_citation') or "",
                    "last_updated": str(article.get('last_updated')) if article.get('last_updated') else "",
                    "retracted": article.get('retracted') or "",
                    "article_file": article.get('article_file') or ""
                },
                "content": {
                    "mimeType": "text/plain",
                    "uri": f"gs://{BUCKET_NAME}/{prefix}{pmc_id}.json"
                },
                "jsonData": json.dumps({
                    "text": article.get('article_text') or ""
                })
            }
            
            # Write to GCS
            blob = bucket.blob(f"{prefix}{pmc_id}.json")
            blob.upload_from_string(
                json.dumps(doc, ensure_ascii=False),
                content_type="application/json"
            )
            
            success_count += 1
            
        except Exception as e:
            log(f"Error exporting {article.get('pmc_id', 'unknown')}: {e}")
            error_count += 1
    
    return {"success_count": success_count, "error_count": error_count}


def update_hash_tracking_table(bq_client, pmc_ids: list, batch_timestamp: str):
    """
    Update the hash tracking table for successfully exported articles.
    
    Uses MERGE to insert new records and update existing ones.
    """
    if not pmc_ids:
        return
    
    # Build the MERGE statement
    # We need to update the article_hashes table with current hashes
    # Cast DATETIME to TIMESTAMP since source uses DATETIME but we store TIMESTAMP
    query = f"""
    MERGE `{PROJECT_ID}.{DATASET}.article_hashes` T
    USING (
        SELECT 
            pmc_id,
            content_hash,
            TIMESTAMP('{batch_timestamp}') as last_synced,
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
    
    job = bq_client.query(query, job_config=job_config)
    job.result()  # Wait for completion
    
    log(f"Updated hash tracking table for {len(pmc_ids)} articles")


def get_changed_articles(bq_client, limit: int = None) -> list:
    """
    Get list of changed/new articles from the changed_articles view.
    
    Returns full article data joined with the deduped view.
    """
    limit_clause = f"LIMIT {limit}" if limit else ""
    
    query = f"""
    SELECT 
        a.*,
        c.content_hash,
        c.change_type
    FROM `{PROJECT_ID}.{DATASET}.changed_articles` c
    JOIN `{PROJECT_ID}.{DATASET}.articles_deduped` a
        ON c.pmc_id = a.pmc_id
    {limit_clause}
    """
    
    log(f"Querying changed articles...")
    result = bq_client.query(query).result()
    
    articles = []
    for row in result:
        articles.append(dict(row))
    
    log(f"Found {len(articles)} changed articles")
    return articles


def get_all_articles_batched(bq_client, offset: int, batch_size: int) -> list:
    """
    Get a batch of all articles for initial bulk load.
    """
    query = f"""
    SELECT 
        a.*,
        c.content_hash
    FROM `{PROJECT_ID}.{DATASET}.articles_deduped` a
    JOIN `{PROJECT_ID}.{DATASET}.current_hashes` c
        ON a.pmc_id = c.pmc_id
    ORDER BY a.pmc_id
    LIMIT {batch_size}
    OFFSET {offset}
    """
    
    result = bq_client.query(query).result()
    return [dict(row) for row in result]


def get_total_article_count(bq_client) -> int:
    """Get total count of articles in deduped view."""
    query = f"""
    SELECT COUNT(*) as cnt
    FROM `{PROJECT_ID}.{DATASET}.articles_deduped`
    """
    result = bq_client.query(query).result()
    for row in result:
        return row.cnt
    return 0


@functions_framework.http
def export_changed_articles(request):
    """
    HTTP Cloud Function to export changed articles to GCS.
    
    Query params / JSON body:
        - mode: "changed" (default) or "full"
        - batch_size: Articles per batch (default: 10000)
        - offset: Starting offset for full mode (default: 0)
        - dry_run: If true, only count without exporting
    """
    request_json = request.get_json(silent=True) or {}
    request_args = request.args
    
    mode = request_args.get('mode', request_json.get('mode', 'changed'))
    batch_size = int(request_args.get('batch_size', request_json.get('batch_size', BATCH_SIZE)))
    offset = int(request_args.get('offset', request_json.get('offset', 0)))
    dry_run = request_args.get('dry_run', request_json.get('dry_run', 'false')).lower() == 'true'
    
    log(f"Starting export - mode: {mode}, batch_size: {batch_size}, offset: {offset}, dry_run: {dry_run}")
    
    bq_client = get_bq_client()
    batch_timestamp = datetime.utcnow().isoformat()
    
    if mode == 'full':
        # Initial bulk load mode
        total_count = get_total_article_count(bq_client)
        log(f"Full export mode - total articles: {total_count}, processing offset {offset}")
        
        articles = get_all_articles_batched(bq_client, offset, batch_size)
        
        if dry_run:
            return jsonify({
                "mode": "full",
                "dry_run": True,
                "total_count": total_count,
                "batch_size": batch_size,
                "offset": offset,
                "articles_in_batch": len(articles),
                "batches_remaining": (total_count - offset - len(articles) + batch_size - 1) // batch_size
            })
        
        # Export to GCS
        gcs_client = get_gcs_client()
        bucket = gcs_client.bucket(BUCKET_NAME)
        
        result = export_articles_to_gcs(articles, bucket)
        
        # Update hash tracking table
        pmc_ids = [a['pmc_id'] for a in articles]
        update_hash_tracking_table(bq_client, pmc_ids, batch_timestamp)
        
        return jsonify({
            "mode": "full",
            "timestamp": batch_timestamp,
            "total_count": total_count,
            "offset": offset,
            "batch_size": batch_size,
            "articles_processed": len(articles),
            "success_count": result['success_count'],
            "error_count": result['error_count'],
            "next_offset": offset + len(articles) if offset + len(articles) < total_count else None
        })
    
    else:
        # Incremental mode - export only changed articles
        articles = get_changed_articles(bq_client)
        
        if dry_run:
            change_summary = {}
            for a in articles:
                ct = a.get('change_type', 'UNKNOWN')
                change_summary[ct] = change_summary.get(ct, 0) + 1
            
            return jsonify({
                "mode": "changed",
                "dry_run": True,
                "total_changed": len(articles),
                "change_summary": change_summary
            })
        
        if not articles:
            return jsonify({
                "mode": "changed",
                "timestamp": batch_timestamp,
                "message": "No changed articles found",
                "total_changed": 0
            })
        
        # Export to GCS
        gcs_client = get_gcs_client()
        bucket = gcs_client.bucket(BUCKET_NAME)
        
        total_success = 0
        total_error = 0
        processed_pmc_ids = []
        
        # Process in batches to manage memory
        for i in range(0, len(articles), batch_size):
            batch = articles[i:i + batch_size]
            log(f"Processing batch {i // batch_size + 1} ({len(batch)} articles)")
            
            result = export_articles_to_gcs(batch, bucket)
            total_success += result['success_count']
            total_error += result['error_count']
            
            # Track successfully exported articles
            processed_pmc_ids.extend([a['pmc_id'] for a in batch])
        
        # Update hash tracking table
        update_hash_tracking_table(bq_client, processed_pmc_ids, batch_timestamp)
        
        # Return list of exported pmc_ids for targeted import
        return jsonify({
            "mode": "changed",
            "timestamp": batch_timestamp,
            "total_changed": len(articles),
            "success_count": total_success,
            "error_count": total_error,
            "exported_pmc_ids": processed_pmc_ids,
            "gcs_uris": [f"gs://{BUCKET_NAME}/articles/{pmc_id}.json" for pmc_id in processed_pmc_ids]
        })


@functions_framework.http
def get_sync_status(request):
    """
    Get current sync status - how many articles are tracked vs total.
    """
    bq_client = get_bq_client()
    
    # Get total in source
    total_query = f"""
    SELECT COUNT(*) as cnt FROM `{PROJECT_ID}.{DATASET}.articles_deduped`
    """
    total_result = bq_client.query(total_query).result()
    total_count = 0
    for row in total_result:
        total_count = row.cnt
    
    # Get tracked count
    tracked_query = f"""
    SELECT COUNT(*) as cnt FROM `{PROJECT_ID}.{DATASET}.article_hashes`
    """
    tracked_result = bq_client.query(tracked_query).result()
    tracked_count = 0
    for row in tracked_result:
        tracked_count = row.cnt
    
    # Get changed count
    changed_query = f"""
    SELECT COUNT(*) as cnt FROM `{PROJECT_ID}.{DATASET}.changed_articles`
    """
    changed_result = bq_client.query(changed_query).result()
    changed_count = 0
    for row in changed_result:
        changed_count = row.cnt
    
    return jsonify({
        "total_articles": total_count,
        "tracked_articles": tracked_count,
        "pending_changes": changed_count,
        "sync_percentage": round(tracked_count / total_count * 100, 2) if total_count > 0 else 0
    })
