"""
@file main.py
@brief Cloud Function for BQ Remote Function - writes PMC articles to GCS

@details Receives batches of rows from BigQuery, writes each as individual JSON
files to GCS for Discovery Engine indexing.

Called by BigQuery Remote Function.

Environment Variables:
  BUCKET_NAME: GCS bucket name (defaults to {PROJECT_ID}-pmc-articles)
  GCP_PROJECT: GCP project ID (auto-set by Cloud Functions)

@author williszhang@
@date 2026-01-12
"""

import json
import os
import functions_framework
from flask import jsonify
from google.cloud import storage

# Initialize GCS client
storage_client = storage.Client()

# Get bucket name from environment variable or use default
# Default bucket: gps-g4g-1582-pmc-articles (shorter name to avoid global uniqueness conflicts)
PROJECT_ID = os.environ.get('GCP_PROJECT', os.environ.get('GOOGLE_CLOUD_PROJECT', 'gps-gemini-for-government-1582'))
BUCKET_NAME = os.environ.get('BUCKET_NAME', 'gps-gemini-for-government-1582-pmc-articles')

print(f"Initialized with bucket: {BUCKET_NAME}")
bucket = storage_client.bucket(BUCKET_NAME)


@functions_framework.http
def process_batch(request):
    """
    Process a batch of PMC articles from BigQuery Remote Function.
    
    Expected JSON format from BQ Remote Function:
    {
        "calls": [
            [pmc_id, title, author, content, pmid, license, pmc_link, article_citation, last_updated, retracted, article_file],
            ...
        ]
    }
    
    Returns:
    {
        "replies": ["success", "success", ...]  # One per input row
    }
    """
    try:
        request_json = request.get_json(silent=True)
        
        if not request_json or "calls" not in request_json:
            return jsonify({"errorMessage": "Invalid request - missing 'calls'"}), 400
        
        calls = request_json["calls"]
        replies = []
        
        print(f"Processing batch of {len(calls)} articles")
        
        for row in calls:
            try:
                # Unpack the row data - pmc_id is unique after dedupe in query
                (pmc_id, title, author, content, pmid, license_type, 
                 pmc_link, article_citation, last_updated, retracted, article_file) = row
                
                # Skip if no pmc_id
                if not pmc_id:
                    replies.append("skipped_no_id")
                    continue
                
                # Use pmc_id as unique document identifier
                doc = {
                    "id": pmc_id,
                    "structData": {
                        "title": title or "",
                        "author": author or "",
                        "pmid": pmid or "",
                        "license": license_type or "",
                        "pmc_link": pmc_link or "",
                        "article_citation": article_citation or "",
                        "last_updated": str(last_updated) if last_updated else "",
                        "retracted": retracted or "",
                        "article_file": article_file or ""
                    },
                    "content": {
                        "mimeType": "text/plain",
                        "uri": f"gs://{BUCKET_NAME}/articles/{pmc_id}.json"
                    },
                    "jsonData": json.dumps({
                        "text": content or ""
                    })
                }
                
                # Write to GCS
                blob = bucket.blob(f"articles/{pmc_id}.json")
                blob.upload_from_string(
                    json.dumps(doc, ensure_ascii=False),
                    content_type="application/json"
                )
                
                replies.append("success")
                
            except Exception as e:
                print(f"Error processing row: {e}")
                replies.append(f"error: {str(e)[:100]}")
        
        print(f"Batch complete: {len([r for r in replies if r == 'success'])} success")
        
        return jsonify({"replies": replies})
        
    except Exception as e:
        print(f"Batch error: {e}")
        return jsonify({"errorMessage": str(e)}), 500
