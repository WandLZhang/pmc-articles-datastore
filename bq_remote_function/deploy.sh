#!/bin/bash
# =============================================================================
# @file deploy.sh
# @brief Deploy Cloud Function for BQ Remote Function - PMC Articles to GCS
#
# @details This function is called by BigQuery Remote Function to write
# PMC articles to GCS as individual JSON files for Discovery Engine indexing.
#
# Scaling considerations for 2.26M articles:
# - BQ sends parallel requests (one per batch of ~10-100 rows)
# - With 2.26M rows at 10 rows/batch = 226K requests
# - Need high concurrency and max-instances to handle the load
# - min-instances keeps instances warm to avoid cold start delays
#
# @author williszhang@
# @date 2026-01-12
# =============================================================================

set -e

PROJECT_ID="${PROJECT_ID:-wz-capricorn-adk}"
REGION="us-central1"
FUNCTION_NAME="pmc-write-to-gcs"

cd /Users/williszhang/Projects/rcm-agents/pmc_articles_datastore/bq_remote_function

echo "=== Deploying Cloud Function Gen2 ==="
echo "Project: ${PROJECT_ID}"
echo "Function: ${FUNCTION_NAME}"
echo ""

# Specs optimized for large-scale BQ Remote Function (2.26M+ rows):
# - Memory: 4GB (each batch may have large article_text content)
# - CPU: 2 (for faster JSON serialization and GCS writes)
# - Timeout: 540s (9 min max per batch)
# - Min instances: 10 (stay warm, handle initial burst)
# - Max instances: 1000 (1000 × 80 = 80K concurrent requests)
# - Concurrency: 80 (each instance handles 80 parallel requests)

gcloud functions deploy ${FUNCTION_NAME} \
  --gen2 \
  --runtime=python311 \
  --region=${REGION} \
  --source=. \
  --entry-point=process_batch \
  --trigger-http \
  --allow-unauthenticated \
  --memory=4096MB \
  --cpu=2 \
  --timeout=540s \
  --min-instances=10 \
  --max-instances=1000 \
  --concurrency=80 \
  --project=${PROJECT_ID}

echo ""
echo "=== Function deployed! ==="
FUNCTION_URL=$(gcloud functions describe ${FUNCTION_NAME} --region=${REGION} --project=${PROJECT_ID} --gen2 --format="value(serviceConfig.uri)")
echo "Function URL: ${FUNCTION_URL}"
echo ""
echo "=== Scaling capacity ==="
echo "Max concurrent requests: 1000 instances × 80 concurrency = 80,000"
echo "Min instances warm: 10 × 80 = 800 instant capacity"
echo ""
echo "=== Next Steps ==="
echo "1. Create BQ Connection (if not exists):"
echo "   bq mk --connection --connection_type='CLOUD_RESOURCE' --location=${REGION} pmc-export-connection"
echo ""
echo "2. Grant invoker permission to connection service account"
echo ""
echo "3. Create BQ Remote Function in pmc_articles dataset"
echo ""
echo "4. Run export query:"
echo "   SELECT pmc_articles.write_article_to_gcs(...) FROM ..."
