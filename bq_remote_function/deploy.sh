#!/bin/bash
# =============================================================================
# @file deploy.sh
# @brief Deploy Cloud Function for BQ Remote Function - PMC Articles to GCS
#
# @details This script deploys the Cloud Function, creates the BQ Connection,
# grants the necessary IAM permissions, and creates the BQ Remote Function.
#
# IMPORTANT: Enterprise/Government Project Considerations
# --------------------------------------------------------
# In enterprise GCP projects, organization policies often BLOCK unauthenticated
# Cloud Functions. This script deploys WITHOUT --allow-unauthenticated and
# instead grants explicit Cloud Run Invoker permission to the BQ Connection
# service account.
#
# Authentication Flow:
# 1. BigQuery query calls remote function
# 2. BQ Connection (CLOUD_RESOURCE) provides its service account identity
# 3. Cloud Function Gen2 (backed by Cloud Run) verifies invoker permission
# 4. Function writes to GCS bucket
#
# Required Permissions (granted by this script):
# - BQ Connection SA → roles/run.invoker (on Cloud Function)
# - Compute SA → roles/storage.objectCreator (already set at project level)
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

# Configuration - UPDATE THESE FOR YOUR PROJECT
PROJECT_ID="${PROJECT_ID:-gps-gemini-for-government-1582}"
REGION="us-central1"
FUNCTION_NAME="pmc-write-to-gcs"
CONNECTION_ID="pmc-gcs-writer"
DATASET_ID="pmc_articles"
# Use existing bucket with pre-exported documents
BUCKET_NAME="${BUCKET_NAME:-gps-gemini-for-government-1582-pmc-articles}"

# Navigate to script directory
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

echo "=============================================="
echo "PMC Articles BQ Remote Function Deployment"
echo "=============================================="
echo "Project: ${PROJECT_ID}"
echo "Region: ${REGION}"
echo "Function: ${FUNCTION_NAME}"
echo "Connection: ${CONNECTION_ID}"
echo "Bucket: gs://${BUCKET_NAME}"
echo ""

# =============================================================================
# Step 1: Deploy Cloud Function (Authenticated - NO --allow-unauthenticated)
# =============================================================================
echo "=== Step 1: Deploying Cloud Function (Authenticated) ==="
echo "NOTE: Deploying WITHOUT --allow-unauthenticated for enterprise compliance"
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
  --memory=4096MB \
  --cpu=2 \
  --timeout=540s \
  --min-instances=10 \
  --max-instances=1000 \
  --concurrency=80 \
  --project=${PROJECT_ID}

FUNCTION_URL=$(gcloud functions describe ${FUNCTION_NAME} --region=${REGION} --project=${PROJECT_ID} --gen2 --format="value(serviceConfig.uri)")
echo ""
echo "Function deployed: ${FUNCTION_URL}"
echo ""

# =============================================================================
# Step 2: Create BQ Connection (if not exists)
# =============================================================================
echo "=== Step 2: Creating BQ Connection ==="

# Check if connection exists
if bq show --connection --location=${REGION} ${PROJECT_ID}.${REGION}.${CONNECTION_ID} 2>/dev/null; then
  echo "Connection ${CONNECTION_ID} already exists"
else
  echo "Creating connection ${CONNECTION_ID}..."
  bq mk --connection \
    --connection_type='CLOUD_RESOURCE' \
    --location=${REGION} \
    --project_id=${PROJECT_ID} \
    ${CONNECTION_ID}
fi

# Get the connection's service account
BQ_SA=$(bq show --connection --format=prettyjson --location=${REGION} ${PROJECT_ID}.${REGION}.${CONNECTION_ID} | jq -r '.cloudResource.serviceAccountId')
echo "BQ Connection Service Account: ${BQ_SA}"
echo ""

# =============================================================================
# Step 3: Grant Cloud Run Invoker to BQ Connection SA
# =============================================================================
echo "=== Step 3: Granting Cloud Run Invoker to BQ Connection SA ==="
echo "This allows the BQ Connection to invoke the authenticated Cloud Function"
echo ""

gcloud run services add-iam-policy-binding ${FUNCTION_NAME} \
  --region=${REGION} \
  --member="serviceAccount:${BQ_SA}" \
  --role="roles/run.invoker" \
  --project=${PROJECT_ID}

echo ""
echo "Invoker permission granted"
echo ""

# =============================================================================
# Step 4: Create BQ Dataset (if not exists)
# =============================================================================
echo "=== Step 4: Creating BQ Dataset (if not exists) ==="

if bq show --dataset ${PROJECT_ID}:${DATASET_ID} 2>/dev/null; then
  echo "Dataset ${DATASET_ID} already exists"
else
  echo "Creating dataset ${DATASET_ID}..."
  bq mk --dataset --location=${REGION} ${PROJECT_ID}:${DATASET_ID}
fi
echo ""

# =============================================================================
# Step 5: Create BQ Remote Function
# =============================================================================
echo "=== Step 5: Creating BQ Remote Function ==="

bq query --use_legacy_sql=false --project_id=${PROJECT_ID} "
CREATE OR REPLACE FUNCTION \`${PROJECT_ID}.${DATASET_ID}.write_article_to_gcs\`(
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
REMOTE WITH CONNECTION \`${PROJECT_ID}.${REGION}.${CONNECTION_ID}\`
OPTIONS (
  endpoint = '${FUNCTION_URL}'
);
"

echo ""
echo "=============================================="
echo "Deployment Complete!"
echo "=============================================="
echo ""
echo "What was created:"
echo "  ✓ Cloud Function: ${FUNCTION_NAME} (authenticated)"
echo "  ✓ BQ Connection: ${CONNECTION_ID}"
echo "  ✓ IAM Binding: ${BQ_SA} → roles/run.invoker"
echo "  ✓ BQ Remote Function: ${DATASET_ID}.write_article_to_gcs()"
echo ""
echo "Scaling capacity:"
echo "  Max concurrent requests: 1000 instances × 80 concurrency = 80,000"
echo "  Min instances warm: 10 × 80 = 800 instant capacity"
echo ""
echo "Next steps:"
echo "  1. Ensure GCS bucket exists: gsutil mb -l us gs://${BUCKET_NAME}"
echo "  2. Run export query (see README.md Phase 2)"
echo ""
