#!/bin/bash

# =============================================================================
# @file query_pmc_datastore.sh
# @brief Queries the PMC articles datastore with semantic search
#
# @details Performs semantic search on indexed PubMed Central articles.
# Returns relevant articles with snippets and metadata.
#
# Usage: PROJECT_ID=xxx ./query_pmc_datastore.sh "your research question"
#
# @author williszhang@
# @date 2026-01-10
# =============================================================================

set -e

# Make sure PROJECT_ID is set
if [ -z "$PROJECT_ID" ]; then
  echo "ERROR: PROJECT_ID environment variable is not set."
  echo "Usage: PROJECT_ID=your-project-id ./query_pmc_datastore.sh \"your query\""
  exit 1
fi

# Get query from argument
QUERY="${1:-What are the latest findings on cochlear implants?}"

echo "=== PMC Articles Semantic Search ==="
echo "Query: $QUERY"
echo ""

# Perform search
RESPONSE=$(curl -s -X POST \
  -H "Authorization: Bearer $(gcloud auth print-access-token)" \
  -H "Content-Type: application/json" \
  -H "X-Goog-User-Project: $PROJECT_ID" \
  "https://us-discoveryengine.googleapis.com/v1alpha/projects/$PROJECT_ID/locations/us/collections/default_collection/dataStores/pmc-articles-us_pmc_articles_store/servingConfigs/default_search:search" \
  -d '{
    "query": "'"$QUERY"'",
    "pageSize": 5,
    "queryExpansionSpec": {"condition": "AUTO"},
    "spellCorrectionSpec": {"mode": "AUTO"},
    "contentSearchSpec": {
      "snippetSpec": {"returnSnippet": true, "maxSnippetCount": 3},
      "summarySpec": {"summaryResultCount": 3, "includeCitations": true}
    }
  }')

# Extract and display results
echo "=== Results ==="
echo ""

SEMANTIC_STATE=$(echo "$RESPONSE" | jq -r '.semanticState // "UNKNOWN"')
TOTAL_SIZE=$(echo "$RESPONSE" | jq -r '.totalSize // 0')

echo "Semantic State: $SEMANTIC_STATE"
echo "Total Results: $TOTAL_SIZE"
echo ""

# Check if there's a summary
SUMMARY=$(echo "$RESPONSE" | jq -r '.summary.summaryText // empty')
if [ -n "$SUMMARY" ]; then
  echo "=== AI Summary ==="
  echo "$SUMMARY"
  echo ""
fi

echo "=== Top Results ==="
echo "$RESPONSE" | jq -r '.results[0:5] | to_entries | .[] | "
[\(.key + 1)] ID: \(.value.document.id // "N/A")
    Title: \(.value.document.structData.title // .value.document.derivedStructData.title // "N/A")
    PMC ID: \(.value.document.structData.id // "N/A")
    Snippet: \(.value.document.derivedStructData.snippets[0].snippet // "No snippet")[0:300]...
"'

echo ""
echo "=== Query Complete ==="
