-- =============================================================================
-- @file create_hash_tracking_table.sql
-- @brief Creates the hash tracking table for detecting article changes
--
-- @details This table stores the content hash of each article from the last
-- successful sync. Daily, we compare current hashes against this table to
-- identify new and changed articles.
--
-- The table stores:
--   - pmc_id: Unique article identifier
--   - content_hash: MD5 hash of article content
--   - last_synced: Timestamp when this article was last synced to Discovery Engine
--   - source_last_updated: The last_updated value from the source (for reference)
--
-- IMPORTANT: Update PROJECT_ID below before running!
--
-- @author williszhang@
-- @date 2026-01-12
-- =============================================================================

-- ============================================================================
-- CONFIGURATION: Update this for your project
-- ============================================================================
-- Project ID: gps-gemini-for-government-1582

-- Create the dataset if it doesn't exist
CREATE SCHEMA IF NOT EXISTS `gps-gemini-for-government-1582.pmc_articles`
OPTIONS (
  location = 'US',
  description = 'PMC Articles sync tracking and staging tables'
);

-- Create the hash tracking table
CREATE TABLE IF NOT EXISTS `gps-gemini-for-government-1582.pmc_articles.article_hashes` (
  pmc_id STRING NOT NULL,
  content_hash STRING NOT NULL,
  last_synced TIMESTAMP NOT NULL,
  source_last_updated TIMESTAMP,
  title STRING,
  -- Discovery Engine import tracking
  de_import_status STRING,           -- NULL=pending, 'SUBMITTED', 'SUCCESS', 'FAILED'
  de_import_batch INT64,             -- Which batch number (0-21 for 2.15M docs)
  de_import_timestamp TIMESTAMP,     -- When submitted to DE
  de_import_operation STRING,        -- DE operation ID for tracking
  PRIMARY KEY (pmc_id) NOT ENFORCED
)
OPTIONS (
  description = 'Tracks content hashes and DE import status of PMC articles'
);

-- View for pending imports (not yet imported to Discovery Engine)
CREATE OR REPLACE VIEW `gps-gemini-for-government-1582.pmc_articles.pending_de_imports` AS
SELECT 
  pmc_id,
  content_hash,
  title,
  last_synced
FROM `gps-gemini-for-government-1582.pmc_articles.article_hashes`
WHERE de_import_status IS NULL OR de_import_status = 'FAILED';

-- View for import summary by batch
CREATE OR REPLACE VIEW `gps-gemini-for-government-1582.pmc_articles.de_import_summary` AS
SELECT 
  de_import_batch,
  de_import_status,
  COUNT(*) as article_count,
  MIN(de_import_timestamp) as started_at,
  MAX(de_import_timestamp) as ended_at
FROM `gps-gemini-for-government-1582.pmc_articles.article_hashes`
WHERE de_import_batch IS NOT NULL
GROUP BY de_import_batch, de_import_status
ORDER BY de_import_batch, de_import_status;

-- Create a view that deduplicates the public dataset
-- Takes the record with the most recent last_updated per pmc_id
-- If last_updated is NULL for all records, takes the first one
CREATE OR REPLACE VIEW `gps-gemini-for-government-1582.pmc_articles.articles_deduped` AS
WITH ranked_articles AS (
  SELECT 
    *,
    ROW_NUMBER() OVER (
      PARTITION BY pmc_id 
      ORDER BY 
        CASE WHEN last_updated IS NOT NULL THEN 0 ELSE 1 END,
        last_updated DESC
    ) as rn
  FROM `bigquery-public-data.pmc_open_access_commercial.articles`
  WHERE pmc_id IS NOT NULL
)
SELECT 
  pmc_id,
  title,
  author,
  article_text,
  pmid,
  license,
  pmc_link,
  article_citation,
  last_updated,
  retracted,
  article_file
FROM ranked_articles
WHERE rn = 1;

-- Create a view that computes current content hashes
CREATE OR REPLACE VIEW `gps-gemini-for-government-1582.pmc_articles.current_hashes` AS
SELECT 
  pmc_id,
  -- Hash the title + article_text to detect content changes
  -- Using MD5 for speed; collision risk is negligible for this use case
  TO_HEX(MD5(CONCAT(
    COALESCE(title, ''),
    '|||',  -- Separator to avoid collision between different field combinations
    COALESCE(article_text, '')
  ))) as content_hash,
  title,
  last_updated
FROM `gps-gemini-for-government-1582.pmc_articles.articles_deduped`;

-- Create a view that identifies changed/new articles
CREATE OR REPLACE VIEW `gps-gemini-for-government-1582.pmc_articles.changed_articles` AS
SELECT 
  c.pmc_id,
  c.content_hash,
  c.title,
  c.last_updated,
  CASE 
    WHEN h.pmc_id IS NULL THEN 'NEW'
    ELSE 'UPDATED'
  END as change_type
FROM `gps-gemini-for-government-1582.pmc_articles.current_hashes` c
LEFT JOIN `gps-gemini-for-government-1582.pmc_articles.article_hashes` h 
  ON c.pmc_id = h.pmc_id
WHERE h.pmc_id IS NULL              -- New article (not in tracking table)
   OR h.content_hash != c.content_hash;  -- Changed article (hash differs)

-- Create the batch tracking table for import job
CREATE TABLE IF NOT EXISTS `gps-gemini-for-government-1582.pmc_articles.import_batch_status` (
  batch_id INT64,
  status STRING,        -- 'SUCCESS' or 'FAILED'
  success_count INT64,  -- Documents imported
  error STRING,         -- Error message if failed
  updated_at TIMESTAMP
)
OPTIONS (
  description = 'Tracks which import batches (0-40) have succeeded'
);
