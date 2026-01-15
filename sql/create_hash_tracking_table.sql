-- =============================================================================
-- @file create_hash_tracking_table.sql
-- @brief All BQ tables/views for PMC articles sync to Discovery Engine
--
-- @details
--   TABLES:
--     - article_hashes: Tracks current content hash of each synced article
--     - changed_articles_log: Historical record of all detected changes
--     - import_batch_status: Tracks bulk import job batches
--
--   VIEWS:
--     - articles_deduped: Deduplicates public PMC dataset
--     - current_hashes: Computes MD5 hash of current article content
--     - pending_changes: Shows changes not yet processed (for daily job to read)
--
-- WORKFLOW:
--   1. Scheduled query runs daily: INSERT INTO changed_articles_log (from hash diff)
--   2. Daily sync job reads pending_changes view
--   3. Job submits to DE, updates changed_articles_log.status and article_hashes
--
-- @author williszhang@
-- @date 2026-01-14
-- =============================================================================

-- ============================================================================
-- DATASET
-- ============================================================================
CREATE SCHEMA IF NOT EXISTS `gps-gemini-for-government-1582.pmc_articles`
OPTIONS (
  location = 'US',
  description = 'PMC Articles sync tracking and staging tables'
);

-- ============================================================================
-- TABLE: article_hashes
-- Purpose: Stores the content hash of each article at last sync
-- Used for: Change detection (compare with current_hashes view)
-- ============================================================================
CREATE TABLE IF NOT EXISTS `gps-gemini-for-government-1582.pmc_articles.article_hashes` (
  pmc_id STRING NOT NULL,
  content_hash STRING NOT NULL,
  last_synced TIMESTAMP NOT NULL,
  source_last_updated TIMESTAMP,
  title STRING,
  PRIMARY KEY (pmc_id) NOT ENFORCED
)
OPTIONS (
  description = 'Tracks content hashes of PMC articles at time of last sync'
);

-- ============================================================================
-- TABLE: changed_articles_log
-- Purpose: Historical record of all detected changes with status tracking
-- Used for: Daily job reads PENDING records, historical troubleshooting
-- ============================================================================
CREATE TABLE IF NOT EXISTS `gps-gemini-for-government-1582.pmc_articles.changed_articles_log` (
  pmc_id STRING NOT NULL,
  detected_date DATE NOT NULL,           -- When change was detected
  change_type STRING,                     -- 'NEW' or 'UPDATED'
  old_hash STRING,                        -- Previous hash (NULL if NEW)
  new_hash STRING NOT NULL,               -- Current hash
  status STRING DEFAULT 'PENDING',        -- 'PENDING', 'SUBMITTED', 'FAILED'
  processed_at TIMESTAMP,                 -- When job processed this record
  de_operation_id STRING,                 -- DE import operation ID
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY detected_date
CLUSTER BY status, pmc_id
OPTIONS (
  description = 'Historical log of all detected article changes with processing status'
);

-- ============================================================================
-- TABLE: import_batch_status
-- Purpose: Tracks bulk import job batches (0-40) for initial load
-- Used for: One-time bulk import tracking
-- ============================================================================
CREATE TABLE IF NOT EXISTS `gps-gemini-for-government-1582.pmc_articles.import_batch_status` (
  batch_id INT64,
  status STRING,        -- 'SUBMITTED', 'SUCCESS', 'FAILED'
  success_count INT64,
  error STRING,
  updated_at TIMESTAMP
)
OPTIONS (
  description = 'Tracks bulk import job batches'
);

-- ============================================================================
-- VIEW: articles_deduped
-- Purpose: Deduplicates the public PMC dataset (takes latest per pmc_id)
-- ============================================================================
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

-- ============================================================================
-- VIEW: current_hashes
-- Purpose: Computes MD5 hash of current article content
-- ============================================================================
CREATE OR REPLACE VIEW `gps-gemini-for-government-1582.pmc_articles.current_hashes` AS
SELECT 
  pmc_id,
  TO_HEX(MD5(CONCAT(
    COALESCE(title, ''),
    '|||',
    COALESCE(article_text, '')
  ))) as content_hash,
  title,
  last_updated
FROM `gps-gemini-for-government-1582.pmc_articles.articles_deduped`;

-- ============================================================================
-- VIEW: detected_changes
-- Purpose: Shows articles where current hash differs from tracked hash
-- Used by: Scheduled query to populate changed_articles_log
-- ============================================================================
CREATE OR REPLACE VIEW `gps-gemini-for-government-1582.pmc_articles.detected_changes` AS
SELECT 
  c.pmc_id,
  c.content_hash as new_hash,
  h.content_hash as old_hash,
  c.title,
  c.last_updated,
  CASE 
    WHEN h.pmc_id IS NULL THEN 'NEW'
    ELSE 'UPDATED'
  END as change_type
FROM `gps-gemini-for-government-1582.pmc_articles.current_hashes` c
LEFT JOIN `gps-gemini-for-government-1582.pmc_articles.article_hashes` h 
  ON c.pmc_id = h.pmc_id
WHERE h.pmc_id IS NULL 
   OR h.content_hash != c.content_hash;

-- ============================================================================
-- VIEW: pending_changes
-- Purpose: Shows PENDING records from changed_articles_log for today
-- Used by: Daily sync job reads from this view
-- ============================================================================
CREATE OR REPLACE VIEW `gps-gemini-for-government-1582.pmc_articles.pending_changes` AS
SELECT 
  pmc_id,
  detected_date,
  change_type,
  new_hash,
  created_at
FROM `gps-gemini-for-government-1582.pmc_articles.changed_articles_log`
WHERE status = 'PENDING'
ORDER BY pmc_id;

-- ============================================================================
-- SCHEDULED QUERY: detect_daily_changes
-- Purpose: Runs daily to insert new changes into changed_articles_log
-- Schedule: Run this daily BEFORE the sync job
-- ============================================================================
-- 
-- INSERT INTO `gps-gemini-for-government-1582.pmc_articles.changed_articles_log`
--   (pmc_id, detected_date, change_type, old_hash, new_hash, status)
-- SELECT 
--   pmc_id,
--   CURRENT_DATE() as detected_date,
--   change_type,
--   old_hash,
--   new_hash,
--   'PENDING' as status
-- FROM `gps-gemini-for-government-1582.pmc_articles.detected_changes`
-- WHERE pmc_id NOT IN (
--   SELECT pmc_id 
--   FROM `gps-gemini-for-government-1582.pmc_articles.changed_articles_log`
--   WHERE status = 'PENDING'
-- );
