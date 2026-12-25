export const ACQUISITION_SCHEMA=`
CREATE TABLE IF NOT EXISTS acquisition_searches(
 id TEXT PRIMARY KEY,user_plex_id TEXT NOT NULL,server_key TEXT NOT NULL,
 query TEXT NOT NULL,status TEXT NOT NULL,created_at INTEGER NOT NULL,
 results_json TEXT NOT NULL DEFAULT '[]',error TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS acquisition_search_owner ON acquisition_searches(user_plex_id,created_at);
CREATE TABLE IF NOT EXISTS acquisition_jobs(
 id TEXT PRIMARY KEY,user_plex_id TEXT NOT NULL,server_key TEXT NOT NULL,search_id TEXT NOT NULL,
 status TEXT NOT NULL,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL,
 selected_json TEXT NOT NULL,progress_json TEXT NOT NULL DEFAULT '{}',import_json TEXT NOT NULL DEFAULT '{}',
 error TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS acquisition_job_owner ON acquisition_jobs(user_plex_id,created_at);
CREATE TABLE IF NOT EXISTS acquisition_files(
 file_key TEXT PRIMARY KEY,user_plex_id TEXT NOT NULL,job_id TEXT NOT NULL,status TEXT NOT NULL,size INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS acquisition_file_job ON acquisition_files(job_id);
-- Global managed-file ledger survives account-history deletion, like master_tracks.
CREATE TABLE IF NOT EXISTS acquisition_imports(
 file_key TEXT PRIMARY KEY,job_id TEXT NOT NULL,size INTEGER NOT NULL,sha256 TEXT NOT NULL,
 state TEXT NOT NULL DEFAULT 'imported',relative_path TEXT NOT NULL DEFAULT ''
);
`;
