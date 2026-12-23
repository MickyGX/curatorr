import Database from 'better-sqlite3';
import {ACQUISITION_SCHEMA} from './services/acquisition-schema.js';
import path from 'path';
import fs from 'fs';
import { buildTrackIdentityLookups, resolveTrackIdentity } from './services/track-identity.js';

// ─── Schema ───────────────────────────────────────────────────────────────────

const SCHEMA = `
-- Raw event log: one row per play session
CREATE TABLE IF NOT EXISTS play_events (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  user_plex_id      TEXT NOT NULL,          -- Plex account ID or username
  plex_rating_key   TEXT NOT NULL,          -- Plex track ratingKey
  track_title       TEXT NOT NULL DEFAULT '',
  artist_name       TEXT NOT NULL DEFAULT '',
  album_name        TEXT NOT NULL DEFAULT '',
  library_key       TEXT NOT NULL DEFAULT '',
  started_at        INTEGER NOT NULL,       -- unix ms
  ended_at          INTEGER,               -- unix ms, null if session still open
  duration_ms       INTEGER DEFAULT 0,     -- how long they actually listened
  track_duration_ms INTEGER DEFAULT 0,     -- full track length from Plex metadata
  is_skip           INTEGER NOT NULL DEFAULT 0, -- 1 = skip
  event_source      TEXT NOT NULL DEFAULT 'tautulli', -- 'tautulli' | 'plex_webhook'
  session_key       TEXT DEFAULT '',       -- Plex session id for deduplication
  created_at        INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000)
);

CREATE INDEX IF NOT EXISTS idx_play_events_user       ON play_events(user_plex_id);
CREATE INDEX IF NOT EXISTS idx_play_events_artist     ON play_events(artist_name);
CREATE INDEX IF NOT EXISTS idx_play_events_rating_key ON play_events(plex_rating_key);
CREATE INDEX IF NOT EXISTS idx_play_events_started_at ON play_events(started_at);
-- Per-user per-track aggregated counters (rebuilt from play_events)
CREATE TABLE IF NOT EXISTS track_stats (
  plex_rating_key       TEXT NOT NULL,
  user_plex_id          TEXT NOT NULL,
  track_title           TEXT NOT NULL DEFAULT '',
  artist_name           TEXT NOT NULL DEFAULT '',
  album_name            TEXT NOT NULL DEFAULT '',
  play_count            INTEGER NOT NULL DEFAULT 0,
  skip_count            INTEGER NOT NULL DEFAULT 0,
  consecutive_skips     INTEGER NOT NULL DEFAULT 0,
  excluded_from_smart   INTEGER NOT NULL DEFAULT 0, -- 1 = excluded
  manually_excluded     INTEGER NOT NULL DEFAULT 0, -- 1 = manual override
  manually_included     INTEGER NOT NULL DEFAULT 0, -- 1 = force include despite skips
  tier                  TEXT NOT NULL DEFAULT 'curatorr', -- curatorr|skip|decent|half-decent|belter
  tier_weight           REAL NOT NULL DEFAULT 0,
  last_played_at        INTEGER,
  last_skipped_at       INTEGER,
  updated_at            INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  PRIMARY KEY (plex_rating_key, user_plex_id)
);

CREATE INDEX IF NOT EXISTS idx_track_stats_artist ON track_stats(artist_name);
CREATE INDEX IF NOT EXISTS idx_track_stats_user   ON track_stats(user_plex_id);

-- Per-user per-artist aggregated counters
CREATE TABLE IF NOT EXISTS artist_stats (
  artist_name           TEXT NOT NULL,
  user_plex_id          TEXT NOT NULL,
  play_count            INTEGER NOT NULL DEFAULT 0,
  skip_count            INTEGER NOT NULL DEFAULT 0,
  consecutive_skips     INTEGER NOT NULL DEFAULT 0,
  excluded_from_smart   INTEGER NOT NULL DEFAULT 0,
  manually_excluded     INTEGER NOT NULL DEFAULT 0,
  manually_included     INTEGER NOT NULL DEFAULT 0,
  ranking_score         REAL NOT NULL DEFAULT 5.0, -- 0–10; start at 5; adjusted by track tier changes
  last_played_at        INTEGER,
  last_skipped_at       INTEGER,
  updated_at            INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  PRIMARY KEY (artist_name, user_plex_id)
);

CREATE INDEX IF NOT EXISTS idx_artist_stats_user ON artist_stats(user_plex_id);

-- Open sessions: tracks that started but haven't ended yet (prevents duplicate events)
CREATE TABLE IF NOT EXISTS open_sessions (
  session_key     TEXT PRIMARY KEY,
  user_plex_id    TEXT NOT NULL,
  plex_rating_key TEXT NOT NULL,
  track_title     TEXT NOT NULL DEFAULT '',
  artist_name     TEXT NOT NULL DEFAULT '',
  album_name      TEXT NOT NULL DEFAULT '',
  library_key     TEXT NOT NULL DEFAULT '',
  track_duration_ms INTEGER DEFAULT 0,
  player_scope    TEXT NOT NULL DEFAULT '',
  playback_state  TEXT NOT NULL DEFAULT 'playing',
  last_position_ms INTEGER NOT NULL DEFAULT 0,
  max_position_ms INTEGER NOT NULL DEFAULT 0,
  accumulated_ms  INTEGER NOT NULL DEFAULT 0,
  playing_since   INTEGER,
  last_event_at   INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  started_at      INTEGER NOT NULL,
  event_source    TEXT NOT NULL DEFAULT 'tautulli',
  created_at      INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000)
);

-- Playlist sync log: what was pushed to Plex and when
CREATE TABLE IF NOT EXISTS playlist_syncs (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  user_plex_id      TEXT NOT NULL,
  plex_playlist_id  TEXT NOT NULL,   -- Plex ratingKey of the playlist
  playlist_title    TEXT NOT NULL DEFAULT '',
  synced_at         INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  track_count       INTEGER NOT NULL DEFAULT 0,
  excluded_tracks   INTEGER NOT NULL DEFAULT 0,
  excluded_artists  INTEGER NOT NULL DEFAULT 0,
  trigger           TEXT NOT NULL DEFAULT 'auto'  -- 'auto' | 'manual'
);

CREATE INDEX IF NOT EXISTS idx_playlist_syncs_user ON playlist_syncs(user_plex_id);

-- Lidarr tag tracking: artists we've tagged in Lidarr
CREATE TABLE IF NOT EXISTS lidarr_tags (
  artist_name     TEXT NOT NULL,
  lidarr_artist_id INTEGER,
  tag_id          INTEGER,
  tag_name        TEXT NOT NULL DEFAULT '',
  reason          TEXT NOT NULL DEFAULT '',   -- 'high_skips' | 'manual'
  tagged_at       INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  removed_at      INTEGER,
  PRIMARY KEY (artist_name)
);

CREATE TABLE IF NOT EXISTS master_tracks (
  rating_key    TEXT NOT NULL PRIMARY KEY,
  artist_name   TEXT NOT NULL DEFAULT '',
  track_title   TEXT NOT NULL DEFAULT '',
  album_name    TEXT NOT NULL DEFAULT '',
  recording_mbid TEXT NOT NULL DEFAULT '',
  genres        TEXT NOT NULL DEFAULT '[]',
  artist_countries TEXT NOT NULL DEFAULT '[]',
  album_genres  TEXT NOT NULL DEFAULT '[]',
  album_styles  TEXT NOT NULL DEFAULT '[]',
  album_moods   TEXT NOT NULL DEFAULT '[]',
  library_key   TEXT NOT NULL DEFAULT '',
  file_path     TEXT NOT NULL DEFAULT '',
  duration_ms   INTEGER NOT NULL DEFAULT 0,
  library_added_at INTEGER NOT NULL DEFAULT 0,
  rating_count  INTEGER NOT NULL DEFAULT 0,
  view_count    INTEGER NOT NULL DEFAULT 0,
  updated_at    INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000)
);

CREATE TABLE IF NOT EXISTS track_enrichment (
  rating_key             TEXT NOT NULL PRIMARY KEY,
  recording_mbid         TEXT NOT NULL DEFAULT '',
  track_year             INTEGER,
  original_release_date  TEXT NOT NULL DEFAULT '',
  bpm                    REAL,
  musical_key            TEXT NOT NULL DEFAULT '',
  camelot_key            TEXT NOT NULL DEFAULT '',
  energy                 REAL,
  danceability           REAL,
  loudness               REAL,
  loudness_range         REAL,
  peak                   REAL,
  track_gain             REAL,
  album_gain             REAL,
  album_peak             REAL,
  album_range            REAL,
  analysis_source        TEXT NOT NULL DEFAULT '',
  analysis_confidence    REAL NOT NULL DEFAULT 0,
  payload_json           TEXT NOT NULL DEFAULT '{}',
  updated_at             INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000)
);

CREATE INDEX IF NOT EXISTS idx_track_enrichment_track_year
  ON track_enrichment(track_year)
  WHERE track_year IS NOT NULL;

CREATE TABLE IF NOT EXISTS user_preferences (
  user_plex_id        TEXT NOT NULL PRIMARY KEY,
  liked_genres        TEXT NOT NULL DEFAULT '[]',   -- JSON string[]
  ignored_genres      TEXT NOT NULL DEFAULT '[]',
  liked_artists       TEXT NOT NULL DEFAULT '[]',
  ignored_artists     TEXT NOT NULL DEFAULT '[]',
  user_wizard_completed INTEGER NOT NULL DEFAULT 0,
  smart_config        TEXT NOT NULL DEFAULT 'null',
  lastfm_username     TEXT NOT NULL DEFAULT '',
  lastfm_api_key      TEXT NOT NULL DEFAULT '',
  lastfm_sync_watermark INTEGER NOT NULL DEFAULT 0,
  lastfm_backfill_cursor INTEGER NOT NULL DEFAULT 0,
  lastfm_enabled_stations TEXT NOT NULL DEFAULT '[]',
  lastfm_strict_match_stations TEXT NOT NULL DEFAULT '[]',
  lastfm_station_sorts TEXT NOT NULL DEFAULT '{}',
  lastfm_station_final_orderings TEXT NOT NULL DEFAULT '{}',
  listenbrainz_username TEXT NOT NULL DEFAULT '',
  listenbrainz_token  TEXT NOT NULL DEFAULT '',
  listenbrainz_enabled_playlists TEXT NOT NULL DEFAULT '[]',
  listenbrainz_strict_match_playlists TEXT NOT NULL DEFAULT '[]',
  listenbrainz_playlist_sorts TEXT NOT NULL DEFAULT '{}',
  listenbrainz_playlist_final_orderings TEXT NOT NULL DEFAULT '{}',
  spotify_user_id     TEXT NOT NULL DEFAULT '',
  spotify_display_name TEXT NOT NULL DEFAULT '',
  spotify_access_token TEXT NOT NULL DEFAULT '',
  spotify_refresh_token TEXT NOT NULL DEFAULT '',
  spotify_token_expires_at INTEGER NOT NULL DEFAULT 0,
  tidal_user_id       TEXT NOT NULL DEFAULT '',
  tidal_display_name  TEXT NOT NULL DEFAULT '',
  tidal_country_code  TEXT NOT NULL DEFAULT '',
  tidal_access_token  TEXT NOT NULL DEFAULT '',
  tidal_refresh_token TEXT NOT NULL DEFAULT '',
  tidal_token_expires_at INTEGER NOT NULL DEFAULT 0,
  updated_at          INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000)
);

CREATE TABLE IF NOT EXISTS user_playlists (
  user_plex_id        TEXT NOT NULL PRIMARY KEY,
  playlist_id         TEXT NOT NULL,
  playlist_title      TEXT NOT NULL DEFAULT '',
  created_at          INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000)
);

CREATE TABLE IF NOT EXISTS playlist_jobs (
  user_plex_id        TEXT NOT NULL PRIMARY KEY,
  status              TEXT NOT NULL DEFAULT 'idle',
  trigger             TEXT NOT NULL DEFAULT 'wizard',
  message             TEXT NOT NULL DEFAULT '',
  playlist_id         TEXT NOT NULL DEFAULT '',
  playlist_title      TEXT NOT NULL DEFAULT '',
  track_count         INTEGER NOT NULL DEFAULT 0,
  error_message       TEXT NOT NULL DEFAULT '',
  started_at          INTEGER,
  completed_at        INTEGER,
  updated_at          INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000)
);

CREATE TABLE IF NOT EXISTS system_job_runs (
  job_id      TEXT NOT NULL PRIMARY KEY,
  status      TEXT NOT NULL DEFAULT 'idle',
  last_run_at INTEGER,
  message     TEXT NOT NULL DEFAULT '',
  updated_at  INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000)
);

CREATE TABLE IF NOT EXISTS suggested_artists (
  id                  INTEGER PRIMARY KEY AUTOINCREMENT,
  user_plex_id        TEXT NOT NULL,
  artist_name         TEXT NOT NULL,
  source              TEXT NOT NULL DEFAULT 'curatorr',
  similarity_score    REAL NOT NULL DEFAULT 0,
  behavior_score      REAL NOT NULL DEFAULT 0,
  editorial_score     REAL NOT NULL DEFAULT 0,
  total_score         REAL NOT NULL DEFAULT 0,
  status              TEXT NOT NULL DEFAULT 'suggested',
  reason_json         TEXT NOT NULL DEFAULT '{}',
  lidarr_artist_id    INTEGER,
  first_suggested_at  INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  last_evaluated_at   INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  accepted_at         INTEGER,
  dismissed_at        INTEGER,
  UNIQUE (user_plex_id, artist_name)
);

CREATE INDEX IF NOT EXISTS idx_suggested_artists_user_status
  ON suggested_artists(user_plex_id, status, total_score DESC);

CREATE TABLE IF NOT EXISTS suggested_albums (
  id                  INTEGER PRIMARY KEY AUTOINCREMENT,
  user_plex_id        TEXT NOT NULL,
  artist_name         TEXT NOT NULL,
  album_title         TEXT NOT NULL,
  album_type          TEXT NOT NULL DEFAULT '',
  release_date        TEXT NOT NULL DEFAULT '',
  selection_reason    TEXT NOT NULL DEFAULT '',
  rank_score          REAL NOT NULL DEFAULT 0,
  status              TEXT NOT NULL DEFAULT 'candidate',
  lidarr_album_id     INTEGER,
  created_at          INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  updated_at          INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  UNIQUE (user_plex_id, artist_name, album_title)
);

CREATE INDEX IF NOT EXISTS idx_suggested_albums_user_status
  ON suggested_albums(user_plex_id, status, rank_score DESC);

CREATE TABLE IF NOT EXISTS suggested_tracks (
  id                  INTEGER PRIMARY KEY AUTOINCREMENT,
  user_plex_id        TEXT NOT NULL,
  suggestion_key      TEXT NOT NULL,
  rating_key          TEXT NOT NULL DEFAULT '',
  artist_name         TEXT NOT NULL DEFAULT '',
  track_title         TEXT NOT NULL DEFAULT '',
  album_name          TEXT NOT NULL DEFAULT '',
  source              TEXT NOT NULL DEFAULT 'curatorr',
  total_score         REAL NOT NULL DEFAULT 0,
  reason_json         TEXT NOT NULL DEFAULT '{}',
  created_at          INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  expires_at          INTEGER,
  UNIQUE (user_plex_id, suggestion_key)
);

CREATE INDEX IF NOT EXISTS idx_suggested_tracks_user_score
  ON suggested_tracks(user_plex_id, total_score DESC, created_at DESC);

CREATE TABLE IF NOT EXISTS user_generated_playlists (
  id                  INTEGER PRIMARY KEY AUTOINCREMENT,
  user_plex_id        TEXT NOT NULL,
  playlist_type       TEXT NOT NULL DEFAULT 'curatorred',
  playlist_key        TEXT NOT NULL,
  plex_playlist_id    TEXT NOT NULL DEFAULT '',
  playlist_title      TEXT NOT NULL DEFAULT '',
  title_override      TEXT NOT NULL DEFAULT '',
  artwork_mode        TEXT NOT NULL DEFAULT 'auto',
  custom_artwork_asset TEXT NOT NULL DEFAULT '',
  preserved_artwork_asset TEXT NOT NULL DEFAULT '',
  source_type         TEXT NOT NULL DEFAULT '',
  source_ref          TEXT NOT NULL DEFAULT '',
  source_title        TEXT NOT NULL DEFAULT '',
  source_owner        TEXT NOT NULL DEFAULT '',
  source_content      TEXT NOT NULL DEFAULT '',
  source_filename     TEXT NOT NULL DEFAULT '',
  imported_sync_period TEXT NOT NULL DEFAULT 'disabled',
  audience            TEXT NOT NULL DEFAULT 'personal',
  algorithm_version   TEXT NOT NULL DEFAULT 'phase2a',
  last_built_at       INTEGER,
  last_synced_at      INTEGER,
  track_count         INTEGER NOT NULL DEFAULT 0,
  missing_count       INTEGER NOT NULL DEFAULT 0,
  active              INTEGER NOT NULL DEFAULT 1,
  created_at          INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  updated_at          INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  UNIQUE (user_plex_id, playlist_key)
);

CREATE INDEX IF NOT EXISTS idx_user_generated_playlists_user_active
  ON user_generated_playlists(user_plex_id, active, playlist_type);

CREATE TABLE IF NOT EXISTS playlist_tracks (
  playlist_key   TEXT NOT NULL,
  user_plex_id   TEXT NOT NULL,
  rating_key     TEXT NOT NULL,
  artist_name    TEXT NOT NULL DEFAULT '',
  source_position INTEGER NOT NULL DEFAULT 0,
  added_at       INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  PRIMARY KEY (playlist_key, user_plex_id, rating_key)
);

CREATE INDEX IF NOT EXISTS idx_playlist_tracks_user_playlist
  ON playlist_tracks(user_plex_id, playlist_key);

CREATE INDEX IF NOT EXISTS idx_playlist_tracks_user_rating
  ON playlist_tracks(user_plex_id, rating_key, playlist_key);

CREATE TABLE IF NOT EXISTS imported_playlist_unmatched (
  id              INTEGER PRIMARY KEY AUTOINCREMENT,
  playlist_key    TEXT NOT NULL,
  user_plex_id    TEXT NOT NULL,
  source_track_id TEXT NOT NULL DEFAULT '',
  position        INTEGER NOT NULL DEFAULT 0,
  track_title     TEXT NOT NULL DEFAULT '',
  artist_name     TEXT NOT NULL DEFAULT '',
  artists_json    TEXT NOT NULL DEFAULT '[]',
  album_title     TEXT NOT NULL DEFAULT '',
  album_type      TEXT NOT NULL DEFAULT '',
  album_image_url TEXT NOT NULL DEFAULT '',
  duration_ms     INTEGER NOT NULL DEFAULT 0,
  selected        INTEGER NOT NULL DEFAULT 1,
  created_at      INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  updated_at      INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000)
);

CREATE INDEX IF NOT EXISTS idx_imported_playlist_unmatched_user_playlist
  ON imported_playlist_unmatched(user_plex_id, playlist_key, position);

-- Files seen in the playlist watch folder, keyed by path relative to the folder.
CREATE TABLE IF NOT EXISTS playlist_watch_files (
  rel_path        TEXT PRIMARY KEY,
  user_plex_id    TEXT NOT NULL DEFAULT '',
  playlist_key    TEXT NOT NULL DEFAULT '',
  file_size       INTEGER NOT NULL DEFAULT 0,
  file_mtime_ms   INTEGER NOT NULL DEFAULT 0,
  content_hash    TEXT NOT NULL DEFAULT '',
  artwork_hash    TEXT NOT NULL DEFAULT '',
  status          TEXT NOT NULL DEFAULT 'pending',
  message         TEXT NOT NULL DEFAULT '',
  last_seen_at    INTEGER NOT NULL DEFAULT 0,
  last_imported_at INTEGER NOT NULL DEFAULT 0,
  updated_at      INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000)
);

CREATE TABLE IF NOT EXISTS playlist_artist_state (
  playlist_key      TEXT NOT NULL,
  user_plex_id      TEXT NOT NULL,
  artist_name       TEXT NOT NULL,
  thresholds_fired  TEXT NOT NULL DEFAULT '[]',
  updated_at        INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  PRIMARY KEY (playlist_key, user_plex_id, artist_name)
);

-- Daily Mix appearance history: one row per track per local mix date, so the
-- mix can avoid repeating tracks within a window, not just yesterday's mix.
CREATE TABLE IF NOT EXISTS daily_mix_history (
  user_plex_id  TEXT NOT NULL,
  rating_key    TEXT NOT NULL,
  mix_date      TEXT NOT NULL,   -- local YYYY-MM-DD the mix was built for
  PRIMARY KEY (user_plex_id, rating_key, mix_date)
);

CREATE INDEX IF NOT EXISTS idx_daily_mix_history_user_date
  ON daily_mix_history(user_plex_id, mix_date);

CREATE TABLE IF NOT EXISTS lidarr_artist_progress (
  id                      INTEGER PRIMARY KEY AUTOINCREMENT,
  user_plex_id            TEXT NOT NULL,
  artist_name             TEXT NOT NULL,
  lidarr_artist_id        INTEGER,
  current_stage           TEXT NOT NULL DEFAULT 'suggested',
  albums_added_count      INTEGER NOT NULL DEFAULT 0,
  last_album_added_at     INTEGER,
  next_review_at          INTEGER,
  highest_observed_rank   REAL NOT NULL DEFAULT 0,
  last_manual_search_at   INTEGER,
  last_manual_search_status TEXT NOT NULL DEFAULT '',
  created_at              INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  updated_at              INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  UNIQUE (user_plex_id, artist_name)
);

CREATE INDEX IF NOT EXISTS idx_lidarr_artist_progress_user_stage
  ON lidarr_artist_progress(user_plex_id, current_stage, next_review_at);

CREATE TABLE IF NOT EXISTS lidarr_usage (
  id                  INTEGER PRIMARY KEY AUTOINCREMENT,
  user_plex_id        TEXT NOT NULL,
  role_name           TEXT NOT NULL DEFAULT 'user',
  usage_key           TEXT NOT NULL,
  amount              INTEGER NOT NULL DEFAULT 0,
  period_start        INTEGER NOT NULL,
  created_at          INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000)
);

CREATE INDEX IF NOT EXISTS idx_lidarr_usage_user_period
  ON lidarr_usage(user_plex_id, period_start, usage_key);

CREATE TABLE IF NOT EXISTS lidarr_requests (
  id                    INTEGER PRIMARY KEY AUTOINCREMENT,
  user_plex_id          TEXT NOT NULL,
  source_kind           TEXT NOT NULL DEFAULT 'manual',
  request_kind          TEXT NOT NULL DEFAULT 'artist_album',
  artist_name           TEXT NOT NULL,
  album_title           TEXT NOT NULL DEFAULT '',
  foreign_artist_id     TEXT NOT NULL DEFAULT '',
  status                TEXT NOT NULL DEFAULT 'queued',
  priority_order        INTEGER NOT NULL DEFAULT 0,
  lidarr_artist_id      INTEGER,
  lidarr_album_id       INTEGER,
  detail_json           TEXT NOT NULL DEFAULT '{}',
  created_at            INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  updated_at            INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  processed_at          INTEGER
);

CREATE INDEX IF NOT EXISTS idx_lidarr_requests_user_status
  ON lidarr_requests(user_plex_id, status, priority_order, created_at DESC);

CREATE UNIQUE INDEX IF NOT EXISTS idx_lidarr_requests_user_active
  ON lidarr_requests(user_plex_id, artist_name, album_title, status)
  WHERE status IN ('queued', 'processing');

-- Each listener's own media-server rating for a track (Plex userRating, 0-10 = stars x 2).
-- A track with no row is unrated for that user.
CREATE TABLE IF NOT EXISTS track_user_ratings (
  user_plex_id     TEXT NOT NULL,
  plex_rating_key  TEXT NOT NULL,
  rating           REAL NOT NULL,
  rated_at         INTEGER,
  updated_at       INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  PRIMARY KEY (user_plex_id, plex_rating_key)
);

CREATE TABLE IF NOT EXISTS artist_tags (
  artist_name  TEXT NOT NULL PRIMARY KEY,
  tags         TEXT NOT NULL DEFAULT '[]',
  updated_at   INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000)
);

CREATE TABLE IF NOT EXISTS user_personal_playlists (
  id           TEXT NOT NULL PRIMARY KEY,
  user_plex_id TEXT NOT NULL,
  name         TEXT NOT NULL,
  rules        TEXT NOT NULL DEFAULT '{}',
  track_filters TEXT NOT NULL DEFAULT 'null',
  enabled      INTEGER NOT NULL DEFAULT 1,
  created_at   INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  updated_at   INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000)
);
CREATE INDEX IF NOT EXISTS idx_user_personal_playlists_user ON user_personal_playlists(user_plex_id);

CREATE TABLE IF NOT EXISTS signal_events (
  id              INTEGER PRIMARY KEY AUTOINCREMENT,
  user_plex_id    TEXT NOT NULL,
  plex_rating_key TEXT NOT NULL,
  artist_name     TEXT NOT NULL DEFAULT '',
  signal_type     TEXT NOT NULL,
  signal_value    REAL NOT NULL DEFAULT 1.0,
  source_context  TEXT NOT NULL DEFAULT '',
  created_at      INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000)
);
CREATE INDEX IF NOT EXISTS idx_signal_events_user_track
  ON signal_events(user_plex_id, plex_rating_key);
CREATE INDEX IF NOT EXISTS idx_signal_events_user_type
  ON signal_events(user_plex_id, signal_type, created_at DESC);

CREATE TABLE IF NOT EXISTS playlist_rule_templates (
  id           TEXT NOT NULL PRIMARY KEY,
  user_plex_id TEXT NOT NULL DEFAULT '',
  name         TEXT NOT NULL,
  description  TEXT NOT NULL DEFAULT '',
  rules        TEXT NOT NULL DEFAULT '{}',
  is_builtin   INTEGER NOT NULL DEFAULT 0,
  created_at   INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000),
  updated_at   INTEGER NOT NULL DEFAULT (unixepoch('now') * 1000)
);
CREATE INDEX IF NOT EXISTS idx_playlist_rule_templates_user
  ON playlist_rule_templates(user_plex_id, is_builtin);
`;

// ─── Init ─────────────────────────────────────────────────────────────────────

export function initDb(dbPath) {
  const dir = path.dirname(dbPath);
  if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });

  const db = new Database(dbPath);

  // WAL mode for better concurrent read performance
  db.pragma('journal_mode = WAL');
  db.pragma('foreign_keys = ON');
  db.pragma('busy_timeout = 5000');
  // Checkpoint every 200 pages (~800 KB) to keep the WAL small.
  // Default is 1000 pages which can grow to 4+ MB on a NAS, causing slow startup.
  db.pragma('wal_autocheckpoint = 200');

  // Apply schema
  db.exec(SCHEMA);
  db.exec(ACQUISITION_SCHEMA);

  // ── Migrations (idempotent) ──────────────────────────────────────────────
  const playCols = db.prepare('PRAGMA table_info(play_events)').all().map((c) => c.name);
  if (!playCols.includes('session_key'))
    db.exec("ALTER TABLE play_events ADD COLUMN session_key TEXT DEFAULT ''");
  const playColsNow = db.prepare('PRAGMA table_info(play_events)').all().map((c) => c.name);
  if (playColsNow.includes('session_key'))
    db.exec(`CREATE INDEX IF NOT EXISTS idx_play_events_session ON play_events(session_key) WHERE session_key != ''`);

  const trackCols = db.prepare('PRAGMA table_info(track_stats)').all().map((c) => c.name);
  if (!trackCols.includes('tier'))
    db.exec("ALTER TABLE track_stats ADD COLUMN tier TEXT NOT NULL DEFAULT 'curatorr'");
  if (!trackCols.includes('tier_weight'))
    db.exec('ALTER TABLE track_stats ADD COLUMN tier_weight REAL NOT NULL DEFAULT 0');

  const artistCols = db.prepare('PRAGMA table_info(artist_stats)').all().map((c) => c.name);
  if (!artistCols.includes('ranking_score'))
    db.exec('ALTER TABLE artist_stats ADD COLUMN ranking_score REAL NOT NULL DEFAULT 5.0');

  const prefCols = db.prepare('PRAGMA table_info(user_preferences)').all().map((c) => c.name);
  if (!prefCols.includes('smart_config'))
    db.exec("ALTER TABLE user_preferences ADD COLUMN smart_config TEXT NOT NULL DEFAULT 'null'");
  if (!prefCols.includes('lastfm_username'))
    db.exec("ALTER TABLE user_preferences ADD COLUMN lastfm_username TEXT NOT NULL DEFAULT ''");
  if (!prefCols.includes('lastfm_api_key'))
    db.exec("ALTER TABLE user_preferences ADD COLUMN lastfm_api_key TEXT NOT NULL DEFAULT ''");
  if (!prefCols.includes('lastfm_sync_watermark'))
    db.exec('ALTER TABLE user_preferences ADD COLUMN lastfm_sync_watermark INTEGER NOT NULL DEFAULT 0');
  if (!prefCols.includes('lastfm_backfill_cursor'))
    db.exec('ALTER TABLE user_preferences ADD COLUMN lastfm_backfill_cursor INTEGER NOT NULL DEFAULT 0');
  if (!prefCols.includes('lastfm_enabled_stations'))
    db.exec("ALTER TABLE user_preferences ADD COLUMN lastfm_enabled_stations TEXT NOT NULL DEFAULT '[]'");
  if (!prefCols.includes('listenbrainz_username'))
    db.exec("ALTER TABLE user_preferences ADD COLUMN listenbrainz_username TEXT NOT NULL DEFAULT ''");
  if (!prefCols.includes('listenbrainz_token'))
    db.exec("ALTER TABLE user_preferences ADD COLUMN listenbrainz_token TEXT NOT NULL DEFAULT ''");
  if (!prefCols.includes('listenbrainz_enabled_playlists'))
    db.exec("ALTER TABLE user_preferences ADD COLUMN listenbrainz_enabled_playlists TEXT NOT NULL DEFAULT '[]'");
  if (!prefCols.includes('lastfm_strict_match_stations'))
    db.exec("ALTER TABLE user_preferences ADD COLUMN lastfm_strict_match_stations TEXT NOT NULL DEFAULT '[]'");
  if (!prefCols.includes('lastfm_station_sorts'))
    db.exec("ALTER TABLE user_preferences ADD COLUMN lastfm_station_sorts TEXT NOT NULL DEFAULT '{}'");
  if (!prefCols.includes('lastfm_station_final_orderings'))
    db.exec("ALTER TABLE user_preferences ADD COLUMN lastfm_station_final_orderings TEXT NOT NULL DEFAULT '{}'");
  if (!prefCols.includes('listenbrainz_strict_match_playlists'))
    db.exec("ALTER TABLE user_preferences ADD COLUMN listenbrainz_strict_match_playlists TEXT NOT NULL DEFAULT '[]'");
  if (!prefCols.includes('listenbrainz_playlist_sorts'))
    db.exec("ALTER TABLE user_preferences ADD COLUMN listenbrainz_playlist_sorts TEXT NOT NULL DEFAULT '{}'");
  if (!prefCols.includes('listenbrainz_playlist_final_orderings'))
    db.exec("ALTER TABLE user_preferences ADD COLUMN listenbrainz_playlist_final_orderings TEXT NOT NULL DEFAULT '{}'");
  if (!prefCols.includes('spotify_user_id'))
    db.exec("ALTER TABLE user_preferences ADD COLUMN spotify_user_id TEXT NOT NULL DEFAULT ''");
  if (!prefCols.includes('spotify_display_name'))
    db.exec("ALTER TABLE user_preferences ADD COLUMN spotify_display_name TEXT NOT NULL DEFAULT ''");
  if (!prefCols.includes('spotify_access_token'))
    db.exec("ALTER TABLE user_preferences ADD COLUMN spotify_access_token TEXT NOT NULL DEFAULT ''");
  if (!prefCols.includes('spotify_refresh_token'))
    db.exec("ALTER TABLE user_preferences ADD COLUMN spotify_refresh_token TEXT NOT NULL DEFAULT ''");
  if (!prefCols.includes('spotify_token_expires_at'))
    db.exec('ALTER TABLE user_preferences ADD COLUMN spotify_token_expires_at INTEGER NOT NULL DEFAULT 0');
  for (const col of ['tidal_user_id', 'tidal_display_name', 'tidal_country_code', 'tidal_access_token', 'tidal_refresh_token']) {
    if (!prefCols.includes(col)) db.exec(`ALTER TABLE user_preferences ADD COLUMN ${col} TEXT NOT NULL DEFAULT ''`);
  }
  if (!prefCols.includes('tidal_token_expires_at'))
    db.exec('ALTER TABLE user_preferences ADD COLUMN tidal_token_expires_at INTEGER NOT NULL DEFAULT 0');
  const generatedCols = db.prepare('PRAGMA table_info(user_generated_playlists)').all().map((c) => c.name);
  if (!generatedCols.includes('title_override'))
    db.exec("ALTER TABLE user_generated_playlists ADD COLUMN title_override TEXT NOT NULL DEFAULT ''");
  if (!generatedCols.includes('artwork_mode'))
    db.exec("ALTER TABLE user_generated_playlists ADD COLUMN artwork_mode TEXT NOT NULL DEFAULT 'auto'");
  if (!generatedCols.includes('custom_artwork_asset'))
    db.exec("ALTER TABLE user_generated_playlists ADD COLUMN custom_artwork_asset TEXT NOT NULL DEFAULT ''");
  if (!generatedCols.includes('preserved_artwork_asset'))
    db.exec("ALTER TABLE user_generated_playlists ADD COLUMN preserved_artwork_asset TEXT NOT NULL DEFAULT ''");
  if (!generatedCols.includes('source_type'))
    db.exec("ALTER TABLE user_generated_playlists ADD COLUMN source_type TEXT NOT NULL DEFAULT ''");
  if (!generatedCols.includes('source_ref'))
    db.exec("ALTER TABLE user_generated_playlists ADD COLUMN source_ref TEXT NOT NULL DEFAULT ''");
  if (!generatedCols.includes('source_title'))
    db.exec("ALTER TABLE user_generated_playlists ADD COLUMN source_title TEXT NOT NULL DEFAULT ''");
  if (!generatedCols.includes('source_owner'))
    db.exec("ALTER TABLE user_generated_playlists ADD COLUMN source_owner TEXT NOT NULL DEFAULT ''");
  if (!generatedCols.includes('source_content'))
    db.exec("ALTER TABLE user_generated_playlists ADD COLUMN source_content TEXT NOT NULL DEFAULT ''");
  if (!generatedCols.includes('source_filename'))
    db.exec("ALTER TABLE user_generated_playlists ADD COLUMN source_filename TEXT NOT NULL DEFAULT ''");
  if (!generatedCols.includes('imported_sync_period'))
    db.exec("ALTER TABLE user_generated_playlists ADD COLUMN imported_sync_period TEXT NOT NULL DEFAULT 'disabled'");
  if (!generatedCols.includes('missing_count'))
    db.exec('ALTER TABLE user_generated_playlists ADD COLUMN missing_count INTEGER NOT NULL DEFAULT 0');
  if (!generatedCols.includes('imported_refresh_requested_at'))
    db.exec('ALTER TABLE user_generated_playlists ADD COLUMN imported_refresh_requested_at INTEGER NOT NULL DEFAULT 0');
  if (!generatedCols.includes('audience'))
    db.exec("ALTER TABLE user_generated_playlists ADD COLUMN audience TEXT NOT NULL DEFAULT 'personal'");

  if (!generatedCols.includes('backup_only'))
    db.exec('ALTER TABLE user_generated_playlists ADD COLUMN backup_only INTEGER NOT NULL DEFAULT 0');

  const playlistTrackCols = db.prepare('PRAGMA table_info(playlist_tracks)').all().map((c) => c.name);
  if (!playlistTrackCols.includes('source_position'))
    db.exec('ALTER TABLE playlist_tracks ADD COLUMN source_position INTEGER NOT NULL DEFAULT 0');
  // Track identity kept beside the media-server id, so a playlist survives its tracks being
  // re-keyed (a Plex database rebuild or a brand-new server install).
  if (!playlistTrackCols.includes('track_title'))
    db.exec("ALTER TABLE playlist_tracks ADD COLUMN track_title TEXT NOT NULL DEFAULT ''");
  if (!playlistTrackCols.includes('album_name'))
    db.exec("ALTER TABLE playlist_tracks ADD COLUMN album_name TEXT NOT NULL DEFAULT ''");
  if (!playlistTrackCols.includes('duration_ms'))
    db.exec('ALTER TABLE playlist_tracks ADD COLUMN duration_ms INTEGER NOT NULL DEFAULT 0');
  if (!playlistTrackCols.includes('file_path'))
    db.exec("ALTER TABLE playlist_tracks ADD COLUMN file_path TEXT NOT NULL DEFAULT ''");
  if (!playlistTrackCols.includes('recording_mbid'))
    db.exec("ALTER TABLE playlist_tracks ADD COLUMN recording_mbid TEXT NOT NULL DEFAULT ''");

  const importedUnmatchedCols = db.prepare('PRAGMA table_info(imported_playlist_unmatched)').all().map((c) => c.name);
  if (!importedUnmatchedCols.includes('album_image_url'))
    db.exec("ALTER TABLE imported_playlist_unmatched ADD COLUMN album_image_url TEXT NOT NULL DEFAULT ''");
  if (!importedUnmatchedCols.includes('file_path'))
    db.exec("ALTER TABLE imported_playlist_unmatched ADD COLUMN file_path TEXT NOT NULL DEFAULT ''");
  if (!importedUnmatchedCols.includes('recording_mbid'))
    db.exec("ALTER TABLE imported_playlist_unmatched ADD COLUMN recording_mbid TEXT NOT NULL DEFAULT ''");

  const masterCols = db.prepare('PRAGMA table_info(master_tracks)').all().map((c) => c.name);
  if (!masterCols.includes('rating_count'))
    db.exec('ALTER TABLE master_tracks ADD COLUMN rating_count INTEGER NOT NULL DEFAULT 0');
  if (!masterCols.includes('view_count'))
    db.exec('ALTER TABLE master_tracks ADD COLUMN view_count INTEGER NOT NULL DEFAULT 0');
  if (!masterCols.includes('moods'))
    db.exec("ALTER TABLE master_tracks ADD COLUMN moods TEXT NOT NULL DEFAULT '[]'");
  if (!masterCols.includes('artist_countries'))
    db.exec("ALTER TABLE master_tracks ADD COLUMN artist_countries TEXT NOT NULL DEFAULT '[]'");
  if (!masterCols.includes('recording_mbid'))
    db.exec("ALTER TABLE master_tracks ADD COLUMN recording_mbid TEXT NOT NULL DEFAULT ''");
  if (!masterCols.includes('album_genres'))
    db.exec("ALTER TABLE master_tracks ADD COLUMN album_genres TEXT NOT NULL DEFAULT '[]'");
  if (!masterCols.includes('album_styles'))
    db.exec("ALTER TABLE master_tracks ADD COLUMN album_styles TEXT NOT NULL DEFAULT '[]'");
  if (!masterCols.includes('album_moods'))
    db.exec("ALTER TABLE master_tracks ADD COLUMN album_moods TEXT NOT NULL DEFAULT '[]'");
  const masterColsNow = db.prepare('PRAGMA table_info(master_tracks)').all().map((c) => c.name);
  if (masterColsNow.includes('recording_mbid'))
    db.exec(`CREATE INDEX IF NOT EXISTS idx_master_tracks_recording_mbid ON master_tracks(recording_mbid) WHERE recording_mbid != ''`);
  // Expression indexes for the case-insensitive artist/album lookups (album reconciliation on Discover, popular-track
  // ranks on Overview/History). Without them every lookup scans the whole library table.
  db.exec(`CREATE INDEX IF NOT EXISTS idx_master_tracks_artist_album_norm
    ON master_tracks(LOWER(TRIM(artist_name)), LOWER(TRIM(album_name)))`);
  if (!masterCols.includes('file_path'))
    db.exec("ALTER TABLE master_tracks ADD COLUMN file_path TEXT NOT NULL DEFAULT ''");
  if (!masterCols.includes('duration_ms'))
    db.exec('ALTER TABLE master_tracks ADD COLUMN duration_ms INTEGER NOT NULL DEFAULT 0');
  if (!masterCols.includes('library_added_at'))
    db.exec('ALTER TABLE master_tracks ADD COLUMN library_added_at INTEGER NOT NULL DEFAULT 0');

  const personalPlaylistCols = db.prepare('PRAGMA table_info(user_personal_playlists)').all().map((c) => c.name);
  if (!personalPlaylistCols.includes('track_filters'))
    db.exec("ALTER TABLE user_personal_playlists ADD COLUMN track_filters TEXT NOT NULL DEFAULT 'null'");

  const enrichmentCols = db.prepare('PRAGMA table_info(track_enrichment)').all().map((c) => c.name);
  if (!enrichmentCols.includes('recording_mbid'))
    db.exec("ALTER TABLE track_enrichment ADD COLUMN recording_mbid TEXT NOT NULL DEFAULT ''");
  const enrichmentColsNow = db.prepare('PRAGMA table_info(track_enrichment)').all().map((c) => c.name);
  if (enrichmentColsNow.includes('recording_mbid'))
    db.exec(`CREATE INDEX IF NOT EXISTS idx_track_enrichment_recording_mbid ON track_enrichment(recording_mbid) WHERE recording_mbid != ''`);
  if (!enrichmentCols.includes('track_year'))
    db.exec('ALTER TABLE track_enrichment ADD COLUMN track_year INTEGER');
  if (!enrichmentCols.includes('original_release_date'))
    db.exec("ALTER TABLE track_enrichment ADD COLUMN original_release_date TEXT NOT NULL DEFAULT ''");
  if (!enrichmentCols.includes('bpm'))
    db.exec('ALTER TABLE track_enrichment ADD COLUMN bpm REAL');
  if (!enrichmentCols.includes('musical_key'))
    db.exec("ALTER TABLE track_enrichment ADD COLUMN musical_key TEXT NOT NULL DEFAULT ''");
  if (!enrichmentCols.includes('camelot_key'))
    db.exec("ALTER TABLE track_enrichment ADD COLUMN camelot_key TEXT NOT NULL DEFAULT ''");
  if (!enrichmentCols.includes('energy'))
    db.exec('ALTER TABLE track_enrichment ADD COLUMN energy REAL');
  if (!enrichmentCols.includes('danceability'))
    db.exec('ALTER TABLE track_enrichment ADD COLUMN danceability REAL');
  if (!enrichmentCols.includes('loudness'))
    db.exec('ALTER TABLE track_enrichment ADD COLUMN loudness REAL');
  if (!enrichmentCols.includes('loudness_range'))
    db.exec('ALTER TABLE track_enrichment ADD COLUMN loudness_range REAL');
  if (!enrichmentCols.includes('peak'))
    db.exec('ALTER TABLE track_enrichment ADD COLUMN peak REAL');
  if (!enrichmentCols.includes('track_gain'))
    db.exec('ALTER TABLE track_enrichment ADD COLUMN track_gain REAL');
  if (!enrichmentCols.includes('album_gain'))
    db.exec('ALTER TABLE track_enrichment ADD COLUMN album_gain REAL');
  if (!enrichmentCols.includes('album_peak'))
    db.exec('ALTER TABLE track_enrichment ADD COLUMN album_peak REAL');
  if (!enrichmentCols.includes('album_range'))
    db.exec('ALTER TABLE track_enrichment ADD COLUMN album_range REAL');
  if (!enrichmentCols.includes('analysis_source'))
    db.exec("ALTER TABLE track_enrichment ADD COLUMN analysis_source TEXT NOT NULL DEFAULT ''");
  if (!enrichmentCols.includes('analysis_confidence'))
    db.exec('ALTER TABLE track_enrichment ADD COLUMN analysis_confidence REAL NOT NULL DEFAULT 0');
  if (!enrichmentCols.includes('payload_json'))
    db.exec("ALTER TABLE track_enrichment ADD COLUMN payload_json TEXT NOT NULL DEFAULT '{}'");
  if (!enrichmentCols.includes('updated_at'))
    db.exec('ALTER TABLE track_enrichment ADD COLUMN updated_at INTEGER NOT NULL DEFAULT 0');
  if (db.prepare('SELECT 1 FROM track_enrichment WHERE updated_at = 0 LIMIT 1').get())
    db.exec(`UPDATE track_enrichment SET updated_at = COALESCE(NULLIF(updated_at, 0), unixepoch('now') * 1000) WHERE updated_at = 0`);

  const openSessionCols = db.prepare('PRAGMA table_info(open_sessions)').all().map((c) => c.name);
  if (!openSessionCols.includes('player_scope'))
    db.exec("ALTER TABLE open_sessions ADD COLUMN player_scope TEXT NOT NULL DEFAULT ''");
  if (!openSessionCols.includes('playback_state'))
    db.exec("ALTER TABLE open_sessions ADD COLUMN playback_state TEXT NOT NULL DEFAULT 'playing'");
  if (!openSessionCols.includes('last_position_ms'))
    db.exec('ALTER TABLE open_sessions ADD COLUMN last_position_ms INTEGER NOT NULL DEFAULT 0');
  if (!openSessionCols.includes('max_position_ms'))
    db.exec('ALTER TABLE open_sessions ADD COLUMN max_position_ms INTEGER NOT NULL DEFAULT 0');
  if (!openSessionCols.includes('accumulated_ms'))
    db.exec('ALTER TABLE open_sessions ADD COLUMN accumulated_ms INTEGER NOT NULL DEFAULT 0');
  if (!openSessionCols.includes('playing_since'))
    db.exec('ALTER TABLE open_sessions ADD COLUMN playing_since INTEGER');
  if (!openSessionCols.includes('last_event_at'))
    db.exec('ALTER TABLE open_sessions ADD COLUMN last_event_at INTEGER NOT NULL DEFAULT 0');
  if (db.prepare('SELECT 1 FROM open_sessions WHERE last_event_at = 0 LIMIT 1').get())
    db.exec('UPDATE open_sessions SET last_event_at = COALESCE(NULLIF(last_event_at, 0), created_at, started_at) WHERE last_event_at = 0');

  // system_job_runs has no migrations needed — created fresh via SCHEMA above

  const syncCols = db.prepare('PRAGMA table_info(playlist_syncs)').all().map((c) => c.name);
  if (!syncCols.includes('tracks_added'))
    db.exec('ALTER TABLE playlist_syncs ADD COLUMN tracks_added INTEGER NOT NULL DEFAULT 0');
  if (!syncCols.includes('tracks_removed'))
    db.exec('ALTER TABLE playlist_syncs ADD COLUMN tracks_removed INTEGER NOT NULL DEFAULT 0');

  // ── Clear Lidarr searches stuck at queued/started in catalog_expanded (issue #124) ──
  // Albums that could never be obtained left the artist re-searching every fallback cycle with
  // last_manual_search_status frozen at 'queued'/'started'. Mark long-stuck rows unobtainable and
  // defer the next review by a week so the corrected reconcile logic skips the album and resumes
  // catalog expansion. The 7-day age guard keeps this off genuinely in-progress recent searches,
  // so it stays safe to run on every startup.
  db.exec(`
    UPDATE lidarr_artist_progress
    SET last_manual_search_status = 'unobtainable',
        next_review_at = (unixepoch('now') * 1000) + (7 * 24 * 60 * 60 * 1000),
        updated_at = unixepoch('now') * 1000
    WHERE current_stage = 'catalog_expanded'
      AND last_manual_search_status IN ('queued', 'started')
      AND last_album_added_at IS NOT NULL
      AND last_album_added_at < (unixepoch('now') * 1000) - (7 * 24 * 60 * 60 * 1000)
  `);

  // ── Rule template seeds (idempotent) ────────────────────────────────────────
  const BUILTIN_TEMPLATES = [
    { id: 'tmpl_favourites', name: 'Favourites',  description: 'Your highest-rated tracks and artists', rules: { artistTiers: { include: ['belter'], exclude: [] }, trackTiers: { include: ['belter'], exclude: [] } } },
    { id: 'tmpl_discovery',  name: 'Discovery',   description: 'Unplayed tracks from unranked artists — surface new favourites', rules: { artistTiers: { include: ['unranked'], exclude: [] }, trackTiers: { include: ['unplayed'], exclude: [] } } },
    { id: 'tmpl_random_library', name: 'Random Library Mix', description: '50 random library tracks with artist and album variety', rules: { topNPerArtist: 1, maxTracksPerAlbum: 1, maxTracks: 50, sortBy: 'random', finalOrdering: 'none', rebuildSchedule: 'daily' } },
    { id: 'tmpl_workout',    name: 'Workout',      description: 'High BPM, high energy, built for momentum', rules: { featurePreset: 'workout', artistTiers: { include: ['belter', 'decent'], exclude: [] }, trackTiers: { include: [], exclude: [] } } },
    { id: 'tmpl_focus',      name: 'Focus',        description: 'Slow pace, low energy, easy background listening', rules: { featurePreset: 'chill', trackTiers: { include: ['belter', 'decent'], exclude: [] } } },
    { id: 'tmpl_latenight',  name: 'Late Night',   description: 'Club vibes — fast, energetic, dancefloor-ready', rules: { featurePreset: 'club', artistTiers: { include: ['belter', 'decent'], exclude: [] }, trackTiers: { include: [], exclude: [] } } },
  ];
  const existingTemplateIds = new Set(
    db.prepare('SELECT id FROM playlist_rule_templates WHERE is_builtin = 1').all().map((r) => r.id),
  );
  const insertTemplate = db.prepare(`
    INSERT OR IGNORE INTO playlist_rule_templates (id, user_plex_id, name, description, rules, is_builtin)
    VALUES (?, '', ?, ?, ?, 1)
  `);
  for (const t of BUILTIN_TEMPLATES) {
    if (!existingTemplateIds.has(t.id)) {
      insertTemplate.run(t.id, t.name, t.description, JSON.stringify(t.rules));
    }
  }

  backfillPlaylistTrackIdentity(db);

  return db;
}

// ─── Session helpers ──────────────────────────────────────────────────────────

export function openSession(db, {
  sessionKey, userPlexId, plexRatingKey,
  trackTitle, artistName, albumName, libraryKey,
  trackDurationMs, startedAt, eventSource,
  playerScope = '',
  playbackState = 'playing',
  lastPositionMs = 0,
  maxPositionMs = 0,
  accumulatedMs = 0,
  playingSince = null,
  lastEventAt = Date.now(),
}) {
  db.prepare(`
    INSERT OR REPLACE INTO open_sessions
      (session_key, user_plex_id, plex_rating_key, track_title, artist_name,
       album_name, library_key, track_duration_ms, player_scope, playback_state,
       last_position_ms, max_position_ms, accumulated_ms, playing_since, last_event_at,
       started_at, event_source)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `).run(
    sessionKey, userPlexId, plexRatingKey,
    trackTitle || '', artistName || '', albumName || '', libraryKey || '',
    trackDurationMs || 0,
    playerScope || '',
    playbackState || 'playing',
    Math.max(0, Number(lastPositionMs || 0)),
    Math.max(0, Number(maxPositionMs || 0)),
    Math.max(0, Number(accumulatedMs || 0)),
    playingSince || null,
    lastEventAt || Date.now(),
    startedAt,
    eventSource || 'tautulli',
  );
}

export function getOpenSession(db, sessionKey) {
  return db.prepare('SELECT * FROM open_sessions WHERE session_key = ?').get(sessionKey) || null;
}

export function closeSession(db, sessionKey) {
  db.prepare('DELETE FROM open_sessions WHERE session_key = ?').run(sessionKey);
}

export function expireOldSessions(db, olderThanMs = 4 * 60 * 60 * 1000) {
  const cutoff = Date.now() - olderThanMs;
  const stale = db.prepare('SELECT * FROM open_sessions WHERE started_at < ?').all(cutoff);
  if (stale.length) {
    db.prepare('DELETE FROM open_sessions WHERE started_at < ?').run(cutoff);
  }
  return stale;
}

// ─── Event recording ──────────────────────────────────────────────────────────

export function recordPlayEvent(db, {
  userPlexId, plexRatingKey, trackTitle, artistName, albumName, libraryKey,
  startedAt, endedAt, durationMs, trackDurationMs, isSkip, eventSource, sessionKey,
}) {
  const result = db.prepare(`
    INSERT INTO play_events
      (user_plex_id, plex_rating_key, track_title, artist_name, album_name,
       library_key, started_at, ended_at, duration_ms, track_duration_ms,
       is_skip, event_source, session_key)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `).run(
    userPlexId, plexRatingKey,
    trackTitle || '', artistName || '', albumName || '', libraryKey || '',
    startedAt, endedAt || null,
    durationMs || 0, trackDurationMs || 0,
    isSkip ? 1 : 0,
    eventSource || 'tautulli',
    sessionKey || '',
  );
  return result.lastInsertRowid;
}

// ─── Preset definitions ───────────────────────────────────────────────────────
// Single source of truth — imported by wizard.js, webhooks.js, and settings pages.

export const PRESET_VALUES = {
  cautious:   { skipThresholdSeconds: 20, completionThresholdSeconds: 20, skipWeight: -0.5, belterWeight: 0.5,  artistSkipRank: 1, artistBelterRank: 9, songSkipLimit: 3 },
  measured:   { skipThresholdSeconds: 30, completionThresholdSeconds: 30, skipWeight: -1,   belterWeight: 1,    artistSkipRank: 2, artistBelterRank: 8, songSkipLimit: 2 },
  aggressive: { skipThresholdSeconds: 40, completionThresholdSeconds: 40, skipWeight: -1.5, belterWeight: 1.5,  artistSkipRank: 3, artistBelterRank: 7, songSkipLimit: 1 },
};

// Resolve the effective smart config for a user.
// Priority: user's chosen preset → admin's default preset → admin's custom values.
export function resolveUserSmartConfig(db, config, userId) {
  if (userId) {
    const prefs = getUserPreferences(db, userId);
    const userPreset = prefs?.smartConfig?.preset;
    if (userPreset && PRESET_VALUES[userPreset]) return { ...PRESET_VALUES[userPreset] };
  }
  const adminDefaultPreset = config?.smartPlaylist?.defaultPreset;
  if (adminDefaultPreset && PRESET_VALUES[adminDefaultPreset]) return { ...PRESET_VALUES[adminDefaultPreset] };
  return config?.smartPlaylist || {};
}

// ─── Tier classification ──────────────────────────────────────────────────────

// Classify a play into a tier based on how long the user listened.
// Returns: 'skip' | 'decent' | 'half-decent' | 'belter'
// (Tracks with no play are implicitly 'curatorr' — the default column value.)
export function classifyTier(listenedMs, trackDurationMs, smartConfig) {
  const skipMs = (Number(smartConfig.skipThresholdSeconds) || 30) * 1000;
  const completionMs = (Number(smartConfig.completionThresholdSeconds) || 30) * 1000;
  if (listenedMs < skipMs) return 'skip';
  if (trackDurationMs > 0 && listenedMs >= trackDurationMs - completionMs) return 'belter';
  if (trackDurationMs > 0 && listenedMs >= trackDurationMs * 0.5) return 'decent';
  return 'half-decent';
}

// Map a tier name to its weight value.
// half-decent = skipWeight / 2; decent = belterWeight / 2 (always derived, never stored).
function _tierWeight(tier, smartConfig) {
  const skipW   = Number(smartConfig.skipWeight)   || -1;
  const belterW = Number(smartConfig.belterWeight) || 1;
  switch (tier) {
    case 'skip':        return skipW;
    case 'half-decent': return skipW / 2;
    case 'decent':      return belterW / 2;
    case 'belter':      return belterW;
    default:            return 0; // 'curatorr' (unheard)
  }
}

// ─── Stats update ─────────────────────────────────────────────────────────────

// Returns { scoreDelta, tier, isSkip }
// scoreDelta is the change to apply to the artist's ranking_score.
export function updateTrackStats(db, {
  userPlexId, plexRatingKey, trackTitle, artistName, albumName,
  listenedMs, trackDurationMs, playedAt, songSkipLimit, smartConfig,
}) {
  const now = Date.now();
  const tier = classifyTier(listenedMs, trackDurationMs, smartConfig);
  const weight = _tierWeight(tier, smartConfig);
  const isSkip = tier === 'skip';

  const existing = db.prepare(
    'SELECT * FROM track_stats WHERE plex_rating_key = ? AND user_plex_id = ?',
  ).get(plexRatingKey, userPlexId);

  let scoreDelta = 0;

  if (!existing) {
    // First play: previous tier was 'curatorr' (weight 0), so delta = new weight
    scoreDelta = weight;
    db.prepare(`
      INSERT INTO track_stats
        (plex_rating_key, user_plex_id, track_title, artist_name, album_name,
         play_count, skip_count, consecutive_skips, excluded_from_smart,
         tier, tier_weight,
         last_played_at, last_skipped_at, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      plexRatingKey, userPlexId,
      trackTitle || '', artistName || '', albumName || '',
      isSkip ? 0 : 1,
      isSkip ? 1 : 0,
      isSkip ? 1 : 0,
      0,
      tier, weight,
      isSkip ? null : playedAt,
      isSkip ? playedAt : null,
      now,
    );
  } else {
    const prevTier = existing.tier || 'curatorr';
    const prevWeight = existing.tier_weight ?? 0;
    // Only apply delta when the tier actually changes
    if (tier !== prevTier) scoreDelta = weight - prevWeight;

    const newPlayCount = isSkip ? existing.play_count : existing.play_count + 1;
    const newSkipCount = isSkip ? existing.skip_count + 1 : existing.skip_count;
    // Once excluded, a play cannot redeem the track — only manual inclusion can. While still active,
    // a play decrements consecutive skips by 1 (rather than resetting) so recovery is gradual.
    const alreadyExcluded = existing.excluded_from_smart === 1 && existing.manually_included !== 1;
    const newConsecutive = isSkip
      ? existing.consecutive_skips + 1
      : alreadyExcluded ? existing.consecutive_skips : Math.max(0, existing.consecutive_skips - 1);
    const newExcluded = existing.manually_included
      ? 0
      : (newConsecutive >= songSkipLimit ? 1 : existing.excluded_from_smart);

    db.prepare(`
      UPDATE track_stats SET
        track_title = ?, artist_name = ?, album_name = ?,
        play_count = ?, skip_count = ?, consecutive_skips = ?,
        excluded_from_smart = ?,
        tier = ?, tier_weight = ?,
        last_played_at = ?, last_skipped_at = ?, updated_at = ?
      WHERE plex_rating_key = ? AND user_plex_id = ?
    `).run(
      trackTitle || existing.track_title,
      artistName || existing.artist_name,
      albumName || existing.album_name,
      newPlayCount, newSkipCount, newConsecutive, newExcluded,
      tier, weight,
      isSkip ? existing.last_played_at : playedAt,
      isSkip ? playedAt : existing.last_skipped_at,
      now,
      plexRatingKey, userPlexId,
    );
  }

  return { scoreDelta, tier, isSkip };
}

export function updateArtistStats(db, {
  userPlexId, artistName, isSkip, playedAt, scoreDelta,
}) {
  const now = Date.now();
  const existing = db.prepare(
    'SELECT * FROM artist_stats WHERE artist_name = ? AND user_plex_id = ?',
  ).get(artistName, userPlexId);

  if (!existing) {
    const newScore = Math.min(10, Math.max(0, 5.0 + (scoreDelta || 0)));
    db.prepare(`
      INSERT INTO artist_stats
        (artist_name, user_plex_id, play_count, skip_count, consecutive_skips,
         excluded_from_smart, ranking_score, last_played_at, last_skipped_at, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      artistName, userPlexId,
      isSkip ? 0 : 1,
      isSkip ? 1 : 0,
      isSkip ? 1 : 0,
      0,
      newScore,
      isSkip ? null : playedAt,
      isSkip ? playedAt : null,
      now,
    );
  } else {
    const newPlayCount = isSkip ? existing.play_count : existing.play_count + 1;
    const newSkipCount = isSkip ? existing.skip_count + 1 : existing.skip_count;
    const newConsecutive = isSkip ? existing.consecutive_skips + 1 : 0;
    const currentScore = existing.ranking_score ?? 5.0;
    const newScore = Math.min(10, Math.max(0, currentScore + (scoreDelta || 0)));
    // manually_excluded is respected; auto-exclusion now driven by ranking_score at playlist build time
    const newExcluded = existing.manually_excluded ? 1 : 0;

    db.prepare(`
      UPDATE artist_stats SET
        play_count = ?, skip_count = ?, consecutive_skips = ?,
        excluded_from_smart = ?, ranking_score = ?,
        last_played_at = ?, last_skipped_at = ?, updated_at = ?
      WHERE artist_name = ? AND user_plex_id = ?
    `).run(
      newPlayCount, newSkipCount, newConsecutive, newExcluded, newScore,
      isSkip ? existing.last_played_at : playedAt,
      isSkip ? playedAt : existing.last_skipped_at,
      now,
      artistName, userPlexId,
    );
  }
}

// ─── Tri-state filter parser ──────────────────────────────────────────────────

// Normalises genres/moods/tags into { include: Set|null, exclude: Set|null, includeMode }.
// Accepts legacy flat arrays (treated as include-only) and new { include, exclude, includeMode } objects.
export function parseTriStateFilter(value) {
  if (!value) return { include: null, exclude: null, includeMode: 'any' };
  if (Array.isArray(value)) {
    return value.length ? { include: new Set(value), exclude: null, includeMode: 'any' } : { include: null, exclude: null, includeMode: 'any' };
  }
  const inc = Array.isArray(value.include) && value.include.length ? new Set(value.include) : null;
  const exc = Array.isArray(value.exclude) && value.exclude.length ? new Set(value.exclude) : null;
  return { include: inc, exclude: exc, includeMode: value.includeMode === 'all' ? 'all' : 'any' };
}

// ─── Signal events ────────────────────────────────────────────────────────────

export function recordSignalEvent(db, { userPlexId, plexRatingKey, artistName = '', signalType, signalValue = 1.0, sourceContext = '' }) {
  db.prepare(`
    INSERT INTO signal_events (user_plex_id, plex_rating_key, artist_name, signal_type, signal_value, source_context)
    VALUES (?, ?, ?, ?, ?, ?)
  `).run(userPlexId, plexRatingKey, artistName, signalType, signalValue, sourceContext);
}

export function getSignalBonus(db, userPlexId, plexRatingKey) {
  const WINDOW_MS = 90 * 24 * 60 * 60 * 1000;
  const rows = db.prepare(`
    SELECT signal_type, signal_value FROM signal_events
    WHERE user_plex_id = ? AND plex_rating_key = ? AND created_at > ?
    ORDER BY created_at DESC LIMIT 50
  `).all(userPlexId, plexRatingKey, Date.now() - WINDOW_MS);
  let bonus = 0;
  for (const row of rows) {
    if (row.signal_type === 'playlist_add')    bonus += 0.5;
    if (row.signal_type === 'playlist_remove') bonus -= 0.3;
    if (row.signal_type === 'session_replay')  bonus += 0.4;
    if (row.signal_type === 'plex_rating')     bonus += (row.signal_value / 5) * 1.5;
  }
  return Math.max(-2, Math.min(4, bonus));
}

// ─── Rule templates ───────────────────────────────────────────────────────────

export function listRuleTemplates(db, userPlexId) {
  function parseTemplatePayload(raw) {
    let parsed = {};
    try {
      parsed = JSON.parse(raw || '{}') || {};
    } catch {
      parsed = {};
    }
    const hasEnvelope = parsed && typeof parsed === 'object'
      && !Array.isArray(parsed)
      && (Object.prototype.hasOwnProperty.call(parsed, 'rules')
        || Object.prototype.hasOwnProperty.call(parsed, 'trackFilters')
        || Object.prototype.hasOwnProperty.call(parsed, 'startingPointId'));
    const rules = hasEnvelope && parsed.rules && typeof parsed.rules === 'object' && !Array.isArray(parsed.rules)
      ? parsed.rules
      : (parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : {});
    const trackFilters = hasEnvelope && parsed.trackFilters && typeof parsed.trackFilters === 'object'
      ? parsed.trackFilters
      : null;
    const startingPointId = hasEnvelope && typeof parsed.startingPointId === 'string'
      ? parsed.startingPointId
      : 'blank';
    return { rules, trackFilters, startingPointId };
  }
  return db.prepare(`
    SELECT * FROM playlist_rule_templates
    WHERE is_builtin = 1 OR user_plex_id = ?
    ORDER BY is_builtin DESC, created_at ASC
  `).all(userPlexId).map((r) => {
    const payload = parseTemplatePayload(r.rules);
    return {
      ...r,
      rules: payload.rules,
      trackFilters: payload.trackFilters,
      startingPointId: payload.startingPointId,
    };
  });
}

export function saveRuleTemplate(db, userPlexId, { name, description, rules, trackFilters, startingPointId }) {
  const now = Date.now();
  const id = 'utmpl_' + now.toString(36) + Math.random().toString(36).slice(2, 6);
  const payload = JSON.stringify({
    rules: rules || {},
    trackFilters: trackFilters && typeof trackFilters === 'object' ? trackFilters : null,
    startingPointId: typeof startingPointId === 'string' && startingPointId.trim() ? startingPointId.trim() : 'blank',
  });
  db.prepare(`
    INSERT INTO playlist_rule_templates (id, user_plex_id, name, description, rules, is_builtin, created_at, updated_at)
    VALUES (?, ?, ?, ?, ?, 0, ?, ?)
  `).run(id, userPlexId, name, description || '', payload, now, now);
  return id;
}

export function updateRuleTemplate(db, id, userPlexId, { name, description, rules, trackFilters, startingPointId }) {
  const now = Date.now();
  const payload = JSON.stringify({
    rules: rules || {},
    trackFilters: trackFilters && typeof trackFilters === 'object' ? trackFilters : null,
    startingPointId: typeof startingPointId === 'string' && startingPointId.trim() ? startingPointId.trim() : 'blank',
  });
  return db.prepare(`
    UPDATE playlist_rule_templates
    SET name = ?, description = ?, rules = ?, updated_at = ?
    WHERE id = ? AND user_plex_id = ? AND is_builtin = 0
  `).run(name, description || '', payload, now, id, userPlexId);
}

export function deleteRuleTemplate(db, id, userPlexId) {
  db.prepare(`
    DELETE FROM playlist_rule_templates WHERE id = ? AND user_plex_id = ? AND is_builtin = 0
  `).run(id, userPlexId);
}

// Update only the tier/tier_weight on an existing track_stats row (no counter changes).
// Used when a play event is retroactively corrected to a longer listened duration.
// Returns { tier, scoreDelta } where scoreDelta is the change to apply to artist ranking_score.
export function updateTrackTierOnly(db, { userPlexId, plexRatingKey, listenedMs, trackDurationMs, smartConfig }) {
  const tier = classifyTier(listenedMs, trackDurationMs, smartConfig);
  const weight = _tierWeight(tier, smartConfig);
  const existing = db.prepare(
    'SELECT tier, tier_weight FROM track_stats WHERE plex_rating_key = ? AND user_plex_id = ?',
  ).get(plexRatingKey, userPlexId);
  if (!existing) return { tier, scoreDelta: 0 };
  const prevTier = existing.tier || 'curatorr';
  const prevWeight = existing.tier_weight ?? 0;
  const scoreDelta = tier !== prevTier ? weight - prevWeight : 0;
  if (tier !== prevTier) {
    db.prepare(
      'UPDATE track_stats SET tier = ?, tier_weight = ?, updated_at = ? WHERE plex_rating_key = ? AND user_plex_id = ?',
    ).run(tier, weight, Date.now(), plexRatingKey, userPlexId);
  }
  return { tier, scoreDelta };
}

// Adjust an artist's ranking_score by a delta without touching any counters.
// Used alongside updateTrackTierOnly when a tier change requires propagating the score delta.
export function adjustArtistScore(db, { userPlexId, artistName, scoreDelta }) {
  if (!scoreDelta) return;
  const existing = db.prepare(
    'SELECT ranking_score FROM artist_stats WHERE artist_name = ? AND user_plex_id = ?',
  ).get(artistName, userPlexId);
  if (!existing) return;
  const newScore = Math.min(10, Math.max(0, (existing.ranking_score ?? 5.0) + scoreDelta));
  db.prepare(
    'UPDATE artist_stats SET ranking_score = ?, updated_at = ? WHERE artist_name = ? AND user_plex_id = ?',
  ).run(newScore, Date.now(), artistName, userPlexId);
}

function _eventTime(event) {
  return Number(event?.ended_at || event?.started_at || Date.now());
}

function _classifyReplayedEvent(event, smartConfig) {
  const eventSource = String(event?.event_source || '').trim().toLowerCase();
  // Scrobble-only sources carry no listen time: each row means the track was played through.
  const isScrobbleOnly = eventSource === 'lastfm_sync' || eventSource === 'lastfm_backfill' || eventSource === 'plex_history';
  if (isScrobbleOnly && Number(event?.is_skip || 0) === 0) {
    const trackDurationMs = Number(event?.track_duration_ms || 0);
    return trackDurationMs > 0
      ? classifyTier(trackDurationMs, trackDurationMs, smartConfig)
      : 'belter';
  }
  return classifyTier(event?.duration_ms || 0, event?.track_duration_ms || 0, smartConfig);
}

function _rebuildTrackSnapshot(existing, events, { songSkipLimit, smartConfig }) {
  const manualExcluded = Number(existing?.manually_excluded || 0);
  const manualIncluded = Number(existing?.manually_included || 0);
  let playCount = 0;
  let skipCount = 0;
  let consecutiveSkips = 0;
  let autoExcluded = 0;
  let lastPlayedAt = null;
  let lastSkippedAt = null;
  let trackTitle = String(existing?.track_title || '').trim();
  let artistName = String(existing?.artist_name || '').trim();
  let albumName = String(existing?.album_name || '').trim();
  let tier = existing?.tier || 'curatorr';
  let tierWeight = existing?.tier_weight ?? 0;

  for (const event of events) {
    const eventTier = _classifyReplayedEvent(event, smartConfig);
    const isSkip = eventTier === 'skip';
    const eventAt = _eventTime(event);

    if (event.track_title) trackTitle = event.track_title;
    if (event.artist_name) artistName = event.artist_name;
    if (event.album_name) albumName = event.album_name;

    if (isSkip) {
      skipCount += 1;
      consecutiveSkips += 1;
      lastSkippedAt = eventAt;
      if (!manualIncluded && consecutiveSkips >= songSkipLimit) autoExcluded = 1;
    } else {
      playCount += 1;
      lastPlayedAt = eventAt;
      const alreadyExcluded = (manualExcluded || autoExcluded) === 1 && manualIncluded !== 1;
      consecutiveSkips = alreadyExcluded ? consecutiveSkips : Math.max(0, consecutiveSkips - 1);
    }

    tier = eventTier;
    tierWeight = _tierWeight(eventTier, smartConfig);
  }

  return {
    trackTitle,
    artistName,
    albumName,
    playCount,
    skipCount,
    consecutiveSkips,
    excludedFromSmart: manualIncluded ? 0 : (manualExcluded ? 1 : autoExcluded),
    manuallyExcluded: manualExcluded,
    manuallyIncluded: manualIncluded,
    tier,
    tierWeight,
    lastPlayedAt,
    lastSkippedAt,
  };
}

export function rebuildTrackStatsFromEvents(db, {
  userPlexId, plexRatingKey, songSkipLimit, smartConfig,
}) {
  const existing = db.prepare(
    'SELECT * FROM track_stats WHERE plex_rating_key = ? AND user_plex_id = ?',
  ).get(plexRatingKey, userPlexId);
  const events = db.prepare(`
    SELECT id, track_title, artist_name, album_name, started_at, ended_at, duration_ms, track_duration_ms, is_skip, event_source
    FROM play_events
    WHERE user_plex_id = ? AND plex_rating_key = ?
    ORDER BY started_at ASC, id ASC
  `).all(userPlexId, plexRatingKey);

  if (!events.length) {
    if (existing && !existing.manually_excluded && !existing.manually_included) {
      db.prepare('DELETE FROM track_stats WHERE plex_rating_key = ? AND user_plex_id = ?').run(plexRatingKey, userPlexId);
    }
    return null;
  }

  const snapshot = _rebuildTrackSnapshot(existing, events, { songSkipLimit, smartConfig });
  const now = Date.now();

  if (existing) {
    db.prepare(`
      UPDATE track_stats SET
        track_title = ?, artist_name = ?, album_name = ?,
        play_count = ?, skip_count = ?, consecutive_skips = ?,
        excluded_from_smart = ?, manually_excluded = ?, manually_included = ?,
        tier = ?, tier_weight = ?,
        last_played_at = ?, last_skipped_at = ?, updated_at = ?
      WHERE plex_rating_key = ? AND user_plex_id = ?
    `).run(
      snapshot.trackTitle,
      snapshot.artistName,
      snapshot.albumName,
      snapshot.playCount,
      snapshot.skipCount,
      snapshot.consecutiveSkips,
      snapshot.excludedFromSmart,
      snapshot.manuallyExcluded,
      snapshot.manuallyIncluded,
      snapshot.tier,
      snapshot.tierWeight,
      snapshot.lastPlayedAt,
      snapshot.lastSkippedAt,
      now,
      plexRatingKey,
      userPlexId,
    );
  } else {
    db.prepare(`
      INSERT INTO track_stats
        (plex_rating_key, user_plex_id, track_title, artist_name, album_name,
         play_count, skip_count, consecutive_skips, excluded_from_smart,
         manually_excluded, manually_included, tier, tier_weight,
         last_played_at, last_skipped_at, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      plexRatingKey,
      userPlexId,
      snapshot.trackTitle,
      snapshot.artistName,
      snapshot.albumName,
      snapshot.playCount,
      snapshot.skipCount,
      snapshot.consecutiveSkips,
      snapshot.excludedFromSmart,
      snapshot.manuallyExcluded,
      snapshot.manuallyIncluded,
      snapshot.tier,
      snapshot.tierWeight,
      snapshot.lastPlayedAt,
      snapshot.lastSkippedAt,
      now,
    );
  }

  return snapshot;
}

export function rebuildArtistStatsFromEvents(db, { userPlexId, artistName, smartConfig }) {
  const existing = db.prepare(
    'SELECT * FROM artist_stats WHERE artist_name = ? AND user_plex_id = ?',
  ).get(artistName, userPlexId);
  const events = db.prepare(`
    SELECT id, started_at, ended_at, duration_ms, track_duration_ms, is_skip, event_source
    FROM play_events
    WHERE user_plex_id = ? AND artist_name = ?
    ORDER BY started_at ASC, id ASC
  `).all(userPlexId, artistName);

  if (!events.length) {
    if (existing && !existing.manually_excluded && !existing.manually_included) {
      db.prepare('DELETE FROM artist_stats WHERE artist_name = ? AND user_plex_id = ?').run(artistName, userPlexId);
    }
    return null;
  }

  const manualExcluded = Number(existing?.manually_excluded || 0);
  const manualIncluded = Number(existing?.manually_included || 0);
  let playCount = 0;
  let skipCount = 0;
  let consecutiveSkips = 0;
  let rankingScore = 5.0;
  let lastPlayedAt = null;
  let lastSkippedAt = null;

  for (const event of events) {
    const tier = _classifyReplayedEvent(event, smartConfig);
    const weight = _tierWeight(tier, smartConfig);
    const isSkip = tier === 'skip';
    const eventAt = _eventTime(event);
    rankingScore = Math.min(10, Math.max(0, rankingScore + weight));
    if (isSkip) {
      skipCount += 1;
      consecutiveSkips += 1;
      lastSkippedAt = eventAt;
    } else {
      playCount += 1;
      consecutiveSkips = 0;
      lastPlayedAt = eventAt;
    }
  }

  const now = Date.now();
  if (existing) {
    db.prepare(`
      UPDATE artist_stats SET
        play_count = ?, skip_count = ?, consecutive_skips = ?,
        excluded_from_smart = ?, manually_excluded = ?, manually_included = ?,
        ranking_score = ?, last_played_at = ?, last_skipped_at = ?, updated_at = ?
      WHERE artist_name = ? AND user_plex_id = ?
    `).run(
      playCount,
      skipCount,
      consecutiveSkips,
      manualExcluded ? 1 : 0,
      manualExcluded,
      manualIncluded,
      rankingScore,
      lastPlayedAt,
      lastSkippedAt,
      now,
      artistName,
      userPlexId,
    );
  } else {
    db.prepare(`
      INSERT INTO artist_stats
        (artist_name, user_plex_id, play_count, skip_count, consecutive_skips,
         excluded_from_smart, manually_excluded, manually_included,
         ranking_score, last_played_at, last_skipped_at, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      artistName,
      userPlexId,
      playCount,
      skipCount,
      consecutiveSkips,
      manualExcluded ? 1 : 0,
      manualExcluded,
      manualIncluded,
      rankingScore,
      lastPlayedAt,
      lastSkippedAt,
      now,
    );
  }

  return {
    playCount,
    skipCount,
    consecutiveSkips,
    rankingScore,
    lastPlayedAt,
    lastSkippedAt,
  };
}

// ─── Query helpers ────────────────────────────────────────────────────────────

export function getExcludedTrackKeys(db, userPlexId) {
  return db.prepare(
    'SELECT plex_rating_key FROM track_stats WHERE user_plex_id = ? AND excluded_from_smart = 1 AND manually_included = 0',
  ).all(userPlexId).map((r) => r.plex_rating_key);
}

export function getManuallyIncludedArtists(db, userPlexId) {
  return db.prepare(
    'SELECT artist_name FROM artist_stats WHERE user_plex_id = ? AND manually_included = 1',
  ).all(userPlexId).map((r) => r.artist_name);
}

export function getResolvedUserArtistFilters(db, config, userPlexId) {
  const prefs = userPlexId ? getUserPreferences(db, userPlexId) : { likedArtists: [], ignoredArtists: [] };
  let mustIncludeArtists = dedupeMasterArtistNames(Array.isArray(prefs?.likedArtists) ? prefs.likedArtists : []);
  let neverIncludeArtists = dedupeMasterArtistNames(Array.isArray(prefs?.ignoredArtists) ? prefs.ignoredArtists : []);

  if (!mustIncludeArtists.length && !neverIncludeArtists.length) {
    mustIncludeArtists = dedupeMasterArtistNames(Array.isArray(config?.filters?.mustIncludeArtists) ? config.filters.mustIncludeArtists : []);
    neverIncludeArtists = dedupeMasterArtistNames(Array.isArray(config?.filters?.neverIncludeArtists) ? config.filters.neverIncludeArtists : []);
  }

  const curatorMustIncludeArtists = userPlexId ? getManuallyIncludedArtists(db, userPlexId) : [];

  return {
    mustIncludeArtists: dedupeMasterArtistNames([...mustIncludeArtists, ...curatorMustIncludeArtists]),
    neverIncludeArtists: dedupeMasterArtistNames([...neverIncludeArtists]),
  };
}

// Artists whose ranking_score is at or below the skip threshold (default ≤ 2).
export function getSkipTierArtists(db, userPlexId, threshold = 2) {
  return db.prepare(
    'SELECT artist_name FROM artist_stats WHERE user_plex_id = ? AND ranking_score <= ? AND manually_included = 0',
  ).all(userPlexId, threshold).map((r) => r.artist_name);
}

// Rating keys of tracks that have been heard at least once (tier != 'curatorr').
export function getPlayedTrackKeys(db, userPlexId) {
  return new Set(
    db.prepare(
      "SELECT plex_rating_key FROM track_stats WHERE user_plex_id = ? AND tier != 'curatorr'",
    ).all(userPlexId).map((r) => r.plex_rating_key),
  );
}

export function getTopArtists(db, userPlexId, limit = 20) {
  const filter = userPlexId
    ? "WHERE user_plex_id = ? AND LOWER(artist_name) != 'various artists'"
    : "WHERE LOWER(artist_name) != 'various artists'";
  const params = userPlexId ? [userPlexId, limit] : [limit];
  return db.prepare(`
    SELECT artist_name,
           play_count AS total_plays,
           skip_count AS total_skips,
           consecutive_skips AS skip_streak,
           CAST(play_count AS REAL) / MAX(play_count + skip_count, 1) AS play_ratio,
           excluded_from_smart AS excluded,
           manually_excluded,
           manually_included,
           ranking_score,
           last_played_at
    FROM artist_stats
    ${filter}
    ORDER BY play_count DESC
    LIMIT ?
  `).all(...params);
}

export function getArtistRankSnapshot(db, userPlexId, artistName) {
  const row = db.prepare(`
    SELECT artist_name,
           play_count,
           skip_count,
           ranking_score,
           consecutive_skips,
           last_played_at,
           last_skipped_at,
           updated_at
    FROM artist_stats
    WHERE user_plex_id = ? AND artist_name = ?
    LIMIT 1
  `).get(userPlexId, artistName);
  if (!row) return null;
  return {
    artistName: row.artist_name,
    playCount: Number(row.play_count || 0),
    skipCount: Number(row.skip_count || 0),
    rankingScore: Number(row.ranking_score || 0),
    consecutiveSkips: Number(row.consecutive_skips || 0),
    lastPlayedAt: row.last_played_at,
    lastSkippedAt: row.last_skipped_at,
    updatedAt: row.updated_at,
  };
}

export function getTopTracks(db, userPlexId, limit = 20) {
  const filter = userPlexId
    ? "WHERE ts.user_plex_id = ? AND LOWER(ts.artist_name) != 'various artists'"
    : "WHERE LOWER(ts.artist_name) != 'various artists'";
  const params = userPlexId ? [userPlexId, limit] : [limit];
  return db.prepare(`
    SELECT ts.plex_rating_key AS rating_key,
           ts.track_title, ts.artist_name, ts.album_name,
           ts.play_count AS total_plays,
           ts.skip_count AS total_skips,
           ts.consecutive_skips AS skip_streak,
           ts.excluded_from_smart AS excluded,
           ts.manually_excluded,
           ts.manually_included AS force_included,
           ts.tier,
           ts.last_played_at,
           COALESCE(mt.rating_count, 0) AS rating_count
    FROM track_stats ts
    LEFT JOIN master_tracks mt ON mt.rating_key = ts.plex_rating_key
    ${filter}
    ORDER BY ts.play_count DESC
    LIMIT ?
  `).all(...params);
}

export function getRecentHistory(db, userPlexId, limit = 50, offset = 0) {
  const filter = userPlexId ? 'WHERE pe.user_plex_id = ?' : 'WHERE 1=1';
  const params = userPlexId ? [userPlexId, limit, offset] : [limit, offset];
  return db.prepare(`
    SELECT pe.id, pe.user_plex_id, pe.plex_rating_key, pe.track_title, pe.artist_name, pe.album_name,
           pe.started_at, pe.ended_at, pe.duration_ms, pe.track_duration_ms,
           pe.is_skip, pe.event_source,
           COALESCE(ts.tier, 'curatorr') AS current_tier,
           COALESCE(ts.excluded_from_smart, 0) AS current_excluded,
           COALESCE(ts.manually_included, 0) AS current_force_included,
           COALESCE(mt.rating_count, 0) AS rating_count
    FROM play_events pe
    LEFT JOIN track_stats ts
      ON ts.user_plex_id = pe.user_plex_id
     AND ts.plex_rating_key = pe.plex_rating_key
    LEFT JOIN master_tracks mt
      ON mt.rating_key = pe.plex_rating_key
    ${filter}
    ORDER BY pe.started_at DESC
    LIMIT ? OFFSET ?
  `).all(...params);
}

// Splits a list of values bound into an `IN (...)` clause into chunks well under SQLite's
// bound-parameter limit (32,766 in current builds, 999 in older ones).
const SQL_PARAM_CHUNK_SIZE = 500;
function chunkSqlParams(values, size = SQL_PARAM_CHUNK_SIZE) {
  const chunks = [];
  for (let index = 0; index < values.length; index += size) chunks.push(values.slice(index, index + size));
  return chunks;
}

export function getAlbumPopularTrackRanks(db, ratingKeys = []) {
  const keys = [...new Set((Array.isArray(ratingKeys) ? ratingKeys : [])
    .map((value) => String(value || '').trim())
    .filter(Boolean))];
  if (!keys.length) return new Map();
  if (keys.length > SQL_PARAM_CHUNK_SIZE) {
    const merged = new Map();
    for (const chunk of chunkSqlParams(keys)) {
      for (const [key, value] of getAlbumPopularTrackRanks(db, chunk)) merged.set(key, value);
    }
    return merged;
  }
  const placeholders = keys.map(() => '?').join(', ');
  // Rank only the albums the requested tracks belong to (not the whole library): same result, ~100x faster on a
  // large library, using idx_master_tracks_artist_album_norm.
  const rows = db.prepare(`
    WITH target AS (
      SELECT DISTINCT LOWER(TRIM(artist_name)) AS artist_key, LOWER(TRIM(album_name)) AS album_key
      FROM master_tracks
      WHERE rating_key IN (${placeholders})
        AND TRIM(album_name) != ''
        AND rating_count > 0
    ),
    ranked AS (
      SELECT
        m.rating_key,
        m.rating_count,
        ROW_NUMBER() OVER (
          PARTITION BY LOWER(TRIM(m.artist_name)), LOWER(TRIM(m.album_name))
          ORDER BY m.rating_count DESC, m.view_count DESC, LOWER(TRIM(m.track_title)) ASC, m.rating_key ASC
        ) AS popularity_rank
      FROM target t
      JOIN master_tracks m
        ON LOWER(TRIM(m.artist_name)) = t.artist_key
       AND LOWER(TRIM(m.album_name)) = t.album_key
      WHERE TRIM(m.album_name) != ''
        AND m.rating_count > 0
    )
    SELECT rating_key, rating_count, popularity_rank
    FROM ranked
    WHERE popularity_rank <= 3
      AND rating_key IN (${placeholders})
  `).all(...keys, ...keys);
  return new Map(rows.map((row) => [
    String(row.rating_key || ''),
    {
      rank: Number(row.popularity_rank || 0),
      ratingCount: Number(row.rating_count || 0),
    },
  ]));
}

// Returns a Set of plex_rating_key for tracks listened through to within completionThresholdMs of the end.
export function getCompletedTrackKeys(db, userPlexId, completionThresholdMs = 20000) {
  const filter = userPlexId
    ? 'WHERE user_plex_id = ? AND track_duration_ms > 0 AND duration_ms >= track_duration_ms - ?'
    : 'WHERE track_duration_ms > 0 AND duration_ms >= track_duration_ms - ?';
  const params = userPlexId ? [userPlexId, completionThresholdMs] : [completionThresholdMs];
  const rows = db.prepare(`SELECT DISTINCT plex_rating_key FROM play_events ${filter}`).all(...params);
  return new Set(rows.map((r) => r.plex_rating_key));
}

export function getPlayStats(db, userPlexId, sinceMs = 0) {
  const filter = userPlexId ? 'WHERE user_plex_id = ? AND started_at >= ?' : 'WHERE started_at >= ?';
  const params = userPlexId ? [userPlexId, sinceMs] : [sinceMs];
  return db.prepare(`
    SELECT
      COUNT(*) AS total_plays,
      SUM(is_skip) AS total_skips,
      COUNT(DISTINCT artist_name) AS unique_artists,
      COUNT(DISTINCT CASE
        WHEN TRIM(album_name) != '' AND TRIM(artist_name) != ''
          THEN TRIM(album_name) || '|||' || TRIM(artist_name)
        ELSE NULL
      END) AS unique_albums,
      COUNT(DISTINCT plex_rating_key) AS unique_tracks,
      SUM(duration_ms) AS total_listen_ms
    FROM play_events
    ${filter}
  `).get(...params);
}

export function getPlayStatsByDay(db, userPlexId, days = 30) {
  const since = Date.now() - days * 24 * 60 * 60 * 1000;
  const filter = userPlexId ? 'WHERE user_plex_id = ? AND started_at >= ?' : 'WHERE started_at >= ?';
  const params = userPlexId ? [userPlexId, since] : [since];
  return db.prepare(`
    SELECT
      date(started_at / 1000, 'unixepoch') AS day,
      COUNT(*) AS plays,
      SUM(is_skip) AS skips
    FROM play_events
    ${filter}
    GROUP BY day
    ORDER BY day ASC
  `).all(...params);
}

export function getAllUserIds(db) {
  const rows = db.prepare(`
    SELECT user_plex_id FROM play_events
    UNION
    SELECT user_plex_id FROM user_preferences WHERE user_wizard_completed = 1
    UNION
    SELECT user_plex_id FROM user_personal_playlists
    UNION
    SELECT user_plex_id FROM user_generated_playlists
  `).all();
  return [...new Set(rows.map((r) => r.user_plex_id))];
}

export function purgeUserScopedMusicData(db, userIds = []) {
  const identities = [...new Set((Array.isArray(userIds) ? userIds : [userIds])
    .map((value) => String(value || '').trim())
    .filter(Boolean))];
  if (!identities.length) {
    return { userIds: [], tableCounts: {}, totalChanges: 0 };
  }

  const lowered = [...new Set(identities.map((value) => value.toLowerCase()))];
  const placeholders = lowered.map(() => '?').join(', ');
  const deleteWhereUser = (table, column = 'user_plex_id') => db.prepare(
    `DELETE FROM ${table} WHERE LOWER(${column}) IN (${placeholders})`,
  );

  const activeAcquisition=db.prepare("SELECT COUNT(*) n FROM acquisition_jobs WHERE LOWER(user_plex_id) IN ("+placeholders+") AND status NOT IN ('imported','cancelled','failed','abandoned')").get(...lowered).n;
  if(activeAcquisition)throw new Error('Finish, cancel or close active acquisitions before clearing this account data.');
  const statements = {
    open_sessions: deleteWhereUser('open_sessions'),
    play_events: deleteWhereUser('play_events'),
    signal_events: deleteWhereUser('signal_events'),
    track_stats: deleteWhereUser('track_stats'),
    artist_stats: deleteWhereUser('artist_stats'),
    playlist_syncs: deleteWhereUser('playlist_syncs'),
    user_preferences: deleteWhereUser('user_preferences'),
    user_playlists: deleteWhereUser('user_playlists'),
    playlist_jobs: deleteWhereUser('playlist_jobs'),
    suggested_artists: deleteWhereUser('suggested_artists'),
    suggested_albums: deleteWhereUser('suggested_albums'),
    suggested_tracks: deleteWhereUser('suggested_tracks'),
    user_generated_playlists: deleteWhereUser('user_generated_playlists'),
    playlist_tracks: deleteWhereUser('playlist_tracks'),
    imported_playlist_unmatched: deleteWhereUser('imported_playlist_unmatched'),
    playlist_artist_state: deleteWhereUser('playlist_artist_state'),
    daily_mix_history: deleteWhereUser('daily_mix_history'),
    lidarr_artist_progress: deleteWhereUser('lidarr_artist_progress'),
    lidarr_usage: deleteWhereUser('lidarr_usage'),
    lidarr_requests: deleteWhereUser('lidarr_requests'),
    acquisition_searches: deleteWhereUser('acquisition_searches'),
    acquisition_jobs: deleteWhereUser('acquisition_jobs'),
    acquisition_files: deleteWhereUser('acquisition_files'),
    user_personal_playlists: deleteWhereUser('user_personal_playlists'),
    playlist_rule_templates: deleteWhereUser('playlist_rule_templates'),
    track_user_ratings: deleteWhereUser('track_user_ratings'),
  };

  const tableCounts = {};
  let totalChanges = 0;
  const tx = db.transaction(() => {
    for (const [table, statement] of Object.entries(statements)) {
      const info = statement.run(...lowered);
      tableCounts[table] = Number(info?.changes || 0);
      totalChanges += tableCounts[table];
    }
  });
  tx();

  return {
    userIds: identities,
    tableCounts,
    totalChanges,
  };
}

export function recordPlaylistSync(db, {
  userPlexId, plexPlaylistId, playlistTitle, trackCount, excludedTracks, excludedArtists, trigger,
  tracksAdded, tracksRemoved,
}) {
  return db.prepare(`
    INSERT INTO playlist_syncs
      (user_plex_id, plex_playlist_id, playlist_title, track_count,
       excluded_tracks, excluded_artists, trigger, synced_at, tracks_added, tracks_removed)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `).run(
    userPlexId, plexPlaylistId, playlistTitle || '',
    trackCount || 0, excludedTracks || 0, excludedArtists || 0,
    trigger || 'auto', Date.now(),
    tracksAdded ?? 0, tracksRemoved ?? 0,
  );
}

export function getLastPlaylistSync(db, userPlexId) {
  return db.prepare(
    'SELECT * FROM playlist_syncs WHERE user_plex_id = ? ORDER BY synced_at DESC LIMIT 1',
  ).get(userPlexId) || null;
}

// ─── Manual override helpers ──────────────────────────────────────────────────

export function setTrackExclusion(db, userPlexId, plexRatingKey, excluded) {
  const existing = db.prepare(
    'SELECT * FROM track_stats WHERE plex_rating_key = ? AND user_plex_id = ?',
  ).get(plexRatingKey, userPlexId);

  if (existing) {
    db.prepare(`
      UPDATE track_stats SET
        manually_excluded = ?,
        manually_included = CASE WHEN ? = 1 THEN 0 ELSE manually_included END,
        excluded_from_smart = ?,
        updated_at = ?
      WHERE plex_rating_key = ? AND user_plex_id = ?
    `).run(excluded ? 1 : 0, excluded ? 1 : 0, excluded ? 1 : 0, Date.now(), plexRatingKey, userPlexId);
  } else {
    db.prepare(`
      INSERT INTO track_stats
        (plex_rating_key, user_plex_id, manually_excluded, excluded_from_smart, updated_at)
      VALUES (?, ?, ?, ?, ?)
    `).run(plexRatingKey, userPlexId, excluded ? 1 : 0, excluded ? 1 : 0, Date.now());
  }
}

export function setTrackInclusion(db, userPlexId, plexRatingKey, included) {
  const existing = db.prepare(
    'SELECT * FROM track_stats WHERE plex_rating_key = ? AND user_plex_id = ?',
  ).get(plexRatingKey, userPlexId);

  if (existing) {
    db.prepare(`
      UPDATE track_stats SET
        manually_included = ?,
        manually_excluded = CASE WHEN ? = 1 THEN 0 ELSE manually_excluded END,
        excluded_from_smart = CASE WHEN ? = 1 THEN 0 ELSE excluded_from_smart END,
        updated_at = ?
      WHERE plex_rating_key = ? AND user_plex_id = ?
    `).run(included ? 1 : 0, included ? 1 : 0, included ? 1 : 0, Date.now(), plexRatingKey, userPlexId);
  } else {
    db.prepare(`
      INSERT INTO track_stats
        (plex_rating_key, user_plex_id, manually_included, updated_at)
      VALUES (?, ?, ?, ?)
    `).run(plexRatingKey, userPlexId, included ? 1 : 0, Date.now());
  }
}

export function resetTrackSkipStreak(db, userPlexId, plexRatingKey) {
  db.prepare(`
    UPDATE track_stats SET
      consecutive_skips = 0,
      excluded_from_smart = CASE WHEN manually_excluded = 0 THEN 0 ELSE excluded_from_smart END,
      updated_at = ?
    WHERE plex_rating_key = ? AND user_plex_id = ?
  `).run(Date.now(), plexRatingKey, userPlexId);
}

export function resetArtistSkipStreak(db, userPlexId, artistName) {
  db.prepare(`
    UPDATE artist_stats SET
      consecutive_skips = 0,
      excluded_from_smart = CASE WHEN manually_excluded = 0 THEN 0 ELSE excluded_from_smart END,
      updated_at = ?
    WHERE artist_name = ? AND user_plex_id = ?
  `).run(Date.now(), artistName, userPlexId);
}

// ─── User preferences ─────────────────────────────────────────────────────────

export function getUserPreferences(db, userPlexId) {
  const row = db.prepare('SELECT * FROM user_preferences WHERE user_plex_id = ?').get(userPlexId);
  if (!row) return {
    likedGenres: [],
    ignoredGenres: [],
    likedArtists: [],
    ignoredArtists: [],
    userWizardCompleted: false,
    smartConfig: null,
    lastfmUsername: '',
    lastfmSyncWatermark: 0,
    lastfmBackfillCursor: 0,
    lastfmEnabledStations: [],
    lastfmStrictMatchStations: [],
    lastfmStationSorts: {},
    lastfmStationFinalOrderings: {},
    listenbrainzUsername: '',
    listenbrainzToken: '',
    listenbrainzEnabledPlaylists: [],
    listenbrainzStrictMatchPlaylists: [],
    listenbrainzPlaylistSorts: {},
    listenbrainzPlaylistFinalOrderings: {},
    spotifyUserId: '',
    spotifyDisplayName: '',
    spotifyAccessToken: '',
    spotifyRefreshToken: '',
    spotifyTokenExpiresAt: 0,
    tidalUserId: '',
    tidalDisplayName: '',
    tidalCountryCode: '',
    tidalAccessToken: '',
    tidalRefreshToken: '',
    tidalTokenExpiresAt: 0,
  };
  return {
    likedGenres: JSON.parse(row.liked_genres || '[]'),
    ignoredGenres: JSON.parse(row.ignored_genres || '[]'),
    likedArtists: JSON.parse(row.liked_artists || '[]'),
    ignoredArtists: JSON.parse(row.ignored_artists || '[]'),
    userWizardCompleted: Boolean(row.user_wizard_completed),
    smartConfig: JSON.parse(row.smart_config || 'null'),
    lastfmUsername: String(row.lastfm_username || ''),
    lastfmSyncWatermark: Number(row.lastfm_sync_watermark || 0),
    lastfmBackfillCursor: Number(row.lastfm_backfill_cursor ?? 0),
    lastfmEnabledStations: JSON.parse(row.lastfm_enabled_stations || '[]'),
    lastfmStrictMatchStations: JSON.parse(row.lastfm_strict_match_stations || '[]'),
    lastfmStationSorts: JSON.parse(row.lastfm_station_sorts || '{}'),
    lastfmStationFinalOrderings: JSON.parse(row.lastfm_station_final_orderings || '{}'),
    listenbrainzUsername: String(row.listenbrainz_username || ''),
    listenbrainzToken: String(row.listenbrainz_token || ''),
    listenbrainzEnabledPlaylists: JSON.parse(row.listenbrainz_enabled_playlists || '[]'),
    listenbrainzStrictMatchPlaylists: JSON.parse(row.listenbrainz_strict_match_playlists || '[]'),
    listenbrainzPlaylistSorts: JSON.parse(row.listenbrainz_playlist_sorts || '{}'),
    listenbrainzPlaylistFinalOrderings: JSON.parse(row.listenbrainz_playlist_final_orderings || '{}'),
    spotifyUserId: String(row.spotify_user_id || ''),
    spotifyDisplayName: String(row.spotify_display_name || ''),
    spotifyAccessToken: String(row.spotify_access_token || ''),
    spotifyRefreshToken: String(row.spotify_refresh_token || ''),
    spotifyTokenExpiresAt: Number(row.spotify_token_expires_at || 0),
    tidalUserId: String(row.tidal_user_id || ''),
    tidalDisplayName: String(row.tidal_display_name || ''),
    tidalCountryCode: String(row.tidal_country_code || ''),
    tidalAccessToken: String(row.tidal_access_token || ''),
    tidalRefreshToken: String(row.tidal_refresh_token || ''),
    tidalTokenExpiresAt: Number(row.tidal_token_expires_at || 0),
  };
}

export function saveUserPreferences(db, userPlexId, {
  likedGenres = [],
  ignoredGenres = [],
  likedArtists = [],
  ignoredArtists = [],
  userWizardCompleted = false,
  smartConfig = undefined,
  lastfmUsername = undefined,
  lastfmSyncWatermark = undefined,
  lastfmEnabledStations = undefined,
  lastfmStrictMatchStations = undefined,
  lastfmStationSorts = undefined,
  lastfmStationFinalOrderings = undefined,
  listenbrainzUsername = undefined,
  listenbrainzToken = undefined,
  listenbrainzEnabledPlaylists = undefined,
  listenbrainzStrictMatchPlaylists = undefined,
  listenbrainzPlaylistSorts = undefined,
  listenbrainzPlaylistFinalOrderings = undefined,
  spotifyUserId = undefined,
  spotifyDisplayName = undefined,
  spotifyAccessToken = undefined,
  spotifyRefreshToken = undefined,
  spotifyTokenExpiresAt = undefined,
  tidalUserId = undefined,
  tidalDisplayName = undefined,
  tidalCountryCode = undefined,
  tidalAccessToken = undefined,
  tidalRefreshToken = undefined,
  tidalTokenExpiresAt = undefined,
}) {
  const existing = getUserPreferences(db, userPlexId);
  const resolvedSmartConfig = smartConfig !== undefined ? smartConfig : existing.smartConfig;
  const resolvedLastfmUsername = lastfmUsername !== undefined ? String(lastfmUsername).trim() : existing.lastfmUsername;
  const resolvedWatermark = lastfmSyncWatermark !== undefined ? Number(lastfmSyncWatermark) : existing.lastfmSyncWatermark;
  const resolvedStations = lastfmEnabledStations !== undefined ? lastfmEnabledStations : existing.lastfmEnabledStations;
  const resolvedStrictStations = lastfmStrictMatchStations !== undefined ? lastfmStrictMatchStations : existing.lastfmStrictMatchStations;
  const resolvedLastfmStationSorts = lastfmStationSorts !== undefined ? lastfmStationSorts : existing.lastfmStationSorts;
  const resolvedLastfmStationFinalOrderings = lastfmStationFinalOrderings !== undefined ? lastfmStationFinalOrderings : existing.lastfmStationFinalOrderings;
  const resolvedListenbrainzUsername = listenbrainzUsername !== undefined ? String(listenbrainzUsername).trim() : existing.listenbrainzUsername;
  const resolvedListenbrainzToken = listenbrainzToken !== undefined ? String(listenbrainzToken).trim() : existing.listenbrainzToken;
  const resolvedListenbrainzPlaylists = listenbrainzEnabledPlaylists !== undefined ? listenbrainzEnabledPlaylists : existing.listenbrainzEnabledPlaylists;
  const resolvedStrictPlaylists = listenbrainzStrictMatchPlaylists !== undefined ? listenbrainzStrictMatchPlaylists : existing.listenbrainzStrictMatchPlaylists;
  const resolvedListenbrainzPlaylistSorts = listenbrainzPlaylistSorts !== undefined ? listenbrainzPlaylistSorts : existing.listenbrainzPlaylistSorts;
  const resolvedListenbrainzPlaylistFinalOrderings = listenbrainzPlaylistFinalOrderings !== undefined ? listenbrainzPlaylistFinalOrderings : existing.listenbrainzPlaylistFinalOrderings;
  const resolvedSpotifyUserId = spotifyUserId !== undefined ? String(spotifyUserId).trim() : existing.spotifyUserId;
  const resolvedSpotifyDisplayName = spotifyDisplayName !== undefined ? String(spotifyDisplayName).trim() : existing.spotifyDisplayName;
  const resolvedSpotifyAccessToken = spotifyAccessToken !== undefined ? String(spotifyAccessToken).trim() : existing.spotifyAccessToken;
  const resolvedSpotifyRefreshToken = spotifyRefreshToken !== undefined ? String(spotifyRefreshToken).trim() : existing.spotifyRefreshToken;
  const resolvedSpotifyTokenExpiresAt = spotifyTokenExpiresAt !== undefined ? Number(spotifyTokenExpiresAt || 0) : existing.spotifyTokenExpiresAt;
  const resolvedTidalUserId = tidalUserId !== undefined ? String(tidalUserId).trim() : existing.tidalUserId;
  const resolvedTidalDisplayName = tidalDisplayName !== undefined ? String(tidalDisplayName).trim() : existing.tidalDisplayName;
  const resolvedTidalCountryCode = tidalCountryCode !== undefined ? String(tidalCountryCode).trim() : existing.tidalCountryCode;
  const resolvedTidalAccessToken = tidalAccessToken !== undefined ? String(tidalAccessToken).trim() : existing.tidalAccessToken;
  const resolvedTidalRefreshToken = tidalRefreshToken !== undefined ? String(tidalRefreshToken).trim() : existing.tidalRefreshToken;
  const resolvedTidalTokenExpiresAt = tidalTokenExpiresAt !== undefined ? Number(tidalTokenExpiresAt || 0) : existing.tidalTokenExpiresAt;
  db.prepare(`
    INSERT INTO user_preferences (
      user_plex_id, liked_genres, ignored_genres, liked_artists, ignored_artists, user_wizard_completed,
      smart_config, lastfm_username, lastfm_sync_watermark, lastfm_enabled_stations, lastfm_strict_match_stations,
      lastfm_station_sorts, lastfm_station_final_orderings,
      listenbrainz_username, listenbrainz_token, listenbrainz_enabled_playlists, listenbrainz_strict_match_playlists,
      listenbrainz_playlist_sorts, listenbrainz_playlist_final_orderings,
      spotify_user_id, spotify_display_name, spotify_access_token, spotify_refresh_token, spotify_token_expires_at,
      tidal_user_id, tidal_display_name, tidal_country_code, tidal_access_token, tidal_refresh_token, tidal_token_expires_at,
      updated_at
    )
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(user_plex_id) DO UPDATE SET
      liked_genres = excluded.liked_genres,
      ignored_genres = excluded.ignored_genres,
      liked_artists = excluded.liked_artists,
      ignored_artists = excluded.ignored_artists,
      user_wizard_completed = excluded.user_wizard_completed,
      smart_config = excluded.smart_config,
      lastfm_username = excluded.lastfm_username,
      lastfm_sync_watermark = excluded.lastfm_sync_watermark,
      lastfm_enabled_stations = excluded.lastfm_enabled_stations,
      lastfm_strict_match_stations = excluded.lastfm_strict_match_stations,
      lastfm_station_sorts = excluded.lastfm_station_sorts,
      lastfm_station_final_orderings = excluded.lastfm_station_final_orderings,
      listenbrainz_username = excluded.listenbrainz_username,
      listenbrainz_token = excluded.listenbrainz_token,
      listenbrainz_enabled_playlists = excluded.listenbrainz_enabled_playlists,
      listenbrainz_strict_match_playlists = excluded.listenbrainz_strict_match_playlists,
      listenbrainz_playlist_sorts = excluded.listenbrainz_playlist_sorts,
      listenbrainz_playlist_final_orderings = excluded.listenbrainz_playlist_final_orderings,
      spotify_user_id = excluded.spotify_user_id,
      spotify_display_name = excluded.spotify_display_name,
      spotify_access_token = excluded.spotify_access_token,
      spotify_refresh_token = excluded.spotify_refresh_token,
      spotify_token_expires_at = excluded.spotify_token_expires_at,
      tidal_user_id = excluded.tidal_user_id,
      tidal_display_name = excluded.tidal_display_name,
      tidal_country_code = excluded.tidal_country_code,
      tidal_access_token = excluded.tidal_access_token,
      tidal_refresh_token = excluded.tidal_refresh_token,
      tidal_token_expires_at = excluded.tidal_token_expires_at,
      updated_at = excluded.updated_at
  `).run(
    userPlexId,
    JSON.stringify(likedGenres),
    JSON.stringify(ignoredGenres),
    JSON.stringify(likedArtists),
    JSON.stringify(ignoredArtists),
    userWizardCompleted ? 1 : 0,
    JSON.stringify(resolvedSmartConfig ?? null),
    resolvedLastfmUsername,
    resolvedWatermark,
    JSON.stringify(resolvedStations),
    JSON.stringify(resolvedStrictStations),
    JSON.stringify(resolvedLastfmStationSorts || {}),
    JSON.stringify(resolvedLastfmStationFinalOrderings || {}),
    resolvedListenbrainzUsername,
    resolvedListenbrainzToken,
    JSON.stringify(resolvedListenbrainzPlaylists),
    JSON.stringify(resolvedStrictPlaylists),
    JSON.stringify(resolvedListenbrainzPlaylistSorts || {}),
    JSON.stringify(resolvedListenbrainzPlaylistFinalOrderings || {}),
    resolvedSpotifyUserId,
    resolvedSpotifyDisplayName,
    resolvedSpotifyAccessToken,
    resolvedSpotifyRefreshToken,
    resolvedSpotifyTokenExpiresAt,
    resolvedTidalUserId,
    resolvedTidalDisplayName,
    resolvedTidalCountryCode,
    resolvedTidalAccessToken,
    resolvedTidalRefreshToken,
    resolvedTidalTokenExpiresAt,
    Date.now(),
  );
}

export function updateLastfmBackfillCursor(db, userPlexId, cursor) {
  db.prepare('UPDATE user_preferences SET lastfm_backfill_cursor = ? WHERE user_plex_id = ?').run(cursor, userPlexId);
}

export function getLastfmUsers(db) {
  return db.prepare(`
    SELECT user_plex_id, lastfm_username, lastfm_sync_watermark, lastfm_backfill_cursor
    FROM user_preferences
    WHERE lastfm_username IS NOT NULL AND lastfm_username != ''
  `).all();
}

export function getUserPlaylist(db, userPlexId) {
  return db.prepare('SELECT * FROM user_playlists WHERE user_plex_id = ?').get(userPlexId) || null;
}

export function saveUserPlaylist(db, userPlexId, playlistId, playlistTitle) {
  db.prepare(`
    INSERT INTO user_playlists (user_plex_id, playlist_id, playlist_title)
    VALUES (?, ?, ?)
    ON CONFLICT(user_plex_id) DO UPDATE SET playlist_id = excluded.playlist_id, playlist_title = excluded.playlist_title
  `).run(userPlexId, playlistId, playlistTitle);
}

export function getPlaylistJob(db, userPlexId) {
  return db.prepare('SELECT * FROM playlist_jobs WHERE user_plex_id = ?').get(userPlexId) || null;
}

export function savePlaylistJob(db, userPlexId, job = {}) {
  const now = Date.now();
  db.prepare(`
    INSERT INTO playlist_jobs (
      user_plex_id, status, trigger, message, playlist_id, playlist_title,
      track_count, error_message, started_at, completed_at, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(user_plex_id) DO UPDATE SET
      status = excluded.status,
      trigger = excluded.trigger,
      message = excluded.message,
      playlist_id = excluded.playlist_id,
      playlist_title = excluded.playlist_title,
      track_count = excluded.track_count,
      error_message = excluded.error_message,
      started_at = excluded.started_at,
      completed_at = excluded.completed_at,
      updated_at = excluded.updated_at
  `).run(
    userPlexId,
    String(job.status || 'queued'),
    String(job.trigger || 'wizard'),
    String(job.message || ''),
    String(job.playlistId || ''),
    String(job.playlistTitle || ''),
    Number(job.trackCount || 0),
    String(job.errorMessage || ''),
    job.startedAt ?? null,
    job.completedAt ?? null,
    Number(job.updatedAt || now),
  );
}

export function clearPlaylistJob(db, userPlexId) {
  db.prepare(`
    INSERT INTO playlist_jobs (
      user_plex_id, status, trigger, message, playlist_id, playlist_title,
      track_count, error_message, started_at, completed_at, updated_at
    ) VALUES (?, 'idle', '', '', '', '', 0, '', NULL, NULL, ?)
    ON CONFLICT(user_plex_id) DO UPDATE SET
      status = 'idle',
      trigger = '',
      message = '',
      playlist_id = '',
      playlist_title = '',
      track_count = 0,
      error_message = '',
      started_at = NULL,
      completed_at = NULL,
      updated_at = excluded.updated_at
  `).run(userPlexId, Date.now());
}

// ─── Master track cache ───────────────────────────────────────────────────────

export function refreshMasterTracks(db, tracks) {
  const upsert = db.prepare(`
    INSERT INTO master_tracks (rating_key, artist_name, track_title, album_name, recording_mbid, genres, moods, artist_countries, album_genres, album_styles, album_moods, library_key, file_path, duration_ms, library_added_at, rating_count, view_count, updated_at)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(rating_key) DO UPDATE SET
      artist_name = excluded.artist_name, track_title = excluded.track_title,
      album_name = excluded.album_name, recording_mbid = excluded.recording_mbid,
      genres = excluded.genres, moods = excluded.moods, artist_countries = excluded.artist_countries,
      album_genres = excluded.album_genres, album_styles = excluded.album_styles, album_moods = excluded.album_moods,
      library_key = excluded.library_key, file_path = excluded.file_path,
      duration_ms = excluded.duration_ms,
      library_added_at = COALESCE(NULLIF(excluded.library_added_at, 0), master_tracks.library_added_at),
      rating_count = excluded.rating_count,
      view_count = excluded.view_count, updated_at = excluded.updated_at
  `);
  const upsertYear = db.prepare(`
    INSERT INTO track_enrichment (
      rating_key, recording_mbid, track_year, original_release_date, payload_json, analysis_source, updated_at
    ) VALUES (?, ?, ?, ?, '{}', 'media-server', ?)
    ON CONFLICT(rating_key) DO UPDATE SET
      recording_mbid = COALESCE(NULLIF(excluded.recording_mbid, ''), track_enrichment.recording_mbid),
      track_year = COALESCE(excluded.track_year, track_enrichment.track_year),
      original_release_date = COALESCE(NULLIF(excluded.original_release_date, ''), track_enrichment.original_release_date),
      updated_at = excluded.updated_at
  `);
  const run = db.transaction((rows) => {
    for (const r of rows) {
      upsert.run(
        r.ratingKey,
        r.artistName,
        r.trackTitle,
        r.albumName,
        String(r.recordingMbid || '').trim(),
        JSON.stringify(r.genres || []),
        JSON.stringify(r.moods || []),
        JSON.stringify(r.artistCountries || []),
        JSON.stringify(r.albumGenres || []),
        JSON.stringify(r.albumStyles || []),
        JSON.stringify(r.albumMoods || []),
        r.libraryKey,
        String(r.filePath || ''),
        Number(r.durationMs ?? 0),
        Number(r.libraryAddedAt || 0),
        r.ratingCount ?? 0,
        r.viewCount ?? 0,
        Date.now(),
      );
      const trackYear = Number(r.trackYear || 0);
      const originalReleaseDate = String(r.originalReleaseDate || '').trim();
      if ((Number.isInteger(trackYear) && trackYear > 0) || originalReleaseDate) {
        upsertYear.run(
          r.ratingKey,
          String(r.recordingMbid || '').trim(),
          Number.isInteger(trackYear) && trackYear > 0 ? trackYear : null,
          originalReleaseDate,
          Date.now(),
        );
      }
    }
  });
  run(tracks);
  invalidateMasterTracksCache(db);
}

export function pruneStaleMasterTracks(db, libraryKeys = [], refreshedSince = 0, { onPlaylistRemap = null } = {}) {
  const keys = [...new Set(
    (Array.isArray(libraryKeys) ? libraryKeys : [libraryKeys])
      .map((key) => String(key || '').trim())
      .filter(Boolean),
  )];
  const cutoff = Number(refreshedSince || 0);
  if (!keys.length || !Number.isFinite(cutoff) || cutoff <= 0) return 0;

  const placeholders = keys.map(() => '?').join(', ');
  const staleRows = db.prepare(`
    SELECT rating_key
    FROM master_tracks
    WHERE library_key IN (${placeholders})
      AND updated_at < ?
  `).all(...keys, cutoff);
  const staleKeys = staleRows.map((row) => String(row.rating_key || '').trim()).filter(Boolean);
  if (!staleKeys.length) return 0;

  const run = db.transaction(() => {
    // Keep each playlist row's identity before its library entry goes, so it can be re-pointed.
    backfillPlaylistTrackIdentity(db, staleKeys);
    // A large library change can leave tens of thousands of stale keys, more than SQLite
    // accepts as bound parameters in one statement, so delete them in chunks.
    for (const chunk of chunkSqlParams(staleKeys)) {
      const chunkPlaceholders = chunk.map(() => '?').join(', ');
      db.prepare(`DELETE FROM track_enrichment WHERE rating_key IN (${chunkPlaceholders})`).run(...chunk);
      db.prepare(`DELETE FROM master_tracks WHERE rating_key IN (${chunkPlaceholders})`).run(...chunk);
    }
  });
  run();
  invalidateMasterTracksCache(db);
  const remap = remapPlaylistTracks(db, { goneKeys: staleKeys });
  if (typeof onPlaylistRemap === 'function') onPlaylistRemap(remap);
  return staleKeys.length;
}

export function updateMasterTrackTagMetadata(db, tracks) {
  const update = db.prepare(`
    UPDATE master_tracks
    SET
      moods = COALESCE(?, moods),
      artist_countries = COALESCE(?, artist_countries),
      album_genres = COALESCE(?, album_genres),
      album_styles = COALESCE(?, album_styles),
      album_moods = COALESCE(?, album_moods),
      updated_at = ?
    WHERE rating_key = ?
  `);
  const run = db.transaction((rows) => {
    for (const row of rows || []) {
      const ratingKey = String(row?.ratingKey || '').trim();
      if (!ratingKey) continue;
      update.run(
        Array.isArray(row.moods) ? JSON.stringify(row.moods) : null,
        Array.isArray(row.artistCountries) ? JSON.stringify(row.artistCountries) : null,
        Array.isArray(row.albumGenres) ? JSON.stringify(row.albumGenres) : null,
        Array.isArray(row.albumStyles) ? JSON.stringify(row.albumStyles) : null,
        Array.isArray(row.albumMoods) ? JSON.stringify(row.albumMoods) : null,
        Date.now(),
        ratingKey,
      );
    }
  });
  run(tracks);
  invalidateMasterTracksCache(db);
}

// Per-db in-memory cache for getMasterTracks. Invalidated whenever master_tracks
// or track_enrichment data changes (refreshMasterTracks, updateMasterTrackTagMetadata).
const masterTracksCache = new WeakMap();

// Per-db counter bumped whenever library-derived data changes (master_tracks,
// track_enrichment, artist_tags). Caches built from that data (for example the
// playlist builder option lists) compare generations to know they are stale.
const libraryDataGeneration = new WeakMap();

export function getLibraryDataGeneration(db) {
  return libraryDataGeneration.get(db) || 0;
}

export function bumpLibraryDataGeneration(db) {
  libraryDataGeneration.set(db, getLibraryDataGeneration(db) + 1);
}

export function invalidateMasterTracksCache(db) {
  masterTracksCache.delete(db);
  bumpLibraryDataGeneration(db);
}

export function hasMasterTrack(db, ratingKey) {
  return Boolean(db.prepare('SELECT 1 FROM master_tracks WHERE rating_key = ?').get(String(ratingKey || '')));
}

export function getMasterTracks(db) {
  const cached = masterTracksCache.get(db);
  if (cached !== undefined) return cached;
  const tracks = db.prepare(`
    SELECT
      m.*,
      e.track_year,
      e.original_release_date,
      e.bpm,
      e.musical_key,
      e.camelot_key,
      e.energy,
      e.danceability,
      e.loudness,
      e.loudness_range,
      e.peak,
      e.track_gain,
      e.album_gain,
      e.album_peak,
      e.album_range,
      e.analysis_source,
      e.analysis_confidence
    FROM master_tracks m
    LEFT JOIN track_enrichment e ON e.rating_key = m.rating_key
  `).all().map((r) => ({
    ratingKey: r.rating_key,
    artistName: r.artist_name,
    trackTitle: r.track_title,
    albumName: r.album_name,
    genres: JSON.parse(r.genres || '[]'),
    moods: JSON.parse(r.moods || '[]'),
    artistCountries: JSON.parse(r.artist_countries || '[]'),
    albumGenres: JSON.parse(r.album_genres || '[]'),
    albumStyles: JSON.parse(r.album_styles || '[]'),
    albumMoods: JSON.parse(r.album_moods || '[]'),
    libraryKey: r.library_key,
    filePath: String(r.file_path || ''),
    recordingMbid: String(r.recording_mbid || '').trim(),
    durationMs: Number(r.duration_ms || 0),
    libraryAddedAt: Number(r.library_added_at || 0),
    ratingCount: r.rating_count,
    viewCount: r.view_count,
    trackYear: r.track_year == null ? null : Number(r.track_year || 0),
    originalReleaseDate: String(r.original_release_date || '').trim(),
    bpm: r.bpm == null ? null : Number(r.bpm),
    musicalKey: String(r.musical_key || '').trim(),
    camelotKey: String(r.camelot_key || '').trim(),
    energy: r.energy == null ? null : Number(r.energy),
    danceability: r.danceability == null ? null : Number(r.danceability),
    loudness: r.loudness == null ? null : Number(r.loudness),
    loudnessRange: r.loudness_range == null ? null : Number(r.loudness_range),
    peak: r.peak == null ? null : Number(r.peak),
    trackGain: r.track_gain == null ? null : Number(r.track_gain),
    albumGain: r.album_gain == null ? null : Number(r.album_gain),
    albumPeak: r.album_peak == null ? null : Number(r.album_peak),
    albumRange: r.album_range == null ? null : Number(r.album_range),
    enrichmentSource: String(r.analysis_source || '').trim(),
    enrichmentConfidence: Number(r.analysis_confidence || 0),
  }));
  masterTracksCache.set(db, tracks);
  return tracks;
}

export function getFeaturePresetAvailabilityFromDb(db) {
  const totalTracks = Number(db.prepare('SELECT COUNT(*) AS n FROM master_tracks').get()?.n || 0);
  const count = (where) => Number(db.prepare(`
    SELECT COUNT(*) AS n
    FROM master_tracks m
    LEFT JOIN track_enrichment e ON e.rating_key = m.rating_key
    WHERE ${where}
  `).get()?.n || 0);
  const presets = {
    none: {
      key: 'none',
      readyTrackCount: totalTracks,
      enabled: totalTracks > 0,
      reason: totalTracks > 0 ? '' : 'No library tracks available yet.',
    },
    club: {
      key: 'club',
      readyTrackCount: count('e.bpm BETWEEN 118 AND 132 AND e.energy >= 0.70 AND e.danceability >= 0.55'),
      reason: '',
    },
    driving: {
      key: 'driving',
      readyTrackCount: count('e.bpm BETWEEN 110 AND 145 AND e.energy >= 0.60'),
      reason: '',
    },
    workout: {
      key: 'workout',
      readyTrackCount: count('e.bpm BETWEEN 124 AND 150 AND e.energy >= 0.72 AND e.danceability >= 0.55'),
      reason: '',
    },
    harmonic: {
      key: 'harmonic',
      readyTrackCount: count("UPPER(TRIM(e.camelot_key)) IN ('8A', '8B', '7A', '9A')"),
      reason: '',
    },
    wakeup: {
      key: 'wakeup',
      readyTrackCount: count('e.bpm BETWEEN 88 AND 116 AND e.energy BETWEEN 0.38 AND 0.68 AND e.danceability BETWEEN 0.45 AND 0.78'),
      reason: '',
    },
    chill: {
      key: 'chill',
      readyTrackCount: count('e.bpm <= 105 AND e.energy <= 0.45'),
      reason: '',
    },
    downtempo: {
      key: 'downtempo',
      readyTrackCount: count('e.bpm BETWEEN 70 AND 100 AND e.energy <= 0.40 AND e.danceability <= 0.65'),
      reason: '',
    },
  };
  for (const [key, preset] of Object.entries(presets)) {
    if (key === 'none') continue;
    preset.enabled = preset.readyTrackCount > 0;
    preset.reason = preset.readyTrackCount > 0 ? '' : (key === 'harmonic'
      ? 'Camelot key data is not available yet.'
      : 'BPM and feature analysis data is not available yet.');
  }
  return { totalTracks, presets };
}

export function getDistinctPathSegments(db, options = {}) {
  // `limit` bounds the number of distinct *directories* read from SQL — a safety
  // valve, NOT a cap on tracks. Deriving folders from a truncated set of file
  // paths (the previous behaviour) silently dropped every folder past the cutoff
  // in large per-artist libraries (issue #141). We DISTINCT on the directory in
  // SQL so the row count scales with folder count, not track count, and never
  // read every track path into JS.
  const limit = Math.max(0, Math.min(100000, Number(options.limit || 0) || 0));

  // Strip the trailing `/<filename>` in SQL to get the directory of each track.
  // `replace(file_path, '\', '/')` normalises Windows separators first; then
  // `rtrim(p, replace(p, '/', ''))` removes every trailing non-slash character,
  // leaving the path up to and including its last '/'.
  const dirExpr = `rtrim(replace(file_path, '\\', '/'), replace(replace(file_path, '\\', '/'), '/', ''))`;
  const rows = limit > 0
    ? db.prepare(`SELECT DISTINCT ${dirExpr} AS dir FROM master_tracks WHERE file_path != '' ORDER BY dir LIMIT ?`).all(limit)
    : db.prepare(`SELECT DISTINCT ${dirExpr} AS dir FROM master_tracks WHERE file_path != '' ORDER BY dir`).all();
  if (!rows.length) return [];
  if (limit > 0 && rows.length >= limit) {
    console.warn(`[getDistinctPathSegments] hit directory limit (${limit}); folder browser may be incomplete`);
  }

  // Each row is already a directory (filename stripped); split into parts.
  const allDirParts = rows.map(({ dir }) =>
    String(dir || '').replace(/\\/g, '/').split('/').filter(Boolean),
  );

  // Find the common root prefix depth shared by all paths
  let commonDepth = allDirParts[0].length;
  for (const parts of allDirParts) {
    let d = 0;
    while (d < commonDepth && d < parts.length && parts[d] === allDirParts[0][d]) d++;
    commonDepth = d;
  }

  // Collect all distinct sub-paths below the common root
  const subpaths = new Set();
  for (const parts of allDirParts) {
    const meaningful = parts.slice(commonDepth);
    for (let len = 1; len <= meaningful.length; len++) {
      subpaths.add(meaningful.slice(0, len).join('/'));
    }
  }

  return [...subpaths].sort((a, b) => a.localeCompare(b));
}

export function getDistinctLibraryKeys(db) {
  return db.prepare(`SELECT DISTINCT library_key FROM master_tracks WHERE library_key != '' ORDER BY library_key`).all().map((r) => ({ key: r.library_key }));
}

export function getMasterTrackCount(db) {
  return db.prepare('SELECT COUNT(*) as n FROM master_tracks').get().n;
}

export function getArtistMasterTrackCount(db, artistName) {
  const name = String(artistName || '').trim();
  if (!name) return 0;
  return db.prepare('SELECT COUNT(*) AS n FROM master_tracks WHERE LOWER(artist_name) = LOWER(?)').get(name)?.n ?? 0;
}

export function getMasterArtistCount(db) {
  return db.prepare(`
    SELECT COUNT(DISTINCT LOWER(TRIM(artist_name))) AS n
    FROM master_tracks
    WHERE TRIM(artist_name) != ''
      AND LOWER(TRIM(artist_name)) NOT IN ('various artists', 'va', 'v/a', 'unknown')
  `).get().n;
}

function parseJsonObject(value, fallback = {}) {
  try {
    const parsed = JSON.parse(value || '{}');
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : fallback;
  } catch {
    return fallback;
  }
}

function normalizeTrackEnrichmentRow(row) {
  if (!row) return null;
  return {
    ratingKey: String(row.rating_key || ''),
    recordingMbid: String(row.recording_mbid || '').trim(),
    trackYear: row.track_year == null ? null : Number(row.track_year || 0),
    originalReleaseDate: String(row.original_release_date || '').trim(),
    bpm: row.bpm == null ? null : Number(row.bpm),
    musicalKey: String(row.musical_key || '').trim(),
    camelotKey: String(row.camelot_key || '').trim(),
    energy: row.energy == null ? null : Number(row.energy),
    danceability: row.danceability == null ? null : Number(row.danceability),
    loudness: row.loudness == null ? null : Number(row.loudness),
    loudnessRange: row.loudness_range == null ? null : Number(row.loudness_range),
    peak: row.peak == null ? null : Number(row.peak),
    trackGain: row.track_gain == null ? null : Number(row.track_gain),
    albumGain: row.album_gain == null ? null : Number(row.album_gain),
    albumPeak: row.album_peak == null ? null : Number(row.album_peak),
    albumRange: row.album_range == null ? null : Number(row.album_range),
    analysisSource: String(row.analysis_source || '').trim(),
    analysisConfidence: Number(row.analysis_confidence || 0),
    payload: parseJsonObject(row.payload_json, {}),
    updatedAt: Number(row.updated_at || 0),
  };
}

export function upsertTrackEnrichment(db, entries) {
  const items = Array.isArray(entries) ? entries : [entries];
  const upsert = db.prepare(`
    INSERT INTO track_enrichment (
      rating_key, recording_mbid, track_year, original_release_date, bpm,
      musical_key, camelot_key, energy, danceability, loudness, loudness_range,
      peak, track_gain, album_gain, album_peak, album_range, analysis_source,
      analysis_confidence, payload_json, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(rating_key) DO UPDATE SET
      recording_mbid = excluded.recording_mbid,
      track_year = excluded.track_year,
      original_release_date = excluded.original_release_date,
      bpm = excluded.bpm,
      musical_key = excluded.musical_key,
      camelot_key = excluded.camelot_key,
      energy = excluded.energy,
      danceability = excluded.danceability,
      loudness = excluded.loudness,
      loudness_range = excluded.loudness_range,
      peak = excluded.peak,
      track_gain = excluded.track_gain,
      album_gain = excluded.album_gain,
      album_peak = excluded.album_peak,
      album_range = excluded.album_range,
      analysis_source = excluded.analysis_source,
      analysis_confidence = excluded.analysis_confidence,
      payload_json = excluded.payload_json,
      updated_at = excluded.updated_at
  `);
  const run = db.transaction((rows) => {
    for (const row of rows) {
      if (!row || !row.ratingKey) continue;
      upsert.run(
        String(row.ratingKey || ''),
        String(row.recordingMbid || '').trim(),
        row.trackYear == null ? null : Number(row.trackYear),
        String(row.originalReleaseDate || '').trim(),
        row.bpm == null ? null : Number(row.bpm),
        String(row.musicalKey || '').trim(),
        String(row.camelotKey || '').trim(),
        row.energy == null ? null : Number(row.energy),
        row.danceability == null ? null : Number(row.danceability),
        row.loudness == null ? null : Number(row.loudness),
        row.loudnessRange == null ? null : Number(row.loudnessRange),
        row.peak == null ? null : Number(row.peak),
        row.trackGain == null ? null : Number(row.trackGain),
        row.albumGain == null ? null : Number(row.albumGain),
        row.albumPeak == null ? null : Number(row.albumPeak),
        row.albumRange == null ? null : Number(row.albumRange),
        String(row.analysisSource || '').trim(),
        Number(row.analysisConfidence || 0),
        JSON.stringify(row.payload && typeof row.payload === 'object' ? row.payload : {}),
        Number(row.updatedAt || Date.now()),
      );
    }
  });
  run(items);
  invalidateMasterTracksCache(db);
}

export function getTrackEnrichmentByRatingKeys(db, ratingKeys) {
  const keys = Array.isArray(ratingKeys)
    ? ratingKeys.map((value) => String(value || '').trim()).filter(Boolean)
    : [];
  if (!keys.length) return [];
  if (keys.length > SQL_PARAM_CHUNK_SIZE) {
    return chunkSqlParams(keys).flatMap((chunk) => getTrackEnrichmentByRatingKeys(db, chunk));
  }
  const placeholders = keys.map(() => '?').join(', ');
  return db.prepare(`SELECT * FROM track_enrichment WHERE rating_key IN (${placeholders})`).all(...keys)
    .map(normalizeTrackEnrichmentRow)
    .filter(Boolean);
}

export function listTracksMissingEnrichment(db, options = {}) {
  const limit = Math.max(1, Math.min(500, Number(options.limit || 100)));
  const requireRecordingMbid = options.requireRecordingMbid !== false;
  const where = requireRecordingMbid
    ? `WHERE m.recording_mbid != '' AND e.rating_key IS NULL`
    : `WHERE e.rating_key IS NULL`;
  return db.prepare(`
    SELECT
      m.rating_key,
      m.artist_name,
      m.track_title,
      m.album_name,
      m.recording_mbid,
      m.library_key,
      m.updated_at
    FROM master_tracks m
    LEFT JOIN track_enrichment e ON e.rating_key = m.rating_key
    ${where}
    ORDER BY m.updated_at DESC, m.rating_key ASC
    LIMIT ?
  `).all(limit).map((row) => ({
    ratingKey: String(row.rating_key || ''),
    artistName: String(row.artist_name || ''),
    trackTitle: String(row.track_title || ''),
    albumName: String(row.album_name || ''),
    recordingMbid: String(row.recording_mbid || '').trim(),
    libraryKey: String(row.library_key || ''),
    updatedAt: Number(row.updated_at || 0),
  }));
}

export function countTracksMissingEnrichment(db, options = {}) {
  const requireRecordingMbid = options.requireRecordingMbid !== false;
  const where = requireRecordingMbid
    ? `WHERE m.recording_mbid != '' AND e.rating_key IS NULL`
    : `WHERE e.rating_key IS NULL`;
  return Number(db.prepare(`
    SELECT COUNT(*) AS n
    FROM master_tracks m
    LEFT JOIN track_enrichment e ON e.rating_key = m.rating_key
    ${where}
  `).get()?.n || 0);
}

export function listTracksMissingPlexLoudness(db, options = {}) {
  const limit = Math.max(1, Math.min(500, Number(options.limit || 100)));
  const rawCursorUpdatedAt = options.cursorUpdatedAt;
  const cursorUpdatedAt = rawCursorUpdatedAt == null || rawCursorUpdatedAt === ''
    ? null
    : (Number.isFinite(Number(rawCursorUpdatedAt)) ? Number(rawCursorUpdatedAt) : null);
  const cursorRatingKey = String(options.cursorRatingKey || '');
  return db.prepare(`
    SELECT
      m.rating_key,
      m.artist_name,
      m.track_title,
      m.album_name,
      m.recording_mbid,
      m.library_key,
      m.updated_at
    FROM master_tracks m
    LEFT JOIN track_enrichment e ON e.rating_key = m.rating_key
    WHERE (
         e.rating_key IS NULL
      OR e.loudness IS NULL
      OR e.loudness_range IS NULL
      OR e.peak IS NULL
    )
      AND lower(trim(m.track_title)) NOT IN ('[silence]', 'silence')
      AND (
        ? IS NULL
        OR m.updated_at < ?
        OR (m.updated_at = ? AND m.rating_key > ?)
      )
    ORDER BY m.updated_at DESC, m.rating_key ASC
    LIMIT ?
  `).all(cursorUpdatedAt, cursorUpdatedAt, cursorUpdatedAt, cursorRatingKey, limit).map((row) => ({
    ratingKey: String(row.rating_key || ''),
    artistName: String(row.artist_name || ''),
    trackTitle: String(row.track_title || ''),
    albumName: String(row.album_name || ''),
    recordingMbid: String(row.recording_mbid || '').trim(),
    libraryKey: String(row.library_key || ''),
    updatedAt: Number(row.updated_at || 0),
  }));
}

export function countTracksMissingPlexLoudness(db) {
  return Number(db.prepare(`
    SELECT COUNT(*) AS n
    FROM master_tracks m
    LEFT JOIN track_enrichment e ON e.rating_key = m.rating_key
    WHERE (
         e.rating_key IS NULL
      OR e.loudness IS NULL
      OR e.loudness_range IS NULL
      OR e.peak IS NULL
    )
      AND lower(trim(m.track_title)) NOT IN ('[silence]', 'silence')
  `).get()?.n || 0);
}

export function mergeMasterTracksWithEnrichment(tracks, enrichmentRows = []) {
  const enrichByKey = new Map((Array.isArray(enrichmentRows) ? enrichmentRows : [])
    .map((row) => [String(row?.ratingKey || ''), row]));
  return (Array.isArray(tracks) ? tracks : []).map((track) => {
    const enrichment = enrichByKey.get(String(track?.ratingKey || '')) || null;
    return enrichment ? { ...track, enrichment } : { ...track };
  });
}

// ─── System job runs ──────────────────────────────────────────────────────────

export function getSystemJobRun(db, jobId) {
  return db.prepare('SELECT * FROM system_job_runs WHERE job_id = ?').get(jobId) || null;
}

export function setSystemJobRun(db, jobId, { status, lastRunAt, message }) {
  const now = Date.now();
  db.prepare(`
    INSERT INTO system_job_runs (job_id, status, last_run_at, message, updated_at)
    VALUES (?, ?, ?, ?, ?)
    ON CONFLICT(job_id) DO UPDATE SET
      status = excluded.status, last_run_at = excluded.last_run_at,
      message = excluded.message, updated_at = excluded.updated_at
  `).run(jobId, String(status || 'idle'), lastRunAt ?? null, String(message || ''), now);
}

export function getAllSystemJobRuns(db) {
  return db.prepare('SELECT * FROM system_job_runs').all();
}

// ─── Playlist tracks (crescive / curative local state) ────────────────────────

const DAILY_MIX_HISTORY_RETENTION_DAYS = 90;

function shiftDateKey(dateKey, days) {
  const [y, m, d] = String(dateKey || '').split('-').map(Number);
  if (!y || !m || !d) return '';
  const date = new Date(Date.UTC(y, m - 1, d + days));
  return date.toISOString().slice(0, 10);
}

/**
 * Records the tracks in a user's Daily Mix for a local mix date (YYYY-MM-DD).
 * Rebuilding the same day replaces that day's rows; rows past the retention
 * window are pruned.
 */
export function recordDailyMixAppearances(db, userId, mixDate, ratingKeys) {
  const user = String(userId || '').trim();
  const date = String(mixDate || '').trim();
  if (!user || !/^\d{4}-\d{2}-\d{2}$/.test(date)) return 0;
  const keys = [...new Set((Array.isArray(ratingKeys) ? ratingKeys : []).map((k) => String(k || '').trim()).filter(Boolean))];
  const cutoff = shiftDateKey(date, -DAILY_MIX_HISTORY_RETENTION_DAYS);
  const del = db.prepare('DELETE FROM daily_mix_history WHERE user_plex_id = ? AND mix_date = ?');
  const prune = db.prepare('DELETE FROM daily_mix_history WHERE user_plex_id = ? AND mix_date < ?');
  const ins = db.prepare('INSERT OR IGNORE INTO daily_mix_history (user_plex_id, rating_key, mix_date) VALUES (?, ?, ?)');
  db.transaction(() => {
    del.run(user, date);
    if (cutoff) prune.run(user, cutoff);
    for (const key of keys) ins.run(user, key, date);
  })();
  return keys.length;
}

/**
 * Returns Map<ratingKey, latest mix date> for mixes built on or after
 * `sinceDate` and strictly before `beforeDate` (both YYYY-MM-DD).
 */
export function getDailyMixLastAppearances(db, userId, { sinceDate = '', beforeDate = '' } = {}) {
  const rows = db.prepare(`
    SELECT rating_key, MAX(mix_date) AS last_date
    FROM daily_mix_history
    WHERE user_plex_id = ? AND mix_date >= ? AND (? = '' OR mix_date < ?)
    GROUP BY rating_key
  `).all(String(userId || '').trim(), String(sinceDate || ''), String(beforeDate || ''), String(beforeDate || ''));
  return new Map(rows.map((row) => [String(row.rating_key), String(row.last_date)]));
}

export function getPlaylistTracks(db, userId, playlistKey) {
  return db.prepare('SELECT rating_key, artist_name FROM playlist_tracks WHERE user_plex_id = ? AND playlist_key = ? ORDER BY source_position ASC, added_at ASC, rowid ASC')
    .all(userId, playlistKey)
    .map((r) => ({ ratingKey: r.rating_key, artistName: r.artist_name }));
}

function readPlaylistTrackIdentity(db) {
  const masterStmt = db.prepare(`
    SELECT artist_name, track_title, album_name, duration_ms, file_path, recording_mbid
    FROM master_tracks WHERE rating_key = ?
  `);
  return (track, previous = null) => {
    const master = masterStmt.get(String(track?.ratingKey || ''));
    const pick = (masterValue, explicitValue, previousValue) => (
      masterValue || explicitValue || previousValue || ''
    );
    return {
      artistName: String(track?.artistName || master?.artist_name || previous?.artist_name || ''),
      title: String(pick(master?.track_title, track?.trackTitle || track?.title, previous?.track_title)),
      albumName: String(pick(master?.album_name, track?.albumName, previous?.album_name)),
      durationMs: Number(master?.duration_ms || track?.durationMs || previous?.duration_ms || 0),
      filePath: String(pick(master?.file_path, track?.filePath, previous?.file_path)),
      recordingMbid: String(pick(master?.recording_mbid, track?.recordingMbid, previous?.recording_mbid)),
    };
  };
}

const PLAYLIST_TRACK_INSERT_SQL = `
  INSERT OR IGNORE INTO playlist_tracks (
    playlist_key, user_plex_id, rating_key, artist_name, source_position, added_at,
    track_title, album_name, duration_ms, file_path, recording_mbid
  ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
`;

export function setPlaylistTracks(db, userId, playlistKey, tracks) {
  const previousRows = new Map(
    db.prepare('SELECT * FROM playlist_tracks WHERE user_plex_id = ? AND playlist_key = ?')
      .all(userId, playlistKey)
      .map((row) => [row.rating_key, row]),
  );
  const del = db.prepare('DELETE FROM playlist_tracks WHERE user_plex_id = ? AND playlist_key = ?');
  const ins = db.prepare(PLAYLIST_TRACK_INSERT_SQL);
  const identityOf = readPlaylistTrackIdentity(db);
  const now = Date.now();
  db.transaction(() => {
    del.run(userId, playlistKey);
    (Array.isArray(tracks) ? tracks : []).forEach((t, index) => {
      const identity = identityOf(t, previousRows.get(t.ratingKey));
      ins.run(
        playlistKey, userId, t.ratingKey, identity.artistName, Number(t.sourcePosition || t.position || index + 1), now,
        identity.title, identity.albumName, identity.durationMs, identity.filePath, identity.recordingMbid,
      );
    });
  })();
}

export function addPlaylistTracks(db, userId, playlistKey, tracks) {
  const maxRow = db.prepare('SELECT COALESCE(MAX(source_position), 0) AS max_pos FROM playlist_tracks WHERE user_plex_id = ? AND playlist_key = ?').get(userId, playlistKey);
  const startPosition = Number(maxRow?.max_pos || 0);
  const ins = db.prepare(PLAYLIST_TRACK_INSERT_SQL);
  const identityOf = readPlaylistTrackIdentity(db);
  const now = Date.now();
  db.transaction(() => {
    (Array.isArray(tracks) ? tracks : []).forEach((t, index) => {
      const identity = identityOf(t);
      ins.run(
        playlistKey, userId, t.ratingKey, identity.artistName, Number(t.sourcePosition || t.position || startPosition + index + 1), now,
        identity.title, identity.albumName, identity.durationMs, identity.filePath, identity.recordingMbid,
      );
    });
  })();
}

// Playlist tracks with their stored identity, falling back to the library cache for rows saved
// before identity was recorded.
export function getPlaylistTrackSnapshots(db, userId, playlistKey) {
  return db.prepare(`
    SELECT
      pt.rating_key,
      pt.source_position,
      COALESCE(NULLIF(pt.artist_name, ''), m.artist_name, '') AS artist_name,
      COALESCE(NULLIF(pt.track_title, ''), m.track_title, '') AS track_title,
      COALESCE(NULLIF(pt.album_name, ''), m.album_name, '') AS album_name,
      COALESCE(NULLIF(pt.duration_ms, 0), m.duration_ms, 0) AS duration_ms,
      COALESCE(NULLIF(pt.file_path, ''), m.file_path, '') AS file_path,
      COALESCE(NULLIF(pt.recording_mbid, ''), m.recording_mbid, '') AS recording_mbid
    FROM playlist_tracks pt
    LEFT JOIN master_tracks m ON m.rating_key = pt.rating_key
    WHERE pt.user_plex_id = ? AND pt.playlist_key = ?
    ORDER BY pt.source_position ASC, pt.added_at ASC, pt.rowid ASC
  `).all(userId, playlistKey).map((row, index) => ({
    ratingKey: row.rating_key,
    position: Number(row.source_position || index + 1),
    artistName: String(row.artist_name || ''),
    title: String(row.track_title || ''),
    albumName: String(row.album_name || ''),
    durationMs: Number(row.duration_ms || 0),
    filePath: String(row.file_path || ''),
    recordingMbid: String(row.recording_mbid || ''),
  }));
}

// Copies identity from the library cache onto playlist rows that do not have it yet.
export function backfillPlaylistTrackIdentity(db, ratingKeys = null) {
  const keys = Array.isArray(ratingKeys) ? ratingKeys.map((key) => String(key || '').trim()).filter(Boolean) : null;
  if (keys && !keys.length) return 0;
  if (keys && keys.length > SQL_PARAM_CHUNK_SIZE) {
    return chunkSqlParams(keys).reduce((total, chunk) => total + backfillPlaylistTrackIdentity(db, chunk), 0);
  }
  const column = (name) => `(SELECT m.${name} FROM master_tracks m WHERE m.rating_key = playlist_tracks.rating_key)`;
  const keyClause = keys ? `AND rating_key IN (${keys.map(() => '?').join(', ')})` : '';
  return db.prepare(`
    UPDATE playlist_tracks SET
      track_title = COALESCE(${column('track_title')}, track_title),
      album_name = COALESCE(${column('album_name')}, album_name),
      duration_ms = COALESCE(${column('duration_ms')}, duration_ms),
      file_path = COALESCE(${column('file_path')}, file_path),
      recording_mbid = COALESCE(${column('recording_mbid')}, recording_mbid),
      artist_name = CASE WHEN artist_name = '' THEN COALESCE(${column('artist_name')}, '') ELSE artist_name END
    WHERE track_title = ''
      AND EXISTS (SELECT 1 FROM master_tracks m WHERE m.rating_key = playlist_tracks.rating_key)
      ${keyClause}
  `).run(...(keys || [])).changes;
}

function updateCustomPlaylistCounts(db, userId, playlistKey) {
  db.prepare(`
    UPDATE user_generated_playlists SET
      track_count = (SELECT COUNT(*) FROM playlist_tracks WHERE user_plex_id = ? AND playlist_key = ?),
      missing_count = (SELECT COUNT(*) FROM imported_playlist_unmatched WHERE user_plex_id = ? AND playlist_key = ?),
      updated_at = ?
    WHERE user_plex_id = ? AND playlist_key = ? AND playlist_type = 'custom'
  `).run(userId, playlistKey, userId, playlistKey, Date.now(), userId, playlistKey);
}

// Re-points playlist rows whose media-server id is no longer in the library cache at the same
// recording under its new id (file path, MBID, then artist/title/album). Rows for ids confirmed
// gone (goneKeys) that cannot be matched leave the playlist: custom playlists keep them in their
// missing list, generated playlists drop them. Unmatched rows whose id is not confirmed gone are
// left alone because they may belong to a library Curatorr does not cache.
export function remapPlaylistTracks(db, { goneKeys = [], userId = '', playlistKey = '' } = {}) {
  const gone = new Set((Array.isArray(goneKeys) ? goneKeys : []).map((key) => String(key || '').trim()).filter(Boolean));
  const clauses = ['m.rating_key IS NULL'];
  const params = [];
  if (userId) { clauses.push('pt.user_plex_id = ?'); params.push(userId); }
  if (playlistKey) { clauses.push('pt.playlist_key = ?'); params.push(playlistKey); }
  const orphans = db.prepare(`
    SELECT pt.rowid AS row_id, pt.*, g.playlist_type
    FROM playlist_tracks pt
    LEFT JOIN master_tracks m ON m.rating_key = pt.rating_key
    LEFT JOIN user_generated_playlists g ON g.user_plex_id = pt.user_plex_id AND g.playlist_key = pt.playlist_key
    WHERE ${clauses.join(' AND ')}
  `).all(...params).filter((row) => row.track_title || gone.has(row.rating_key));
  const result = { remapped: 0, missing: 0, removed: 0, changed: [] };
  if (!orphans.length) return result;
  const masterCount = Number(db.prepare('SELECT COUNT(*) AS n FROM master_tracks').get()?.n || 0);
  // An empty cache means the library has not loaded yet, not that every track is gone.
  if (!masterCount) return result;

  const lookups = buildTrackIdentityLookups(getMasterTracks(db));
  const hasKey = db.prepare('SELECT 1 FROM playlist_tracks WHERE user_plex_id = ? AND playlist_key = ? AND rating_key = ?');
  const update = db.prepare(`
    UPDATE playlist_tracks SET
      rating_key = ?, artist_name = ?, track_title = ?, album_name = ?, duration_ms = ?, file_path = ?, recording_mbid = ?
    WHERE rowid = ?
  `);
  const remove = db.prepare('DELETE FROM playlist_tracks WHERE rowid = ?');
  const hasMissing = db.prepare(`
    SELECT 1 FROM imported_playlist_unmatched
    WHERE user_plex_id = ? AND playlist_key = ? AND LOWER(track_title) = LOWER(?) AND LOWER(artist_name) = LOWER(?)
  `);
  const addMissing = db.prepare(`
    INSERT INTO imported_playlist_unmatched (
      playlist_key, user_plex_id, source_track_id, position, track_title, artist_name, artists_json,
      album_title, duration_ms, file_path, recording_mbid, selected, created_at, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
  `);
  const changed = new Map();
  const now = Date.now();
  db.transaction(() => {
    for (const row of orphans) {
      const { match } = row.track_title
        ? resolveTrackIdentity(lookups, {
          title: row.track_title,
          artistName: row.artist_name,
          albumName: row.album_name,
          durationMs: row.duration_ms,
          filePath: row.file_path,
          recordingMbid: row.recording_mbid,
        })
        : { match: null };
      if (match?.ratingKey && hasMasterTrack(db, match.ratingKey)) {
        if (hasKey.get(row.user_plex_id, row.playlist_key, match.ratingKey)) remove.run(row.row_id);
        else {
          update.run(
            match.ratingKey, match.artistName || row.artist_name, match.trackTitle, match.albumName, match.durationMs,
            match.filePath, match.recordingMbid, row.row_id,
          );
        }
        result.remapped += 1;
      } else if (gone.has(row.rating_key)) {
        if (row.playlist_type === 'custom' && row.track_title) {
          if (!hasMissing.get(row.user_plex_id, row.playlist_key, row.track_title, row.artist_name)) {
            addMissing.run(
              row.playlist_key, row.user_plex_id, row.rating_key, Number(row.source_position || 0),
              row.track_title, row.artist_name, JSON.stringify(row.artist_name ? [row.artist_name] : []),
              row.album_name, Number(row.duration_ms || 0), row.file_path, row.recording_mbid, now, now,
            );
          }
          result.missing += 1;
        } else {
          result.removed += 1;
        }
        remove.run(row.row_id);
      } else {
        continue;
      }
      changed.set(`${row.user_plex_id}\u0000${row.playlist_key}`, {
        userPlexId: row.user_plex_id,
        playlistKey: row.playlist_key,
        playlistType: row.playlist_type || '',
      });
    }
    for (const entry of changed.values()) updateCustomPlaylistCounts(db, entry.userPlexId, entry.playlistKey);
  })();
  result.changed = [...changed.values()];
  return result;
}

// Moves a custom playlist's missing tracks back into the playlist, at their original positions,
// once they can be matched in the library.
export function rematchImportedPlaylistUnmatched(db, userId, playlistKey) {
  const rows = db.prepare(`
    SELECT * FROM imported_playlist_unmatched WHERE user_plex_id = ? AND playlist_key = ?
  `).all(userId, playlistKey);
  if (!rows.length) return 0;
  const lookups = buildTrackIdentityLookups(getMasterTracks(db));
  const existing = new Set(getPlaylistTracks(db, userId, playlistKey).map((track) => track.ratingKey));
  const matched = [];
  for (const row of rows) {
    let artists = [];
    try { artists = JSON.parse(row.artists_json || '[]'); } catch { artists = []; }
    const { match } = resolveTrackIdentity(lookups, {
      title: row.track_title,
      artistName: row.artist_name || artists[0] || '',
      albumName: row.album_title,
      durationMs: row.duration_ms,
      filePath: row.file_path,
      recordingMbid: row.recording_mbid,
    });
    if (!match?.ratingKey) continue;
    matched.push({ id: row.id, position: Number(row.position || 0), match });
  }
  if (!matched.length) return 0;
  const removeMissing = db.prepare('DELETE FROM imported_playlist_unmatched WHERE id = ?');
  db.transaction(() => {
    const additions = [];
    for (const entry of matched) {
      removeMissing.run(entry.id);
      if (existing.has(entry.match.ratingKey)) continue;
      existing.add(entry.match.ratingKey);
      additions.push({
        ratingKey: entry.match.ratingKey,
        artistName: entry.match.artistName,
        sourcePosition: entry.position || undefined,
      });
    }
    if (additions.length) addPlaylistTracks(db, userId, playlistKey, additions);
    updateCustomPlaylistCounts(db, userId, playlistKey);
  })();
  return matched.length;
}

export function removePlaylistTracks(db, userId, playlistKey, ratingKeys) {
  if (!ratingKeys.length) return;
  const del = db.prepare('DELETE FROM playlist_tracks WHERE user_plex_id = ? AND playlist_key = ? AND rating_key = ?');
  db.transaction(() => {
    for (const k of ratingKeys) del.run(userId, playlistKey, k);
  })();
}

export function listImportedPlaylistUnmatched(db, userId, playlistKey) {
  return db.prepare(`
    SELECT id, source_track_id, position, track_title, artist_name, artists_json, album_title, album_type, album_image_url, duration_ms, file_path, recording_mbid, selected
    FROM imported_playlist_unmatched
    WHERE user_plex_id = ? AND playlist_key = ?
    ORDER BY position ASC, artist_name COLLATE NOCASE ASC, track_title COLLATE NOCASE ASC, id ASC
  `).all(userId, playlistKey).map((row) => {
    let artists = [];
    try { artists = JSON.parse(row.artists_json || '[]'); } catch { artists = []; }
    return {
      id: Number(row.id || 0),
      sourceTrackId: String(row.source_track_id || '').trim(),
      position: Number(row.position || 0),
      title: String(row.track_title || '').trim(),
      artistName: String(row.artist_name || '').trim(),
      artists: Array.isArray(artists) ? artists.map((artist) => String(artist || '').trim()).filter(Boolean) : [],
      albumTitle: String(row.album_title || '').trim(),
      albumType: String(row.album_type || '').trim(),
      albumImageUrl: String(row.album_image_url || '').trim(),
      durationMs: Number(row.duration_ms || 0),
      filePath: String(row.file_path || '').trim(),
      recordingMbid: String(row.recording_mbid || '').trim(),
      selected: Boolean(row.selected),
    };
  });
}

export function setImportedPlaylistUnmatched(db, userId, playlistKey, rows) {
  const del = db.prepare('DELETE FROM imported_playlist_unmatched WHERE user_plex_id = ? AND playlist_key = ?');
  const ins = db.prepare(`
    INSERT INTO imported_playlist_unmatched (
      playlist_key, user_plex_id, source_track_id, position, track_title,
      artist_name, artists_json, album_title, album_type, album_image_url, duration_ms,
      file_path, recording_mbid, selected, created_at, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `);
  const now = Date.now();
  db.transaction(() => {
    del.run(userId, playlistKey);
    for (const row of (Array.isArray(rows) ? rows : [])) {
      const artists = Array.isArray(row?.artists) ? row.artists.map((artist) => String(artist || '').trim()).filter(Boolean) : [];
      ins.run(
        playlistKey,
        userId,
        String(row?.sourceTrackId || '').trim(),
        Number(row?.position || 0),
        String(row?.title || '').trim(),
        String(row?.artistName || artists[0] || '').trim(),
        JSON.stringify(artists),
        String(row?.albumTitle || '').trim(),
        String(row?.albumType || '').trim(),
        String(row?.albumImageUrl || '').trim(),
        Number(row?.durationMs || 0),
        String(row?.filePath || '').trim(),
        String(row?.recordingMbid || '').trim(),
        row?.selected === false ? 0 : 1,
        now,
        now,
      );
    }
  })();
}

export function setImportedPlaylistUnmatchedSelection(db, userId, playlistKey, { ids = [], selected = true, artistName = '', selectAll = false } = {}) {
  const now = Date.now();
  if (selectAll) {
    db.prepare('UPDATE imported_playlist_unmatched SET selected = ?, updated_at = ? WHERE user_plex_id = ? AND playlist_key = ?')
      .run(selected ? 1 : 0, now, userId, playlistKey);
    return;
  }
  const safeArtistName = String(artistName || '').trim();
  if (safeArtistName) {
    db.prepare('UPDATE imported_playlist_unmatched SET selected = ?, updated_at = ? WHERE user_plex_id = ? AND playlist_key = ? AND artist_name = ?')
      .run(selected ? 1 : 0, now, userId, playlistKey, safeArtistName);
    return;
  }
  const safeIds = Array.isArray(ids) ? ids.map((value) => Number(value || 0)).filter((value) => Number.isFinite(value) && value > 0) : [];
  if (!safeIds.length) return;
  const placeholders = safeIds.map(() => '?').join(',');
  db.prepare(`UPDATE imported_playlist_unmatched SET selected = ?, updated_at = ? WHERE user_plex_id = ? AND playlist_key = ? AND id IN (${placeholders})`)
    .run(selected ? 1 : 0, now, userId, playlistKey, ...safeIds);
}

// ─── Playlist artist state (fired thresholds) ─────────────────────────────────

export function getPlaylistArtistState(db, userId, playlistKey, artistName) {
  const row = db.prepare('SELECT thresholds_fired FROM playlist_artist_state WHERE playlist_key = ? AND user_plex_id = ? AND artist_name = ?')
    .get(playlistKey, userId, artistName);
  if (!row) return [];
  try { return JSON.parse(row.thresholds_fired || '[]'); } catch { return []; }
}

export function setPlaylistArtistState(db, userId, playlistKey, artistName, thresholdsFired) {
  db.prepare(`
    INSERT INTO playlist_artist_state (playlist_key, user_plex_id, artist_name, thresholds_fired, updated_at)
    VALUES (?, ?, ?, ?, ?)
    ON CONFLICT(playlist_key, user_plex_id, artist_name) DO UPDATE SET
      thresholds_fired = excluded.thresholds_fired, updated_at = excluded.updated_at
  `).run(playlistKey, userId, artistName, JSON.stringify(thresholdsFired || []), Date.now());
}

export function clearPlaylistState(db, userId, playlistKey) {
  db.prepare('DELETE FROM playlist_tracks WHERE user_plex_id = ? AND playlist_key = ?').run(userId, playlistKey);
  db.prepare('DELETE FROM playlist_artist_state WHERE user_plex_id = ? AND playlist_key = ?').run(userId, playlistKey);
}

export function getGenresFromMaster(db) {
  return collectDistinctMasterJsonValues(db, 'genres', { splitSemicolons: true });
}

function collectDistinctMasterJsonValues(db, columnName, { splitSemicolons = false } = {}) {
  const rows = db.prepare(`SELECT DISTINCT value FROM master_tracks, json_each(master_tracks.${columnName}) ORDER BY value`).all();
  const values = new Set();
  for (const row of rows) {
    if (!row.value) continue;
    const items = splitSemicolons
      ? String(row.value).split(';').map((s) => s.trim()).filter(Boolean)
      : [String(row.value).trim()].filter(Boolean);
    for (const item of items) {
      if (/^\d+$/.test(item)) continue;
      values.add(item);
    }
  }
  return [...values].sort();
}

export function getMoodsFromMaster(db) {
  return collectDistinctMasterJsonValues(db, 'moods');
}

export function getArtistCountriesFromMaster(db) {
  return collectDistinctMasterJsonValues(db, 'artist_countries');
}

export function getAlbumGenresFromMaster(db) {
  return collectDistinctMasterJsonValues(db, 'album_genres', { splitSemicolons: true });
}

export function getAlbumStylesFromMaster(db) {
  return collectDistinctMasterJsonValues(db, 'album_styles');
}

export function getAlbumMoodsFromMaster(db) {
  return collectDistinctMasterJsonValues(db, 'album_moods');
}

export function emptyPlaylistBuilderOptions() {
  return {
    allGenres: [],
    allMoods: [],
    allArtistCountries: [],
    allAlbumGenres: [],
    allAlbumStyles: [],
    allAlbumMoods: [],
    allLastfmTags: [],
    allTrackDecades: [],
    allPathSegments: [],
    playlistFeatureCoverage: { totalTracks: 0, presets: {} },
  };
}

// Library-wide option lists used by the playlist builder and the global playlist
// editor. Every query here scans master_tracks (or artist_tags / track_enrichment),
// so on very large libraries this takes minutes; call it through the cached
// services/playlist-builder-options.js rather than from a request handler.
export function computePlaylistBuilderOptions(db) {
  const fallback = emptyPlaylistBuilderOptions();
  const safe = (key, fn) => { try { return fn(); } catch { return fallback[key]; } };
  return {
    allGenres: safe('allGenres', () => getGenresFromMaster(db)),
    allMoods: safe('allMoods', () => getMoodsFromMaster(db)),
    allArtistCountries: safe('allArtistCountries', () => getArtistCountriesFromMaster(db)),
    allAlbumGenres: safe('allAlbumGenres', () => getAlbumGenresFromMaster(db)),
    allAlbumStyles: safe('allAlbumStyles', () => getAlbumStylesFromMaster(db)),
    allAlbumMoods: safe('allAlbumMoods', () => getAlbumMoodsFromMaster(db)),
    allLastfmTags: safe('allLastfmTags', () => getAllLastfmTags(db)),
    allTrackDecades: safe('allTrackDecades', () => getAllTrackDecadeTags(db)),
    allPathSegments: safe('allPathSegments', () => getDistinctPathSegments(db, { limit: 50000 })),
    playlistFeatureCoverage: safe('playlistFeatureCoverage', () => getFeaturePresetAvailabilityFromDb(db)),
  };
}

// ─── Artist tags (Last.fm) ────────────────────────────────────────────────────

export function saveArtistTags(db, artistName, tags) {
  db.prepare(`
    INSERT INTO artist_tags (artist_name, tags, updated_at)
    VALUES (?, ?, ?)
    ON CONFLICT(artist_name) DO UPDATE SET tags = excluded.tags, updated_at = excluded.updated_at
  `).run(artistName, JSON.stringify(tags || []), Date.now());
  // Tags only feed derived option lists, not getMasterTracks, so leave that cache alone.
  bumpLibraryDataGeneration(db);
}

// ─── Per-user track ratings ──────────────────────────────────────────────────

export const TRACK_RATING_FILTER_VALUES = ['unrated', '1', '2', '3', '4', '5'];

// Rating (0-10, Plex scale) -> filter value: '1'..'5' stars, or 'unrated'.
export function trackRatingFilterValue(rating) {
  const n = Number(rating);
  if (!Number.isFinite(n) || n <= 0) return 'unrated';
  return String(Math.min(5, Math.max(1, Math.round(n / 2))));
}

// Replace everything stored for a user with the ratings the media server reports now.
// rows: [{ ratingKey, rating, ratedAt }]; tracks left out become unrated.
export function replaceUserTrackRatings(db, userPlexId, rows) {
  const userId = String(userPlexId || '').trim();
  if (!userId) return 0;
  const now = Date.now();
  const insert = db.prepare(`
    INSERT INTO track_user_ratings (user_plex_id, plex_rating_key, rating, rated_at, updated_at)
    VALUES (?, ?, ?, ?, ?)
    ON CONFLICT(user_plex_id, plex_rating_key) DO UPDATE SET
      rating = excluded.rating, rated_at = excluded.rated_at, updated_at = excluded.updated_at
  `);
  let stored = 0;
  db.transaction(() => {
    db.prepare('DELETE FROM track_user_ratings WHERE user_plex_id = ?').run(userId);
    for (const row of Array.isArray(rows) ? rows : []) {
      const key = String(row?.ratingKey || '').trim();
      const rating = Number(row?.rating);
      if (!key || !Number.isFinite(rating) || rating <= 0) continue;
      insert.run(userId, key, rating, Number(row?.ratedAt || 0) || null, now);
      stored += 1;
    }
  })();
  return stored;
}

// One rating change (from a webhook). A rating of 0, negative or null clears it.
export function setUserTrackRating(db, userPlexId, plexRatingKey, rating, ratedAt = Date.now()) {
  const userId = String(userPlexId || '').trim();
  const key = String(plexRatingKey || '').trim();
  if (!userId || !key) return;
  const n = Number(rating);
  if (!Number.isFinite(n) || n <= 0) {
    db.prepare('DELETE FROM track_user_ratings WHERE user_plex_id = ? AND plex_rating_key = ?').run(userId, key);
    return;
  }
  db.prepare(`
    INSERT INTO track_user_ratings (user_plex_id, plex_rating_key, rating, rated_at, updated_at)
    VALUES (?, ?, ?, ?, ?)
    ON CONFLICT(user_plex_id, plex_rating_key) DO UPDATE SET
      rating = excluded.rating, rated_at = excluded.rated_at, updated_at = excluded.updated_at
  `).run(userId, key, n, Number(ratedAt) || null, Date.now());
}

export function getUserTrackRatingMap(db, userPlexId) {
  return new Map(
    db.prepare('SELECT plex_rating_key, rating FROM track_user_ratings WHERE user_plex_id = ?').all(String(userPlexId || ''))
      .map((r) => [r.plex_rating_key, Number(r.rating)]),
  );
}

// Average blend: the mean rating of the blend users who rated each track.
export function getAverageTrackRatingMap(db, userIds) {
  const sums = new Map();
  for (const uid of Array.isArray(userIds) ? userIds : []) {
    for (const [key, rating] of getUserTrackRatingMap(db, uid)) {
      const entry = sums.get(key) || { total: 0, count: 0 };
      entry.total += rating;
      entry.count += 1;
      sums.set(key, entry);
    }
  }
  return new Map([...sums].map(([key, { total, count }]) => [key, total / count]));
}

// Playlist rule userRatings: tri-state over '1'..'5' stars and 'unrated'.
export function matchesTrackRatingFilter(rating, filter) {
  if (!filter?.include && !filter?.exclude) return true;
  const value = trackRatingFilterValue(rating);
  if (filter.include && !filter.include.has(value)) return false;
  if (filter.exclude && filter.exclude.has(value)) return false;
  return true;
}

export function getArtistTagMap(db) {
  return new Map(
    db.prepare('SELECT artist_name, tags FROM artist_tags').all()
      .map((r) => [r.artist_name.toLowerCase(), JSON.parse(r.tags || '[]')]),
  );
}

function normalizeTagValue(value) {
  return String(value || '').trim().toLowerCase();
}

function resolveTrackYearValue(track = {}) {
  const direct = Number(track?.trackYear ?? track?.track_year ?? 0);
  if (Number.isInteger(direct) && direct > 0) return direct;
  const releaseDate = String(track?.originalReleaseDate || track?.original_release_date || '').trim();
  const match = releaseDate.match(/^(\d{4})/);
  return match ? Number(match[1]) : 0;
}

function parseComparableTrackDate(value) {
  const raw = String(value || '').trim();
  if (!raw) return null;
  const match = raw.match(/^(\d{4})(?:-(\d{2}))?(?:-(\d{2}))?$/);
  if (!match) return null;
  const year = Number(match[1] || 0);
  const month = Number(match[2] || 1);
  const day = Number(match[3] || 1);
  const dateValue = Date.UTC(year, Math.max(0, month - 1), day);
  return Number.isFinite(dateValue) ? dateValue : null;
}

function resolveTrackReleaseDateValue(track = {}) {
  const direct = parseComparableTrackDate(track?.originalReleaseDate || track?.original_release_date || '');
  if (direct != null) return direct;
  const year = resolveTrackYearValue(track);
  return year ? Date.UTC(year, 0, 1) : null;
}

function parsePositiveDayCount(value) {
  const days = Number(value || 0);
  return Number.isFinite(days) && days > 0 ? days : null;
}

function normalizeDateWindowMode(value) {
  const raw = String(value || '').trim();
  return ['any', 'within', 'notWithin'].includes(raw) ? raw : 'any';
}

function matchesLibraryAddedRule(track, rules = {}, now = Date.now()) {
  const mode = normalizeDateWindowMode(rules?.libraryAddedMode);
  if (mode === 'any') return true;
  const days = parsePositiveDayCount(rules?.libraryAddedDays);
  if (!days) return true;
  const addedAt = Number(track?.libraryAddedAt ?? track?.library_added_at ?? 0);
  if (!Number.isFinite(addedAt) || addedAt <= 0) return false;
  const ageMs = now - addedAt;
  if (!Number.isFinite(ageMs) || ageMs < 0) return mode === 'within';
  const thresholdMs = days * 24 * 60 * 60 * 1000;
  return mode === 'within' ? ageMs <= thresholdMs : ageMs > thresholdMs;
}

function matchesReleaseRules(track, rules = {}, now = Date.now()) {
  const minYear = Number(rules?.releaseYearMin || 0);
  const maxYear = Number(rules?.releaseYearMax || 0);
  const hasMinYear = Number.isInteger(minYear) && minYear >= 1900;
  const hasMaxYear = Number.isInteger(maxYear) && maxYear >= 1900;
  if (hasMinYear || hasMaxYear) {
    const year = resolveTrackYearValue(track);
    if (!year) return false;
    if (hasMinYear && year < minYear) return false;
    if (hasMaxYear && year > maxYear) return false;
  }

  const after = parseComparableTrackDate(rules?.releaseDateAfter || '');
  const before = parseComparableTrackDate(rules?.releaseDateBefore || '');
  if (after != null || before != null) {
    const actual = resolveTrackReleaseDateValue(track);
    if (actual == null) return false;
    if (after != null && actual < after) return false;
    if (before != null && actual > before) return false;
  }

  const mode = normalizeDateWindowMode(rules?.releaseDateMode);
  if (mode !== 'any') {
    const days = parsePositiveDayCount(rules?.releaseDateDays);
    if (days) {
      const actual = resolveTrackReleaseDateValue(track);
      if (actual == null) return false;
      const ageMs = now - actual;
      if (!Number.isFinite(ageMs) || ageMs < 0) return mode === 'within';
      const thresholdMs = days * 24 * 60 * 60 * 1000;
      if (mode === 'within' && ageMs > thresholdMs) return false;
      if (mode === 'notWithin' && ageMs <= thresholdMs) return false;
    }
  }

  return true;
}

export function getTrackDecadeTag(track = {}) {
  const year = resolveTrackYearValue(track);
  if (!Number.isInteger(year) || year < 1900 || year > 2099) return '';
  return `${Math.floor(year / 10) * 10}s`;
}

export function getAllTrackDecadeTags(db) {
  const rows = db.prepare(`
    SELECT DISTINCT year FROM (
      SELECT track_year AS year
      FROM track_enrichment
      WHERE track_year IS NOT NULL
      UNION
      SELECT CAST(substr(original_release_date, 1, 4) AS INTEGER) AS year
      FROM track_enrichment
      WHERE original_release_date GLOB '[0-9][0-9][0-9][0-9]*'
    )
    WHERE year BETWEEN 1900 AND 2099
    ORDER BY year
  `).all();
  return [...new Set(rows.map((row) => getTrackDecadeTag({ trackYear: Number(row.year || 0) })).filter(Boolean))].sort();
}

export function getEffectiveTrackTags(track = {}, artistTagMap = new Map()) {
  const artistKey = String(track?.artistName || track?.artist_name || '').trim().toLowerCase();
  return (artistTagMap?.get?.(artistKey) || [])
    .map(normalizeTagValue)
    .filter(Boolean);
}

export function getAllLastfmTags(db) {
  const rows = db.prepare('SELECT DISTINCT value FROM artist_tags, json_each(artist_tags.tags) ORDER BY value').all();
  return [...new Set(rows.map((r) => normalizeTagValue(r.value)).filter(Boolean))].sort();
}

export function getLastfmTagSyncStats(db) {
  const total = db.prepare('SELECT COUNT(*) as n FROM artist_tags').get().n;
  const withTags = db.prepare("SELECT COUNT(*) as n FROM artist_tags WHERE tags != '[]'").get().n;
  return { total, withTags };
}

// ─── User personal playlists ──────────────────────────────────────────────────

function parsePersonalPlaylist(r) {
  let trackFilters = null;
  try { trackFilters = JSON.parse(r.track_filters || 'null'); } catch { trackFilters = null; }
  return {
    id: r.id,
    userPlexId: r.user_plex_id,
    name: r.name,
    rules: JSON.parse(r.rules || '{}'),
    trackFilters,
    enabled: Boolean(r.enabled),
    createdAt: r.created_at,
    updatedAt: r.updated_at,
  };
}

export function listUserPersonalPlaylists(db, userPlexId) {
  return db.prepare('SELECT * FROM user_personal_playlists WHERE user_plex_id = ? ORDER BY created_at ASC').all(userPlexId).map(parsePersonalPlaylist);
}

export function getUserPersonalPlaylist(db, id, userPlexId) {
  const row = db.prepare('SELECT * FROM user_personal_playlists WHERE id = ? AND user_plex_id = ?').get(id, userPlexId);
  return row ? parsePersonalPlaylist(row) : null;
}

export function findUserPersonalPlaylistByName(db, userPlexId, name, { excludeId = '' } = {}) {
  const normalizedName = String(name || '').trim();
  if (!normalizedName) return null;
  const excludedId = String(excludeId || '').trim();
  const row = excludedId
    ? db.prepare(`
      SELECT * FROM user_personal_playlists
      WHERE user_plex_id = ?
        AND LOWER(TRIM(name)) = LOWER(TRIM(?))
        AND id != ?
      LIMIT 1
    `).get(userPlexId, normalizedName, excludedId)
    : db.prepare(`
      SELECT * FROM user_personal_playlists
      WHERE user_plex_id = ?
        AND LOWER(TRIM(name)) = LOWER(TRIM(?))
      LIMIT 1
    `).get(userPlexId, normalizedName);
  return row ? parsePersonalPlaylist(row) : null;
}

export function createUserPersonalPlaylist(db, userPlexId, { id, name, rules, trackFilters = null }) {
  db.prepare(`
    INSERT INTO user_personal_playlists (id, user_plex_id, name, rules, track_filters, created_at, updated_at)
    VALUES (?, ?, ?, ?, ?, ?, ?)
  `).run(id, userPlexId, name, JSON.stringify(rules || {}), JSON.stringify(trackFilters), Date.now(), Date.now());
}

export function updateUserPersonalPlaylist(db, userPlexId, { id, name, rules, trackFilters = null }) {
  db.prepare('UPDATE user_personal_playlists SET name = ?, rules = ?, track_filters = ?, updated_at = ? WHERE id = ? AND user_plex_id = ?')
    .run(name, JSON.stringify(rules || {}), JSON.stringify(trackFilters), Date.now(), id, userPlexId);
}

export function deleteUserPersonalPlaylist(db, id, userPlexId) {
  db.prepare('DELETE FROM user_personal_playlists WHERE id = ? AND user_plex_id = ?').run(id, userPlexId);
}

export function deleteUserGeneratedPlaylist(db, userPlexId, playlistKey) {
  const deleteGenerated = db.prepare('DELETE FROM user_generated_playlists WHERE user_plex_id = ? AND playlist_key = ?');
  const deleteTracks = db.prepare('DELETE FROM playlist_tracks WHERE user_plex_id = ? AND playlist_key = ?');
  const deleteImportedUnmatched = db.prepare('DELETE FROM imported_playlist_unmatched WHERE user_plex_id = ? AND playlist_key = ?');
  const deleteArtistState = db.prepare('DELETE FROM playlist_artist_state WHERE user_plex_id = ? AND playlist_key = ?');
  db.transaction(() => {
    deleteTracks.run(userPlexId, playlistKey);
    deleteImportedUnmatched.run(userPlexId, playlistKey);
    deleteArtistState.run(userPlexId, playlistKey);
    deleteGenerated.run(userPlexId, playlistKey);
  })();
}

export function cleanMasterArtistName(value) {
  let name = String(value || '').trim();
  if (!name) return '';
  name = name.replace(/\s+(f\/|feat\.?|featuring|ft\.?|with)\s+.+$/i, '').trim();
  name = name.replace(/\s+/g, ' ').trim();
  return name;
}

export function shouldDropMasterArtist(value) {
  const normalized = String(cleanMasterArtistName(value) || '').trim().toLowerCase();
  if (!normalized) return true;
  return [
    '[dialogue]',
    'dialogue',
    '[unknown]',
    'unknown',
    'va',
    'v/a',
    'various artists',
  ].includes(normalized);
}

export function buildMasterArtistKey(value) {
  return cleanMasterArtistName(value)
    .toLowerCase()
    .replace(/&/g, ' and ')
    .replace(/[^a-z0-9]+/g, ' ')
    .trim()
    .split(/\s+/)
    .filter(Boolean)
    .filter((token) => token !== 'and' && token !== 'the')
    .map((token) => (token.length > 3 && token.endsWith('s') ? token.slice(0, -1) : token))
    .join(' ');
}

function pickPreferredMasterArtistName(current, candidate) {
  const currentName = cleanMasterArtistName(current);
  const candidateName = cleanMasterArtistName(candidate);
  if (!currentName) return candidateName;
  if (!candidateName) return currentName;
  if (candidateName.length < currentName.length) return candidateName;
  if (candidateName.length === currentName.length && candidateName.localeCompare(currentName) < 0) return candidateName;
  return currentName;
}

export function dedupeMasterArtistNames(values = []) {
  const artistMap = new Map();
  values.forEach((entry) => {
    const cleaned = cleanMasterArtistName(entry);
    if (shouldDropMasterArtist(cleaned)) return;
    const key = buildMasterArtistKey(cleaned);
    if (!key) return;
    const preferred = pickPreferredMasterArtistName(artistMap.get(key), cleaned);
    artistMap.set(key, preferred);
  });
  return [...artistMap.values()].sort((a, b) => a.localeCompare(b));
}

export function getArtistsFromMaster(db, filterGenres = []) {
  if (!filterGenres.length) {
    const rows = db.prepare('SELECT DISTINCT artist_name FROM master_tracks ORDER BY artist_name').all();
    return dedupeMasterArtistNames(rows.map((r) => r.artist_name));
  }
  // Return artists who have at least one track in any of the specified genres
  const placeholders = filterGenres.map(() => '?').join(',');
  const rows = db.prepare(`
    SELECT DISTINCT m.artist_name FROM master_tracks m
    WHERE EXISTS (
      SELECT 1 FROM json_each(m.genres) g WHERE g.value IN (${placeholders})
    )
    ORDER BY m.artist_name
  `).all(...filterGenres);
  return dedupeMasterArtistNames(rows.map((r) => r.artist_name));
}

function _safeParseJson(value, fallback) {
  try { return JSON.parse(value); } catch (err) { return fallback; }
}

function _normalizeSuggestedArtistRow(row) {
  if (!row) return null;
  return {
    id: row.id,
    userPlexId: row.user_plex_id,
    artistName: row.artist_name,
    source: row.source,
    similarityScore: Number(row.similarity_score || 0),
    behaviorScore: Number(row.behavior_score || 0),
    editorialScore: Number(row.editorial_score || 0),
    totalScore: Number(row.total_score || 0),
    status: row.status,
    reason: _safeParseJson(row.reason_json || '{}', {}),
    lidarrArtistId: row.lidarr_artist_id,
    firstSuggestedAt: row.first_suggested_at,
    lastEvaluatedAt: row.last_evaluated_at,
    acceptedAt: row.accepted_at,
    dismissedAt: row.dismissed_at,
  };
}

function _normalizeSuggestedTrackRow(row) {
  if (!row) return null;
  return {
    id: row.id,
    userPlexId: row.user_plex_id,
    suggestionKey: row.suggestion_key,
    ratingKey: row.rating_key,
    artistName: row.artist_name,
    trackTitle: row.track_title,
    albumName: row.album_name,
    source: row.source,
    totalScore: Number(row.total_score || 0),
    reason: _safeParseJson(row.reason_json || '{}', {}),
    createdAt: row.created_at,
    expiresAt: row.expires_at,
  };
}

export function listSuggestedArtists(db, userPlexId, { status = '', limit = 25 } = {}) {
  const clauses = ['user_plex_id = ?'];
  const params = [userPlexId];
  if (status) {
    clauses.push('status = ?');
    params.push(status);
  } else {
    // Exclude 'already_in_lidarr' — legacy status for artists that were in Lidarr before Curatorr
    // saw them. The Lidarr progress table is authoritative; these entries serve no pipeline purpose.
    clauses.push("status != 'already_in_lidarr'");
  }
  params.push(Math.max(1, Number(limit) || 25));
  return db.prepare(`
    SELECT * FROM suggested_artists
    WHERE ${clauses.join(' AND ')}
    ORDER BY
      CASE status
        WHEN 'stuck'             THEN 0
        WHEN 'in_progress'       THEN 1
        WHEN 'queued_for_lidarr' THEN 2
        WHEN 'in_library'        THEN 3
        WHEN 'suggested'         THEN 4
        WHEN 'added_to_lidarr'   THEN 5
        WHEN 'dismissed'         THEN 6
        ELSE 7
      END ASC,
      total_score DESC,
      artist_name ASC
    LIMIT ?
  `).all(...params).map(_normalizeSuggestedArtistRow);
}

export function listUsersWithSuggestedArtists(db) {
  return db.prepare(`
    SELECT DISTINCT user_plex_id FROM suggested_artists WHERE status = 'suggested'
  `).all().map((row) => row.user_plex_id);
}

export function getSuggestedArtist(db, userPlexId, artistName) {
  const row = db.prepare(`
    SELECT * FROM suggested_artists
    WHERE user_plex_id = ? AND artist_name = ?
  `).get(userPlexId, artistName);
  return _normalizeSuggestedArtistRow(row);
}

export function upsertSuggestedArtist(db, userPlexId, artist) {
  const now = Date.now();
  const artistName = String(artist?.artistName || '').trim();
  if (!artistName) throw new Error('artistName is required');
  db.prepare(`
    INSERT INTO suggested_artists (
      user_plex_id, artist_name, source,
      similarity_score, behavior_score, editorial_score, total_score,
      status, reason_json, lidarr_artist_id,
      first_suggested_at, last_evaluated_at, accepted_at, dismissed_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(user_plex_id, artist_name) DO UPDATE SET
      source = excluded.source,
      similarity_score = excluded.similarity_score,
      behavior_score = excluded.behavior_score,
      editorial_score = excluded.editorial_score,
      total_score = excluded.total_score,
      status = excluded.status,
      reason_json = excluded.reason_json,
      lidarr_artist_id = COALESCE(excluded.lidarr_artist_id, suggested_artists.lidarr_artist_id),
      last_evaluated_at = excluded.last_evaluated_at,
      accepted_at = COALESCE(excluded.accepted_at, suggested_artists.accepted_at),
      dismissed_at = excluded.dismissed_at
  `).run(
    userPlexId,
    artistName,
    String(artist?.source || 'curatorr'),
    Number(artist?.similarityScore || 0),
    Number(artist?.behaviorScore || 0),
    Number(artist?.editorialScore || 0),
    Number(artist?.totalScore || 0),
    String(artist?.status || 'suggested'),
    JSON.stringify(artist?.reason || {}),
    artist?.lidarrArtistId ?? null,
    Number(artist?.firstSuggestedAt || now),
    Number(artist?.lastEvaluatedAt || now),
    artist?.acceptedAt ?? null,
    artist?.dismissedAt ?? null,
  );
  return db.prepare(`
    SELECT * FROM suggested_artists
    WHERE user_plex_id = ? AND artist_name = ?
  `).get(userPlexId, artistName);
}

export function setSuggestedArtistStatus(db, userPlexId, artistName, status, extra = {}) {
  const existing = db.prepare(`
    SELECT * FROM suggested_artists
    WHERE user_plex_id = ? AND artist_name = ?
  `).get(userPlexId, artistName);
  if (!existing) return null;

  const now = Date.now();
  const nextReason = extra.reason ? JSON.stringify(extra.reason) : existing.reason_json;
  const nextStatus = String(status || existing.status || 'suggested');
  const hasLidarrArtistId = Object.prototype.hasOwnProperty.call(extra, 'lidarrArtistId');
  const acceptedAt = Object.prototype.hasOwnProperty.call(extra, 'acceptedAt')
    ? extra.acceptedAt
    : (nextStatus === 'queued_for_lidarr' || nextStatus === 'added_to_lidarr' ? (existing.accepted_at || now) : existing.accepted_at);
  const dismissedAt = Object.prototype.hasOwnProperty.call(extra, 'dismissedAt')
    ? extra.dismissedAt
    : (nextStatus === 'dismissed' ? now : existing.dismissed_at);

  db.prepare(`
    UPDATE suggested_artists SET
      status = ?,
      reason_json = ?,
      lidarr_artist_id = CASE WHEN ? THEN ? ELSE lidarr_artist_id END,
      accepted_at = ?,
      dismissed_at = ?,
      last_evaluated_at = ?
    WHERE user_plex_id = ? AND artist_name = ?
  `).run(
    nextStatus,
    nextReason,
    hasLidarrArtistId ? 1 : 0,
    hasLidarrArtistId ? (extra.lidarrArtistId ?? null) : null,
    acceptedAt ?? null,
    dismissedAt ?? null,
    now,
    userPlexId,
    artistName,
  );

  return getSuggestedArtist(db, userPlexId, artistName);
}

export function listSuggestedAlbums(db, userPlexId, { status = '', limit = 25 } = {}) {
  const clauses = ['user_plex_id = ?'];
  const params = [userPlexId];
  if (status) {
    clauses.push('status = ?');
    params.push(status);
  }
  params.push(Math.max(1, Number(limit) || 25));
  return db.prepare(`
    SELECT * FROM suggested_albums
    WHERE ${clauses.join(' AND ')}
    ORDER BY rank_score DESC, artist_name ASC, album_title ASC
    LIMIT ?
  `).all(...params).map((row) => ({
    id: row.id,
    userPlexId: row.user_plex_id,
    artistName: row.artist_name,
    albumTitle: row.album_title,
    albumType: row.album_type,
    releaseDate: row.release_date,
    selectionReason: row.selection_reason,
    rankScore: Number(row.rank_score || 0),
    status: row.status,
    lidarrAlbumId: row.lidarr_album_id,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  }));
}

export function upsertSuggestedAlbum(db, userPlexId, album) {
  const now = Date.now();
  const artistName = String(album?.artistName || '').trim();
  const albumTitle = String(album?.albumTitle || '').trim();
  if (!artistName || !albumTitle) throw new Error('artistName and albumTitle are required');
  db.prepare(`
    INSERT INTO suggested_albums (
      user_plex_id, artist_name, album_title, album_type,
      release_date, selection_reason, rank_score, status,
      lidarr_album_id, created_at, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(user_plex_id, artist_name, album_title) DO UPDATE SET
      album_type = excluded.album_type,
      release_date = excluded.release_date,
      selection_reason = excluded.selection_reason,
      rank_score = excluded.rank_score,
      status = excluded.status,
      lidarr_album_id = COALESCE(excluded.lidarr_album_id, suggested_albums.lidarr_album_id),
      updated_at = excluded.updated_at
  `).run(
    userPlexId,
    artistName,
    albumTitle,
    String(album?.albumType || ''),
    String(album?.releaseDate || ''),
    String(album?.selectionReason || ''),
    Number(album?.rankScore || 0),
    String(album?.status || 'candidate'),
    album?.lidarrAlbumId ?? null,
    Number(album?.createdAt || now),
    Number(album?.updatedAt || now),
  );
}

export function listSuggestedTracks(db, userPlexId, { limit = 50 } = {}) {
  return db.prepare(`
    SELECT * FROM suggested_tracks
    WHERE user_plex_id = ?
    ORDER BY total_score DESC, created_at DESC
    LIMIT ?
  `).all(userPlexId, Math.max(1, Number(limit) || 50)).map(_normalizeSuggestedTrackRow);
}

export function upsertSuggestedTrack(db, userPlexId, track) {
  const now = Date.now();
  const suggestionKey = String(track?.suggestionKey || track?.ratingKey || '').trim();
  if (!suggestionKey) throw new Error('suggestionKey or ratingKey is required');
  db.prepare(`
    INSERT INTO suggested_tracks (
      user_plex_id, suggestion_key, rating_key, artist_name,
      track_title, album_name, source, total_score, reason_json,
      created_at, expires_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(user_plex_id, suggestion_key) DO UPDATE SET
      rating_key = excluded.rating_key,
      artist_name = excluded.artist_name,
      track_title = excluded.track_title,
      album_name = excluded.album_name,
      source = excluded.source,
      total_score = excluded.total_score,
      reason_json = excluded.reason_json,
      expires_at = excluded.expires_at
  `).run(
    userPlexId,
    suggestionKey,
    String(track?.ratingKey || ''),
    String(track?.artistName || ''),
    String(track?.trackTitle || ''),
    String(track?.albumName || ''),
    String(track?.source || 'curatorr'),
    Number(track?.totalScore || 0),
    JSON.stringify(track?.reason || {}),
    Number(track?.createdAt || now),
    track?.expiresAt ?? null,
  );
}

export function listUserGeneratedPlaylists(db, userPlexId, { activeOnly = true } = {}) {
  const clauses = ['user_plex_id = ?'];
  const params = [userPlexId];
  if (activeOnly) clauses.push('active = 1');
  return db.prepare(`
    SELECT * FROM user_generated_playlists
    WHERE ${clauses.join(' AND ')}
    ORDER BY playlist_type ASC, playlist_title ASC
  `).all(...params).map((row) => ({
    id: row.id,
    userPlexId: row.user_plex_id,
    playlistType: row.playlist_type,
    playlistKey: row.playlist_key,
    plexPlaylistId: row.plex_playlist_id,
    playlistTitle: row.playlist_title,
    titleOverride: row.title_override,
    artworkMode: String(row.artwork_mode || 'auto').trim() || 'auto',
    customArtworkAsset: String(row.custom_artwork_asset || '').trim(),
    preservedArtworkAsset: String(row.preserved_artwork_asset || '').trim(),
    sourceType: row.source_type,
    sourceRef: row.source_ref,
    sourceTitle: row.source_title,
    sourceOwner: row.source_owner,
    sourceContent: row.source_content,
    sourceFilename: row.source_filename,
    importedSyncPeriod: String(row.imported_sync_period || 'disabled').trim() || 'disabled',
    importedRefreshRequestedAt: Number(row.imported_refresh_requested_at || 0),
    audience: String(row.audience || 'personal').trim() || 'personal',
    algorithmVersion: row.algorithm_version,
    lastBuiltAt: row.last_built_at,
    lastSyncedAt: row.last_synced_at,
    trackCount: Number(row.track_count || 0),
    missingCount: Number(row.missing_count || 0),
    active: Boolean(row.active),
    backupOnly: Boolean(row.backup_only),
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  }));
}

export function listAllGeneratedPlaylists(db) {
  return db.prepare('SELECT user_plex_id, playlist_key, playlist_type, plex_playlist_id, playlist_title FROM user_generated_playlists WHERE plex_playlist_id IS NOT NULL AND plex_playlist_id != \'\'').all()
    .map((r) => ({ userPlexId: r.user_plex_id, playlistKey: r.playlist_key, playlistType: r.playlist_type, plexPlaylistId: r.plex_playlist_id, playlistTitle: r.playlist_title }));
}

export function clearGeneratedPlaylistPlexId(db, userPlexId, playlistKey) {
  db.prepare('UPDATE user_generated_playlists SET plex_playlist_id = \'\', updated_at = ? WHERE user_plex_id = ? AND playlist_key = ?')
    .run(Date.now(), userPlexId, playlistKey);
}

export function saveUserGeneratedPlaylist(db, userPlexId, playlist) {
  const now = Date.now();
  const playlistKey = String(playlist?.playlistKey || '').trim();
  if (!playlistKey) throw new Error('playlistKey is required');
  const existing = db.prepare(`
    SELECT imported_sync_period, artwork_mode, custom_artwork_asset, preserved_artwork_asset, source_content, source_filename, backup_only
    FROM user_generated_playlists
    WHERE user_plex_id = ? AND playlist_key = ?
  `).get(userPlexId, playlistKey);
  const rawImportedSyncPeriod = Object.prototype.hasOwnProperty.call(playlist || {}, 'importedSyncPeriod')
    ? String(playlist?.importedSyncPeriod || '').trim().toLowerCase()
    : String(existing?.imported_sync_period || 'disabled').trim().toLowerCase();
  const importedSyncPeriod = ['disabled', 'daily', 'weekly', 'monthly'].includes(rawImportedSyncPeriod)
    ? rawImportedSyncPeriod
    : 'disabled';
  const rawArtworkMode = Object.prototype.hasOwnProperty.call(playlist || {}, 'artworkMode')
    ? String(playlist?.artworkMode || '').trim().toLowerCase()
    : String(existing?.artwork_mode || 'auto').trim().toLowerCase();
  const artworkMode = ['auto', 'preserve', 'custom'].includes(rawArtworkMode)
    ? rawArtworkMode
    : 'auto';
  const rawAudience = String(playlist?.audience || 'personal').trim().toLowerCase();
  const audience = ['personal', 'global'].includes(rawAudience) ? rawAudience : 'personal';
  db.prepare(`
    INSERT INTO user_generated_playlists (
      user_plex_id, playlist_type, playlist_key, plex_playlist_id,
      playlist_title, title_override, artwork_mode, custom_artwork_asset, preserved_artwork_asset,
      source_type, source_ref, source_title, source_owner, source_content, source_filename, imported_sync_period,
      audience, algorithm_version, last_built_at, last_synced_at,
      track_count, missing_count, active, backup_only, created_at, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(user_plex_id, playlist_key) DO UPDATE SET
      playlist_type = excluded.playlist_type,
      plex_playlist_id = excluded.plex_playlist_id,
      playlist_title = excluded.playlist_title,
      title_override = excluded.title_override,
      artwork_mode = excluded.artwork_mode,
      custom_artwork_asset = excluded.custom_artwork_asset,
      preserved_artwork_asset = excluded.preserved_artwork_asset,
      source_type = excluded.source_type,
      source_ref = excluded.source_ref,
      source_title = excluded.source_title,
      source_owner = excluded.source_owner,
      source_content = excluded.source_content,
      source_filename = excluded.source_filename,
      imported_sync_period = excluded.imported_sync_period,
      audience = excluded.audience,
      algorithm_version = excluded.algorithm_version,
      last_built_at = COALESCE(excluded.last_built_at, user_generated_playlists.last_built_at),
      last_synced_at = COALESCE(excluded.last_synced_at, user_generated_playlists.last_synced_at),
      track_count = excluded.track_count,
      missing_count = excluded.missing_count,
      active = excluded.active,
      backup_only = excluded.backup_only,
      updated_at = excluded.updated_at
  `).run(
    userPlexId,
    String(playlist?.playlistType || 'curatorred'),
    playlistKey,
    String(playlist?.plexPlaylistId || ''),
    String(playlist?.playlistTitle || ''),
    String(playlist?.titleOverride || ''),
    artworkMode,
    String(
      Object.prototype.hasOwnProperty.call(playlist || {}, 'customArtworkAsset')
        ? (playlist?.customArtworkAsset || '')
        : (existing?.custom_artwork_asset || ''),
    ),
    String(
      Object.prototype.hasOwnProperty.call(playlist || {}, 'preservedArtworkAsset')
        ? (playlist?.preservedArtworkAsset || '')
        : (existing?.preserved_artwork_asset || ''),
    ),
    String(playlist?.sourceType || ''),
    String(playlist?.sourceRef || ''),
    String(playlist?.sourceTitle || ''),
    String(playlist?.sourceOwner || ''),
    String(
      Object.prototype.hasOwnProperty.call(playlist || {}, 'sourceContent')
        ? (playlist?.sourceContent || '')
        : (existing?.source_content || ''),
    ),
    String(
      Object.prototype.hasOwnProperty.call(playlist || {}, 'sourceFilename')
        ? (playlist?.sourceFilename || '')
        : (existing?.source_filename || ''),
    ),
    importedSyncPeriod,
    audience,
    String(playlist?.algorithmVersion || 'phase2a'),
    playlist?.lastBuiltAt ?? null,
    playlist?.lastSyncedAt ?? null,
    Number(playlist?.trackCount || 0),
    Number(playlist?.missingCount || 0),
    playlist?.active === false ? 0 : 1,
    // A backup-only playlist stays out of the media server; enabling it ends backup-only mode.
    playlist?.active === false && (
      playlist?.backupOnly !== undefined ? Boolean(playlist.backupOnly) : Boolean(existing?.backup_only)
    ) ? 1 : 0,
    Number(playlist?.createdAt || now),
    Number(playlist?.updatedAt || now),
  );
}

export function setCustomPlaylistAudience(db, userPlexId, playlistKey, audience) {
  const normalized = ['personal', 'global'].includes(String(audience || '').trim().toLowerCase())
    ? String(audience).trim().toLowerCase()
    : 'personal';
  db.prepare('UPDATE user_generated_playlists SET audience = ?, updated_at = ? WHERE user_plex_id = ? AND playlist_key = ?')
    .run(normalized, Date.now(), userPlexId, playlistKey);
}

// Queues imported playlists for the scheduled refresh without running them now.
// saveUserGeneratedPlaylist leaves this column alone, so the request survives
// until refreshScheduledImportedPlaylistsForUser clears it.
export function markImportedPlaylistsRefreshDue(db, userPlexId, playlistKeys, requestedAt = Date.now()) {
  const keys = [...new Set((Array.isArray(playlistKeys) ? playlistKeys : []).map((key) => String(key || '').trim()).filter(Boolean))];
  if (!keys.length) return 0;
  const stmt = db.prepare(`
    UPDATE user_generated_playlists
    SET imported_refresh_requested_at = ?
    WHERE user_plex_id = ? AND playlist_key = ? AND imported_refresh_requested_at = 0
  `);
  let marked = 0;
  db.transaction(() => {
    for (const key of keys) marked += stmt.run(requestedAt, userPlexId, key).changes;
  })();
  return marked;
}

export function clearImportedPlaylistRefreshDue(db, userPlexId, playlistKey) {
  db.prepare('UPDATE user_generated_playlists SET imported_refresh_requested_at = 0 WHERE user_plex_id = ? AND playlist_key = ?')
    .run(userPlexId, String(playlistKey || '').trim());
}

// ─── Playlist watch folder ────────────────────────────────────────────────────

function mapPlaylistWatchFile(row) {
  return {
    relPath: row.rel_path,
    userPlexId: row.user_plex_id,
    playlistKey: row.playlist_key,
    fileSize: Number(row.file_size || 0),
    fileMtimeMs: Number(row.file_mtime_ms || 0),
    contentHash: row.content_hash,
    artworkHash: row.artwork_hash,
    status: row.status,
    message: row.message,
    lastSeenAt: Number(row.last_seen_at || 0),
    lastImportedAt: Number(row.last_imported_at || 0),
    updatedAt: Number(row.updated_at || 0),
  };
}

export function listPlaylistWatchFiles(db) {
  return db.prepare('SELECT * FROM playlist_watch_files ORDER BY rel_path COLLATE NOCASE ASC').all().map(mapPlaylistWatchFile);
}

export function savePlaylistWatchFile(db, entry) {
  const now = Date.now();
  db.prepare(`
    INSERT INTO playlist_watch_files (
      rel_path, user_plex_id, playlist_key, file_size, file_mtime_ms, content_hash, artwork_hash,
      status, message, last_seen_at, last_imported_at, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(rel_path) DO UPDATE SET
      user_plex_id = excluded.user_plex_id, playlist_key = excluded.playlist_key,
      file_size = excluded.file_size, file_mtime_ms = excluded.file_mtime_ms,
      content_hash = excluded.content_hash, artwork_hash = excluded.artwork_hash,
      status = excluded.status, message = excluded.message,
      last_seen_at = excluded.last_seen_at, last_imported_at = excluded.last_imported_at,
      updated_at = excluded.updated_at
  `).run(
    String(entry.relPath || ''),
    String(entry.userPlexId || ''),
    String(entry.playlistKey || ''),
    Number(entry.fileSize || 0),
    Math.round(Number(entry.fileMtimeMs || 0)),
    String(entry.contentHash || ''),
    String(entry.artworkHash || ''),
    String(entry.status || 'pending'),
    String(entry.message || ''),
    Number(entry.lastSeenAt || 0),
    Number(entry.lastImportedAt || 0),
    now,
  );
}

export function deletePlaylistWatchFile(db, relPath) {
  db.prepare('DELETE FROM playlist_watch_files WHERE rel_path = ?').run(String(relPath || ''));
}

// Every user holding a copy of a playlist key (global imports are copied per user).
export function listGeneratedPlaylistUserIdsByKey(db, playlistKey) {
  return db.prepare('SELECT user_plex_id FROM user_generated_playlists WHERE playlist_key = ?')
    .all(String(playlistKey || ''))
    .map((row) => row.user_plex_id);
}

export function setAllCopiesPlaylistAudience(db, playlistKey, audience) {
  const normalized = ['personal', 'global'].includes(String(audience || '').trim().toLowerCase())
    ? String(audience).trim().toLowerCase()
    : 'personal';
  db.prepare('UPDATE user_generated_playlists SET audience = ?, updated_at = ? WHERE playlist_key = ?')
    .run(normalized, Date.now(), playlistKey);
}

export function getLidarrArtistProgress(db, userPlexId, artistName) {
  const row = db.prepare(`
    SELECT * FROM lidarr_artist_progress
    WHERE user_plex_id = ? AND artist_name = ?
  `).get(userPlexId, artistName);
  if (!row) return null;
  return {
    id: row.id,
    userPlexId: row.user_plex_id,
    artistName: row.artist_name,
    lidarrArtistId: row.lidarr_artist_id,
    currentStage: row.current_stage,
    albumsAddedCount: Number(row.albums_added_count || 0),
    lastAlbumAddedAt: row.last_album_added_at,
    nextReviewAt: row.next_review_at,
    highestObservedRank: Number(row.highest_observed_rank || 0),
    lastManualSearchAt: row.last_manual_search_at,
    lastManualSearchStatus: row.last_manual_search_status || '',
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

export function listLidarrArtistProgress(db, userPlexId, { limit = 25 } = {}) {
  return db.prepare(`
    SELECT * FROM lidarr_artist_progress
    WHERE user_plex_id = ?
    ORDER BY updated_at DESC, artist_name ASC
    LIMIT ?
  `).all(userPlexId, Math.max(1, Number(limit) || 25)).map((row) => ({
    id: row.id,
    userPlexId: row.user_plex_id,
    artistName: row.artist_name,
    lidarrArtistId: row.lidarr_artist_id,
    currentStage: row.current_stage,
    albumsAddedCount: Number(row.albums_added_count || 0),
    lastAlbumAddedAt: row.last_album_added_at,
    nextReviewAt: row.next_review_at,
    highestObservedRank: Number(row.highest_observed_rank || 0),
    lastManualSearchAt: row.last_manual_search_at,
    lastManualSearchStatus: row.last_manual_search_status || '',
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  }));
}

export function listDueLidarrArtistReviews(db, { now = Date.now(), limit = 25 } = {}) {
  return db.prepare(`
    SELECT * FROM lidarr_artist_progress
    WHERE current_stage != 'catalog_complete'
      AND (next_review_at IS NULL OR next_review_at <= ?)
    ORDER BY COALESCE(next_review_at, 0) ASC, updated_at ASC, artist_name ASC
    LIMIT ?
  `).all(Number(now || Date.now()), Math.max(1, Number(limit) || 25)).map((row) => ({
    id: row.id,
    userPlexId: row.user_plex_id,
    artistName: row.artist_name,
    lidarrArtistId: row.lidarr_artist_id,
    currentStage: row.current_stage,
    albumsAddedCount: Number(row.albums_added_count || 0),
    lastAlbumAddedAt: row.last_album_added_at,
    nextReviewAt: row.next_review_at,
    highestObservedRank: Number(row.highest_observed_rank || 0),
    lastManualSearchAt: row.last_manual_search_at,
    lastManualSearchStatus: row.last_manual_search_status || '',
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  }));
}

export function saveLidarrArtistProgress(db, userPlexId, artist) {
  const now = Date.now();
  const artistName = String(artist?.artistName || '').trim();
  if (!artistName) throw new Error('artistName is required');
  const hasLidarrArtistId = Object.prototype.hasOwnProperty.call(artist || {}, 'lidarrArtistId');
  db.prepare(`
    INSERT INTO lidarr_artist_progress (
      user_plex_id, artist_name, lidarr_artist_id, current_stage,
      albums_added_count, last_album_added_at, next_review_at,
      highest_observed_rank, last_manual_search_at, last_manual_search_status,
      created_at, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(user_plex_id, artist_name) DO UPDATE SET
      lidarr_artist_id = CASE WHEN ? THEN excluded.lidarr_artist_id ELSE lidarr_artist_progress.lidarr_artist_id END,
      current_stage = excluded.current_stage,
      albums_added_count = excluded.albums_added_count,
      last_album_added_at = COALESCE(excluded.last_album_added_at, lidarr_artist_progress.last_album_added_at),
      next_review_at = excluded.next_review_at,
      highest_observed_rank = excluded.highest_observed_rank,
      last_manual_search_at = excluded.last_manual_search_at,
      last_manual_search_status = excluded.last_manual_search_status,
      updated_at = excluded.updated_at
  `).run(
    userPlexId,
    artistName,
    artist?.lidarrArtistId ?? null,
    String(artist?.currentStage || 'suggested'),
    Number(artist?.albumsAddedCount || 0),
    artist?.lastAlbumAddedAt ?? null,
    artist?.nextReviewAt ?? null,
    Number(artist?.highestObservedRank || 0),
    artist?.lastManualSearchAt ?? null,
    String(artist?.lastManualSearchStatus || ''),
    Number(artist?.createdAt || now),
    Number(artist?.updatedAt || now),
    hasLidarrArtistId ? 1 : 0,
  );
}

export function deleteLidarrArtistProgress(db, userPlexId, artistName) {
  const existing = getLidarrArtistProgress(db, userPlexId, artistName);
  if (!existing) return null;
  db.prepare(`
    DELETE FROM lidarr_artist_progress
    WHERE user_plex_id = ? AND artist_name = ?
  `).run(userPlexId, artistName);
  return existing;
}

function _weekStartTimestamp(timestamp = Date.now()) {
  const date = new Date(Number(timestamp || Date.now()));
  const day = date.getUTCDay();
  const diff = (day + 6) % 7;
  date.setUTCHours(0, 0, 0, 0);
  date.setUTCDate(date.getUTCDate() - diff);
  return date.getTime();
}

export function getLidarrUsageSummary(db, userPlexId, periodStart = _weekStartTimestamp()) {
  const rows = db.prepare(`
    SELECT usage_key, SUM(amount) AS total
    FROM lidarr_usage
    WHERE user_plex_id = ? AND period_start = ?
    GROUP BY usage_key
  `).all(userPlexId, Number(periodStart || 0));
  return rows.reduce((acc, row) => {
    acc[String(row.usage_key || '')] = Number(row.total || 0);
    return acc;
  }, {});
}

export function recordLidarrUsage(db, userPlexId, { roleName = 'user', usageKey = '', amount = 1, createdAt = Date.now() } = {}) {
  const key = String(usageKey || '').trim().toLowerCase();
  if (!key) throw new Error('usageKey is required');
  const value = Math.max(0, Number(amount || 0));
  if (!value) return;
  const now = Number(createdAt || Date.now());
  db.prepare(`
    INSERT INTO lidarr_usage (user_plex_id, role_name, usage_key, amount, period_start, created_at)
    VALUES (?, ?, ?, ?, ?, ?)
  `).run(
    userPlexId,
    String(roleName || 'user'),
    key,
    value,
    _weekStartTimestamp(now),
    now,
  );
}

export function getCurrentLidarrUsage(db, userPlexId) {
  const periodStart = _weekStartTimestamp();
  return {
    periodStart,
    usage: getLidarrUsageSummary(db, userPlexId, periodStart),
  };
}

function _normalizeLidarrRequestRow(row) {
  if (!row) return null;
  let detail = {};
  try {
    detail = row.detail_json ? JSON.parse(row.detail_json) : {};
  } catch (_err) {
    detail = {};
  }
  return {
    id: row.id,
    userPlexId: row.user_plex_id,
    sourceKind: row.source_kind || 'manual',
    requestKind: row.request_kind || 'artist_album',
    artistName: row.artist_name || '',
    albumTitle: row.album_title || '',
    foreignArtistId: row.foreign_artist_id || '',
    status: row.status || 'queued',
    priorityOrder: Number(row.priority_order || 0),
    lidarrArtistId: row.lidarr_artist_id,
    lidarrAlbumId: row.lidarr_album_id,
    detail,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
    processedAt: row.processed_at,
  };
}

export function listLidarrRequests(db, userPlexId, { statuses = [], limit = 50 } = {}) {
  const where = [];
  const params = [];
  const normalizedUserPlexId = String(userPlexId || '').trim();
  if (normalizedUserPlexId) {
    where.push('user_plex_id = ?');
    params.push(normalizedUserPlexId);
  }
  const wanted = Array.isArray(statuses)
    ? statuses.map((value) => String(value || '').trim()).filter(Boolean)
    : [];
  if (wanted.length) {
    where.push(`status IN (${wanted.map(() => '?').join(', ')})`);
    params.push(...wanted);
  }
  params.push(Math.max(1, Number(limit) || 50));
  return db.prepare(`
    SELECT *
    FROM lidarr_requests
    ${where.length ? `WHERE ${where.join(' AND ')}` : ''}
    ORDER BY
      CASE
        WHEN status = 'queued' THEN 0
        WHEN status = 'processing' THEN 1
        WHEN status = 'completed' THEN 2
        WHEN status = 'failed' THEN 3
        ELSE 4
      END,
      priority_order ASC,
      updated_at DESC,
      created_at DESC
    LIMIT ?
  `).all(...params).map(_normalizeLidarrRequestRow);
}

export function getLidarrRequest(db, requestId, userPlexId = '') {
  const id = Number(requestId || 0);
  if (!id) return null;
  let row = null;
  if (userPlexId) {
    row = db.prepare('SELECT * FROM lidarr_requests WHERE id = ? AND user_plex_id = ?').get(id, userPlexId);
  } else {
    row = db.prepare('SELECT * FROM lidarr_requests WHERE id = ?').get(id);
  }
  return _normalizeLidarrRequestRow(row);
}

export function enqueueLidarrRequest(db, userPlexId, request = {}) {
  const artistName = String(request.artistName || '').trim();
  if (!artistName) throw new Error('artistName is required');
  const albumTitle = String(request.albumTitle || '').trim();
  const existing = db.prepare(`
    SELECT *
    FROM lidarr_requests
    WHERE user_plex_id = ? AND artist_name = ? AND album_title = ? AND status IN ('queued', 'processing')
    ORDER BY updated_at DESC
    LIMIT 1
  `).get(userPlexId, artistName, albumTitle);
  const now = Date.now();
  const nextDetail = request.detail && typeof request.detail === 'object' ? request.detail : {};
  if (existing) {
    db.prepare(`
      UPDATE lidarr_requests
      SET source_kind = ?,
          request_kind = ?,
          foreign_artist_id = ?,
          detail_json = ?,
          updated_at = ?
      WHERE id = ?
    `).run(
      String(request.sourceKind || existing.source_kind || 'manual'),
      String(request.requestKind || existing.request_kind || 'artist_album'),
      String(request.foreignArtistId || existing.foreign_artist_id || ''),
      JSON.stringify(nextDetail),
      now,
      existing.id,
    );
    return getLidarrRequest(db, existing.id, userPlexId);
  }
  const nextPriority = Number(
    db.prepare('SELECT COALESCE(MAX(priority_order), 0) AS max_priority FROM lidarr_requests WHERE user_plex_id = ? AND status = ?')
      .get(userPlexId, 'queued')?.max_priority || 0,
  ) + 1;

  // No active (queued/processing) row. Rather than inserting a fresh row and
  // leaving the old failed one behind — which is how duplicate `failed` rows
  // piled up until they wedged the retry job (issue #142) — revive the most
  // recent failed row for this artist/album and drain any older failed dupes.
  const failedDupes = db.prepare(`
    SELECT * FROM lidarr_requests
    WHERE user_plex_id = ? AND artist_name = ? AND album_title = ? AND status = 'failed'
    ORDER BY updated_at DESC, id DESC
  `).all(userPlexId, artistName, albumTitle);
  if (failedDupes.length) {
    const survivor = failedDupes[0];
    const revive = db.transaction(() => {
      for (const extra of failedDupes.slice(1)) {
        db.prepare(`UPDATE lidarr_requests SET status = 'removed', processed_at = ?, updated_at = ? WHERE id = ?`)
          .run(now, now, extra.id);
      }
      db.prepare(`
        UPDATE lidarr_requests
        SET status = 'queued',
            source_kind = ?,
            request_kind = ?,
            foreign_artist_id = ?,
            priority_order = ?,
            detail_json = ?,
            processed_at = NULL,
            updated_at = ?
        WHERE id = ?
      `).run(
        String(request.sourceKind || survivor.source_kind || 'manual'),
        String(request.requestKind || survivor.request_kind || 'artist_album'),
        String(request.foreignArtistId || survivor.foreign_artist_id || ''),
        Number(request.priorityOrder || nextPriority),
        JSON.stringify(nextDetail),
        now,
        survivor.id,
      );
    });
    revive();
    return getLidarrRequest(db, survivor.id, userPlexId);
  }

  const result = db.prepare(`
    INSERT INTO lidarr_requests (
      user_plex_id, source_kind, request_kind, artist_name, album_title,
      foreign_artist_id, status, priority_order, lidarr_artist_id, lidarr_album_id,
      detail_json, created_at, updated_at, processed_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `).run(
    userPlexId,
    String(request.sourceKind || 'manual'),
    String(request.requestKind || 'artist_album'),
    artistName,
    albumTitle,
    String(request.foreignArtistId || ''),
    String(request.status || 'queued'),
    Number(request.priorityOrder || nextPriority),
    request.lidarrArtistId ?? null,
    request.lidarrAlbumId ?? null,
    JSON.stringify(nextDetail),
    Number(request.createdAt || now),
    Number(request.updatedAt || now),
    request.processedAt ?? null,
  );
  return getLidarrRequest(db, result.lastInsertRowid, userPlexId);
}

export function updateLidarrRequest(db, requestId, changes = {}, userPlexId = '') {
  const existing = getLidarrRequest(db, requestId, userPlexId);
  if (!existing) return null;
  const mergedDetail = Object.prototype.hasOwnProperty.call(changes, 'detail')
    ? (changes.detail && typeof changes.detail === 'object' ? changes.detail : {})
    : existing.detail;
  db.prepare(`
    UPDATE lidarr_requests
    SET source_kind = ?,
        request_kind = ?,
        artist_name = ?,
        album_title = ?,
        foreign_artist_id = ?,
        status = ?,
        priority_order = ?,
        lidarr_artist_id = ?,
        lidarr_album_id = ?,
        detail_json = ?,
        updated_at = ?,
        processed_at = ?
    WHERE id = ?
  `).run(
    String(changes.sourceKind || existing.sourceKind || 'manual'),
    String(changes.requestKind || existing.requestKind || 'artist_album'),
    String(changes.artistName || existing.artistName || ''),
    String(Object.prototype.hasOwnProperty.call(changes, 'albumTitle') ? changes.albumTitle : existing.albumTitle || ''),
    String(Object.prototype.hasOwnProperty.call(changes, 'foreignArtistId') ? changes.foreignArtistId : existing.foreignArtistId || ''),
    String(changes.status || existing.status || 'queued'),
    Number(Object.prototype.hasOwnProperty.call(changes, 'priorityOrder') ? changes.priorityOrder : existing.priorityOrder || 0),
    Object.prototype.hasOwnProperty.call(changes, 'lidarrArtistId') ? changes.lidarrArtistId : existing.lidarrArtistId,
    Object.prototype.hasOwnProperty.call(changes, 'lidarrAlbumId') ? changes.lidarrAlbumId : existing.lidarrAlbumId,
    JSON.stringify(mergedDetail),
    Number(changes.updatedAt || Date.now()),
    Object.prototype.hasOwnProperty.call(changes, 'processedAt') ? changes.processedAt : existing.processedAt,
    existing.id,
  );
  return getLidarrRequest(db, existing.id, existing.userPlexId);
}

// Dedup-aware, constraint-safe re-queue of failed Lidarr requests (issue #142).
//
// The partial unique index idx_lidarr_requests_user_active keys on
// (user, artist, album, status) for status in (queued, processing), so promoting
// two failed rows for the same artist/album to 'queued' violates it. The old
// retry job did exactly that with no try/catch, so a single artist with duplicate
// failed rows threw "UNIQUE constraint failed" and permanently wedged the job.
//
// Here we group failed rows per artist/album, keep one survivor, drain the rest
// to 'removed', and only promote the survivor when no active row already exists
// and it is still under the retry limit. Each group runs in its own transaction
// so one bad group can never abort the whole pass.
export function requeueFailedLidarrRequests(db, userPlexId, { maxRetries = 3, now = Date.now() } = {}) {
  const uid = String(userPlexId || '').trim();
  if (!uid) return { requeued: 0, collapsed: 0 };

  const failedRows = db.prepare(`
    SELECT * FROM lidarr_requests
    WHERE user_plex_id = ? AND status = 'failed'
    ORDER BY updated_at ASC, id ASC
  `).all(uid).map(_normalizeLidarrRequestRow);
  if (!failedRows.length) return { requeued: 0, collapsed: 0 };

  const keyOf = (artist, album) => `${artist} ${album}`;
  const activeKeys = new Set(
    db.prepare(`
      SELECT DISTINCT artist_name, album_title
      FROM lidarr_requests
      WHERE user_plex_id = ? AND status IN ('queued', 'processing')
    `).all(uid).map((r) => keyOf(r.artist_name || '', r.album_title || '')),
  );

  const groups = new Map();
  for (const row of failedRows) {
    const key = keyOf(row.artistName, row.albumTitle);
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(row);
  }

  const setRemoved = db.prepare(`UPDATE lidarr_requests SET status = 'removed', processed_at = ?, updated_at = ? WHERE id = ?`);
  const promote = db.prepare(`UPDATE lidarr_requests SET status = 'queued', detail_json = ?, processed_at = NULL, updated_at = ? WHERE id = ?`);

  let requeued = 0;
  let collapsed = 0;

  const runGroup = db.transaction((key, rows) => {
    // Survivor = the failed row with the fewest prior retries; drain the rest.
    const sorted = [...rows].sort(
      (a, b) => Number(a.detail?.retryCount || 0) - Number(b.detail?.retryCount || 0),
    );
    const candidate = sorted[0];
    for (const dupe of sorted.slice(1)) { setRemoved.run(now, now, dupe.id); collapsed++; }
    if (activeKeys.has(key)) {
      // An active queued/processing row already covers this artist/album — the
      // survivor is redundant, so drain it too instead of colliding.
      setRemoved.run(now, now, candidate.id);
      collapsed++;
      return;
    }
    const retryCount = Number(candidate.detail?.retryCount || 0);
    if (retryCount >= maxRetries) return; // leave the survivor as 'failed'
    promote.run(
      JSON.stringify({ ...candidate.detail, retryCount: retryCount + 1, lastRetryAt: now }),
      now,
      candidate.id,
    );
    activeKeys.add(key);
    requeued++;
  });

  for (const [key, rows] of groups) {
    try {
      runGroup(key, rows);
    } catch (err) {
      try { console.warn(`[requeueFailedLidarrRequests] group failed for ${uid}: ${err?.message || err}`); } catch (_) {}
    }
  }
  return { requeued, collapsed };
}

export function removeQueuedLidarrRequest(db, requestId, userPlexId = '') {
  const existing = getLidarrRequest(db, requestId, userPlexId);
  if (!existing) return null;
  if (!['queued', 'processing', 'failed', 'completed'].includes(String(existing.status || ''))) return existing;
  return updateLidarrRequest(db, existing.id, {
    status: 'removed',
    processedAt: Date.now(),
    updatedAt: Date.now(),
  }, existing.userPlexId);
}

export function reorderQueuedLidarrRequests(db, userPlexId, requestIds = []) {
  const ids = Array.isArray(requestIds)
    ? requestIds.map((value) => Number(value || 0)).filter((value) => value > 0)
    : [];
  if (!ids.length) return [];
  const queued = listLidarrRequests(db, userPlexId, { statuses: ['queued'], limit: 500 });
  const queuedIds = new Set(queued.map((item) => item.id));
  const filtered = ids.filter((id) => queuedIds.has(id));
  const remainder = queued.map((item) => item.id).filter((id) => !filtered.includes(id));
  const ordered = [...filtered, ...remainder];
  const stmt = db.prepare('UPDATE lidarr_requests SET priority_order = ?, updated_at = ? WHERE id = ? AND user_plex_id = ?');
  const now = Date.now();
  const tx = db.transaction(() => {
    ordered.forEach((id, index) => {
      stmt.run(index + 1, now, id, userPlexId);
    });
  });
  tx();
  return listLidarrRequests(db, userPlexId, { statuses: ['queued'], limit: 500 });
}

// Returns { forUser: {artistCount, trackCount} | null, average: {artistCount, trackCount} }
// rules: { artistTiers, trackTiers, topNPerArtist: number|null, maxTracks: number|null }
// smartSettings: { artistSkipRank, artistBelterRank }
function normalizeAlbumPopularityMode(value) {
  const normalized = String(value || '').trim();
  if (normalized === 'top3Only' || normalized === 'excludeTop3') return normalized;
  return 'all';
}

function normalizePopularityMode(value) {
  const normalized = String(value || '').trim();
  if (['top50', 'top25', 'top10', 'top5', 'custom'].includes(normalized)) return normalized;
  return 'all';
}

function normalizePopularityPercent(value) {
  const num = Number(value);
  if (!Number.isFinite(num)) return null;
  return Math.max(1, Math.min(100, Math.round(num)));
}

function resolvePopularityPercent(mode, value) {
  const normalized = normalizePopularityMode(mode);
  if (normalized === 'top50') return 50;
  if (normalized === 'top25') return 25;
  if (normalized === 'top10') return 10;
  if (normalized === 'top5') return 5;
  if (normalized === 'custom') return normalizePopularityPercent(value);
  return null;
}

function albumPopularityGroupKey(track) {
  const artistKey = String(track?.artistName || '').trim().toLowerCase();
  const albumKey = String(track?.albumName || '').trim().toLowerCase();
  return artistKey && albumKey ? `${artistKey}|${albumKey}` : '';
}

function buildAlbumPopularTopTrackKeySet(tracks, limit = 3) {
  const groups = new Map();
  for (const track of tracks || []) {
    const groupKey = albumPopularityGroupKey(track);
    const ratingKey = String(track?.ratingKey || '').trim();
    if (!groupKey || !ratingKey) continue;
    if (!groups.has(groupKey)) groups.set(groupKey, []);
    groups.get(groupKey).push(track);
  }
  const keepKeys = new Set();
  for (const groupTracks of groups.values()) {
    groupTracks
      .slice()
      .sort((a, b) => (Number(b?.ratingCount || 0) - Number(a?.ratingCount || 0))
        || (Number(b?.viewCount || 0) - Number(a?.viewCount || 0))
        || String(a?.trackTitle || '').localeCompare(String(b?.trackTitle || ''))
        || String(a?.ratingKey || '').localeCompare(String(b?.ratingKey || '')))
      .slice(0, Math.max(1, Number(limit) || 3))
      .forEach((track) => {
        if (Number(track?.ratingCount || 0) > 0) keepKeys.add(String(track.ratingKey || ''));
      });
  }
  return keepKeys;
}

function applyAbsolutePopularityMode(tracks, mode, percentValue) {
  const percent = resolvePopularityPercent(mode, percentValue);
  if (!percent || percent >= 100) return tracks;
  const sorted = (tracks || []).slice().sort((a, b) => (Number(b?.ratingCount || b?.rc || 0) - Number(a?.ratingCount || a?.rc || 0))
    || (Number(b?.viewCount || 0) - Number(a?.viewCount || 0))
    || String(a?.trackTitle || '').localeCompare(String(b?.trackTitle || ''))
    || String(a?.ratingKey || '').localeCompare(String(b?.ratingKey || '')));
  const keepCount = Math.max(1, Math.ceil(sorted.length * (percent / 100)));
  const keepKeys = new Set(sorted.slice(0, keepCount).map((track) => String(track?.ratingKey || '')).filter(Boolean));
  return tracks.filter((track) => keepKeys.has(String(track?.ratingKey || '')));
}

function shufflePreviewTracks(tracks = []) {
  const items = Array.isArray(tracks) ? [...tracks] : [];
  for (let i = items.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [items[i], items[j]] = [items[j], items[i]];
  }
  return items;
}

function previewTrackComparator(sortBy) {
  return (a, b) => {
    if (sortBy === 'tierWeight') return (Number(b?.tw || 0) - Number(a?.tw || 0)) || (Number(b?.rc || 0) - Number(a?.rc || 0));
    if (sortBy === 'playCount') return (Number(b?.pc || 0) - Number(a?.pc || 0)) || (Number(b?.rc || 0) - Number(a?.rc || 0));
    if (sortBy === 'libraryAddedDesc') return (Number(b?.libraryAddedAt || 0) - Number(a?.libraryAddedAt || 0)) || (Number(b?.rc || 0) - Number(a?.rc || 0));
    if (sortBy === 'releaseDateDesc') return (Number(resolveTrackReleaseDateValue(b) || 0) - Number(resolveTrackReleaseDateValue(a) || 0)) || (Number(b?.rc || 0) - Number(a?.rc || 0));
    return (Number(b?.rc || 0) - Number(a?.rc || 0))
      || (Number(b?.tw || 0) - Number(a?.tw || 0))
      || String(a?.artistName || '').localeCompare(String(b?.artistName || ''))
      || String(a?.trackTitle || '').localeCompare(String(b?.trackTitle || ''));
  };
}

function selectPreviewTracks(tracks = [], { sortBy = 'ratingCount', topNPerArtist = null, maxTracksPerAlbum = null, maxTracks = null } = {}) {
  const artistLimit = topNPerArtist ? Math.max(1, Number(topNPerArtist)) : null;
  const albumLimit = maxTracksPerAlbum ? Math.max(1, Number(maxTracksPerAlbum)) : null;
  const trackLimit = maxTracks ? Math.max(1, Number(maxTracks)) : null;
  const orderedTracks = sortBy === 'random'
    ? shufflePreviewTracks(tracks)
    : [...tracks].sort(previewTrackComparator(sortBy));
  const artistCounts = new Map();
  const albumCounts = new Map();
  const selected = [];
  for (const track of orderedTracks) {
    const artistKey = String(track?.artistName || '').trim().toLowerCase();
    if (artistLimit && artistKey && (artistCounts.get(artistKey) || 0) >= artistLimit) continue;
    const albumKey = String(track?.albumName || '').trim().toLowerCase();
    if (albumLimit && albumKey && (albumCounts.get(albumKey) || 0) >= albumLimit) continue;
    selected.push(track);
    if (artistLimit && artistKey) artistCounts.set(artistKey, (artistCounts.get(artistKey) || 0) + 1);
    if (albumLimit && albumKey) albumCounts.set(albumKey, (albumCounts.get(albumKey) || 0) + 1);
    if (trackLimit && selected.length >= trackLimit) break;
  }
  return selected;
}

// Personal/global playlist rule excludeSkipLimited: leave out tracks the user keeps skipping.
// Same test as the smart playlists: skipped up to the user's skip limit (or excluded by hand
// on the Tracks page), unless the user has manually included the track again.
export function isSkipLimitExcluded(stat) {
  return Number(stat?.excluded_from_smart || 0) === 1 && Number(stat?.manually_included || 0) !== 1;
}

// Blend "veto": track keys this user rules out. Normally any track whose last play was a
// skip; with excludeSkipLimited on, only tracks skipped up to the user's skip limit.
export function listBlendVetoTrackKeys(db, userPlexId, rules) {
  const sql = rules?.excludeSkipLimited === true
    ? 'SELECT plex_rating_key FROM track_stats WHERE user_plex_id = ? AND excluded_from_smart = 1 AND manually_included != 1'
    : "SELECT plex_rating_key FROM track_stats WHERE user_plex_id = ? AND tier = 'skip'";
  return db.prepare(sql).all(userPlexId).map((r) => r.plex_rating_key);
}

export function previewGlobalPlaylist(db, rules, userIdFilter, smartSettings, filteredMasterTracks) {
  const masterTracks = filteredMasterTracks ?? getMasterTracks(db);
  const albumPopularityMode = normalizeAlbumPopularityMode(rules?.albumPopularityMode);
  const popularityMode = normalizePopularityMode(rules?.popularityMode);
  const albumPopularTrackKeys = albumPopularityMode === 'all'
    ? null
    : buildAlbumPopularTopTrackKeySet(getMasterTracks(db), 3);
  const artistTagMap = getArtistTagMap(db);
  const skipRank = Number(smartSettings?.artistSkipRank ?? 2);
  const belterRank = Number(smartSettings?.artistBelterRank ?? 8);
  const sortBy = String(rules?.sortBy || 'ratingCount');

  function classifyArtist(score) {
    if (score === null || score === undefined) return 'unranked';
    if (score >= belterRank) return 'belter';
    if (score >= 5) return 'decent';
    if (score > skipRank) return 'halfDecent';
    return 'skip';
  }

  const artistTierFilter = parseTriStateFilter(rules?.artistTiers);
  const trackTierFilter  = parseTriStateFilter(rules?.trackTiers);
  const gf = parseTriStateFilter(rules?.genres);
  const mf = parseTriStateFilter(rules?.moods);
  const acf = parseTriStateFilter(rules?.artistCountries);
  const agf = parseTriStateFilter(rules?.albumGenres);
  const asf = parseTriStateFilter(rules?.albumStyles);
  const amf = parseTriStateFilter(rules?.albumMoods);
  const tf = parseTriStateFilter(rules?.tags);
  const df = parseTriStateFilter(rules?.decades);
  const topN = rules?.topNPerArtist ? Math.max(1, Number(rules.topNPerArtist)) : null;
  const maxT = rules?.maxTracks     ? Math.max(1, Number(rules.maxTracks))     : null;
  const maxPerAlbum = rules?.maxTracksPerAlbum ? Math.max(1, Number(rules.maxTracksPerAlbum)) : null;
  const lastPlayedMode = String(rules?.lastPlayedMode || '').trim();
  const excludeSkipLimited = rules?.excludeSkipLimited === true;
  const ratingFilter = parseTriStateFilter(rules?.userRatings);
  const usesRatings = Boolean(ratingFilter.include || ratingFilter.exclude);

  function matchesLastPlayedRule(stat) {
    const mode = ['any', 'within', 'notWithin', 'never'].includes(lastPlayedMode) ? lastPlayedMode : 'any';
    if (mode === 'any') return true;

    const lastPlayedAt = Number(stat?.last_played_at ?? stat?.lastPlayedAt ?? 0);
    const playCount = Number(stat?.play_count ?? stat?.playCount ?? 0);
    const hasPlayed = lastPlayedAt > 0 || playCount > 0;

    if (mode === 'never') return !hasPlayed;

    const days = Number(rules?.lastPlayedDays || 0);
    if (!Number.isFinite(days) || days <= 0) return true;

    if (!hasPlayed) return mode === 'notWithin';

    const ageMs = Date.now() - lastPlayedAt;
    if (!Number.isFinite(ageMs) || ageMs < 0) return mode === 'within';

    const thresholdMs = days * 24 * 60 * 60 * 1000;
    return mode === 'within' ? ageMs <= thresholdMs : ageMs > thresholdMs;
  }

  function matchesPlayCountRule(stat) {
    const min = rules?.playCountMin == null || rules.playCountMin === '' ? null : Number(rules.playCountMin);
    const max = rules?.playCountMax == null || rules.playCountMax === '' ? null : Number(rules.playCountMax);
    const hasMin = Number.isFinite(min) && min > 0;
    const hasMax = Number.isFinite(max) && max >= 0;
    if (!hasMin && !hasMax) return true;
    const playCount = Number(stat?.play_count ?? stat?.playCount ?? 0);
    if (hasMin && playCount < min) return false;
    if (hasMax && playCount > max) return false;
    return true;
  }

  function matchesSeasonalRule(track) {
    const seasonalGenres = Array.isArray(rules?.seasonalGenres) ? rules.seasonalGenres.filter(Boolean) : [];
    const seasonalKeywords = Array.isArray(rules?.seasonalKeywords) ? rules.seasonalKeywords.filter(Boolean) : [];
    const seasonalExcludeGenres = Array.isArray(rules?.seasonalExcludeGenres) ? rules.seasonalExcludeGenres.filter(Boolean) : [];
    const seasonalExcludeKeywords = Array.isArray(rules?.seasonalExcludeKeywords) ? rules.seasonalExcludeKeywords.filter(Boolean) : [];
    const seasonalGenresMode = rules?.seasonalGenresMode === 'all' ? 'all' : 'any';
    const seasonalKeywordsMode = rules?.seasonalKeywordsMode === 'all' ? 'all' : 'any';
    if (!seasonalGenres.length && !seasonalKeywords.length && !seasonalExcludeGenres.length && !seasonalExcludeKeywords.length) return true;

    const genreMatch = seasonalGenres.length
      ? (seasonalGenresMode === 'all'
        ? seasonalGenres.every((genre) => (track?.genres || []).includes(genre))
        : (track?.genres || []).some((genre) => seasonalGenres.includes(genre)))
      : false;
    const genreExcluded = seasonalExcludeGenres.length
      ? (track?.genres || []).some((genre) => seasonalExcludeGenres.includes(genre))
      : false;

    const haystacks = [track?.trackTitle, track?.albumName]
      .map((value) => String(value || '').trim().toLowerCase())
      .filter(Boolean);
    const keywordMatch = seasonalKeywords.length ? seasonalKeywords[seasonalKeywordsMode === 'all' ? 'every' : 'some']((keyword) => {
      const needle = String(keyword || '').trim().toLowerCase();
      return needle && haystacks.some((haystack) => haystack.includes(needle));
    }) : false;
    const keywordExcluded = seasonalExcludeKeywords.some((keyword) => {
      const needle = String(keyword || '').trim().toLowerCase();
      return needle && haystacks.some((haystack) => haystack.includes(needle));
    });

    if (genreExcluded || keywordExcluded) return false;
    if (!seasonalGenres.length && !seasonalKeywords.length) return true;
    return genreMatch || keywordMatch;
  }

  function matchesTriStateValues(values, filter) {
    const items = Array.isArray(values) ? values : [];
    if (filter.include && !(filter.includeMode === 'all'
      ? Array.from(filter.include).every((value) => items.includes(value))
      : items.some((value) => filter.include.has(value)))) return false;
    if (filter.exclude && items.some((value) => filter.exclude.has(value))) return false;
    return true;
  }

  // Returns both the eligible pool and the final output estimate for a given pre-built artistMap + trackMap.
  function runWithMaps(artistMap, trackMap, ratingMap = null) {
    const matchedTracks = [];
    for (const t of masterTracks) {
      const score = artistMap.get((t.artistName || '').toLowerCase()) ?? null;
      const artistTier = classifyArtist(score);
      if (artistTierFilter.include && !artistTierFilter.include.has(artistTier)) continue;
      if (artistTierFilter.exclude && artistTierFilter.exclude.has(artistTier)) continue;

      const stat = trackMap.get(t.ratingKey);
      const rawTier = stat?.tier || 'curatorr';
      const normTier = rawTier === 'half-decent' ? 'halfDecent' : rawTier === 'curatorr' ? 'unplayed' : rawTier;
      if (trackTierFilter.include && !trackTierFilter.include.has(normTier)) continue;
      if (trackTierFilter.exclude && trackTierFilter.exclude.has(normTier)) continue;
      if (excludeSkipLimited && isSkipLimitExcluded(stat)) continue;
      if (usesRatings && !matchesTrackRatingFilter(ratingMap?.get(t.ratingKey), ratingFilter)) continue;
      if (!matchesLastPlayedRule(stat)) continue;
      if (!matchesPlayCountRule(stat)) continue;
      if (!matchesLibraryAddedRule(t, rules)) continue;
      if (!matchesReleaseRules(t, rules)) continue;

      if (!matchesTriStateValues(t.genres || [], gf)) continue;
      if (!matchesTriStateValues(t.moods || [], mf)) continue;
      if (!matchesTriStateValues(t.artistCountries || [], acf)) continue;
      if (!matchesTriStateValues(t.albumGenres || [], agf)) continue;
      if (!matchesTriStateValues(t.albumStyles || [], asf)) continue;
      if (!matchesTriStateValues(t.albumMoods || [], amf)) continue;
      if (tf.include || tf.exclude) {
        const artistTags = getEffectiveTrackTags(t, artistTagMap);
        if (tf.include && !(tf.includeMode === 'all'
          ? Array.from(tf.include).every((tag) => artistTags.includes(tag))
          : artistTags.some((tag) => tf.include.has(tag)))) continue;
        if (tf.exclude && artistTags.some((tag) => tf.exclude.has(tag))) continue;
      }
      if (df.include || df.exclude) {
        const trackDecade = getTrackDecadeTag(t);
        if (df.include && !df.include.has(trackDecade)) continue;
        if (df.exclude && trackDecade && df.exclude.has(trackDecade)) continue;
      }
      if (!matchesSeasonalRule(t)) continue;
      if (albumPopularTrackKeys) {
        const isPopular = albumPopularTrackKeys.has(String(t.ratingKey || ''));
        if (albumPopularityMode === 'top3Only' && !isPopular) continue;
        if (albumPopularityMode === 'excludeTop3' && isPopular) continue;
      }
      matchedTracks.push({
        ratingKey: t.ratingKey,
        artistName: t.artistName || '',
        trackTitle: t.trackTitle || '',
        albumName: t.albumName || '',
        ratingCount: Number(t.ratingCount || 0),
        viewCount: Number(t.viewCount || 0),
        libraryAddedAt: Number(t.libraryAddedAt || 0),
        trackYear: t.trackYear == null ? null : Number(t.trackYear || 0),
        originalReleaseDate: String(t.originalReleaseDate || ''),
        rc: t.ratingCount || 0,
        tw: stat?.tier_weight || 0,
        pc: stat?.play_count || 0,
      });
    }

    const popularityFilteredTracks = applyAbsolutePopularityMode(matchedTracks, popularityMode, rules?.popularityPercent);
    const eligibleArtistCount = new Set(popularityFilteredTracks.map((track) => String(track.artistName || '').trim()).filter(Boolean)).size;
    const eligibleTrackCount = popularityFilteredTracks.length;
    const finalTracks = selectPreviewTracks(popularityFilteredTracks, {
      sortBy,
      topNPerArtist: topN,
      maxTracksPerAlbum: maxPerAlbum,
      maxTracks: maxT,
    });
    const artistCount = new Set(finalTracks.map((track) => String(track.artistName || '').trim()).filter(Boolean)).size;
    return {
      artistCount,
      trackCount: finalTracks.length,
      eligibleArtistCount,
      eligibleTrackCount,
    };
  }

  // Returns the Set of qualifying ratingKeys for a single user (used by blend set ops)
  function runKeysForUser(uid) {
    const ratingMap = usesRatings ? getUserTrackRatingMap(db, uid) : null;
    const artistMap = new Map(
      db.prepare('SELECT artist_name, ranking_score FROM artist_stats WHERE user_plex_id = ?').all(uid)
        .map((r) => [r.artist_name.toLowerCase(), r.ranking_score]),
    );
    const trackMap = new Map(
      db.prepare('SELECT plex_rating_key, tier, tier_weight, play_count, last_played_at, excluded_from_smart, manually_included FROM track_stats WHERE user_plex_id = ?').all(uid)
        .map((r) => [r.plex_rating_key, r]),
    );
    const matchedTracks = [];
    for (const t of masterTracks) {
      const score = artistMap.get((t.artistName || '').toLowerCase()) ?? null;
      const artistTier = classifyArtist(score);
      if (artistTierFilter.include && !artistTierFilter.include.has(artistTier)) continue;
      if (artistTierFilter.exclude && artistTierFilter.exclude.has(artistTier)) continue;
      const stat = trackMap.get(t.ratingKey);
      const rawTier = stat?.tier || 'curatorr';
      const normTier = rawTier === 'half-decent' ? 'halfDecent' : rawTier === 'curatorr' ? 'unplayed' : rawTier;
      if (trackTierFilter.include && !trackTierFilter.include.has(normTier)) continue;
      if (trackTierFilter.exclude && trackTierFilter.exclude.has(normTier)) continue;
      if (excludeSkipLimited && isSkipLimitExcluded(stat)) continue;
      if (usesRatings && !matchesTrackRatingFilter(ratingMap?.get(t.ratingKey), ratingFilter)) continue;
      if (!matchesLastPlayedRule(stat)) continue;
      if (!matchesPlayCountRule(stat)) continue;
      if (!matchesLibraryAddedRule(t, rules)) continue;
      if (!matchesReleaseRules(t, rules)) continue;
      if (!matchesTriStateValues(t.genres || [], gf)) continue;
      if (!matchesTriStateValues(t.moods || [], mf)) continue;
      if (!matchesTriStateValues(t.artistCountries || [], acf)) continue;
      if (!matchesTriStateValues(t.albumGenres || [], agf)) continue;
      if (!matchesTriStateValues(t.albumStyles || [], asf)) continue;
      if (!matchesTriStateValues(t.albumMoods || [], amf)) continue;
      if (tf.include || tf.exclude) {
        const artistTags = getEffectiveTrackTags(t, artistTagMap);
        if (tf.include && !(tf.includeMode === 'all'
          ? Array.from(tf.include).every((tag) => artistTags.includes(tag))
          : artistTags.some((tag) => tf.include.has(tag)))) continue;
        if (tf.exclude && artistTags.some((tag) => tf.exclude.has(tag))) continue;
      }
      if (df.include || df.exclude) {
        const trackDecade = getTrackDecadeTag(t);
        if (df.include && !df.include.has(trackDecade)) continue;
        if (df.exclude && trackDecade && df.exclude.has(trackDecade)) continue;
      }
      if (!matchesSeasonalRule(t)) continue;
      if (albumPopularTrackKeys) {
        const isPopular = albumPopularTrackKeys.has(String(t.ratingKey || ''));
        if (albumPopularityMode === 'top3Only' && !isPopular) continue;
        if (albumPopularityMode === 'excludeTop3' && isPopular) continue;
      }
      matchedTracks.push({
        ratingKey: t.ratingKey,
        artistName: t.artistName || '',
        trackTitle: t.trackTitle || '',
        albumName: t.albumName || '',
        ratingCount: Number(t.ratingCount || 0),
        viewCount: Number(t.viewCount || 0),
        libraryAddedAt: Number(t.libraryAddedAt || 0),
        trackYear: t.trackYear == null ? null : Number(t.trackYear || 0),
        originalReleaseDate: String(t.originalReleaseDate || ''),
        rc: t.ratingCount || 0,
        tw: stat?.tier_weight || 0,
        pc: stat?.play_count || 0,
      });
    }
    const keys = new Set(selectPreviewTracks(applyAbsolutePopularityMode(matchedTracks, popularityMode, rules?.popularityPercent), {
      sortBy,
      topNPerArtist: topN,
      maxTracksPerAlbum: maxPerAlbum,
      maxTracks: maxT,
    }).map((track) => String(track.ratingKey || ''))
      .filter(Boolean));
    return keys;
  }

  function runForUser(uid) {
    const artistMap = new Map(
      db.prepare('SELECT artist_name, ranking_score FROM artist_stats WHERE user_plex_id = ?').all(uid)
        .map((r) => [r.artist_name.toLowerCase(), r.ranking_score]),
    );
    const trackMap = new Map(
      db.prepare('SELECT plex_rating_key, tier, tier_weight, play_count, last_played_at, excluded_from_smart, manually_included FROM track_stats WHERE user_plex_id = ?').all(uid)
        .map((r) => [r.plex_rating_key, r]),
    );
    return runWithMaps(artistMap, trackMap, usesRatings ? getUserTrackRatingMap(db, uid) : null);
  }

  // ── Blend preview ──────────────────────────────────────────────────────────
  const blendUsers = Array.isArray(rules?.blendUsers) && rules.blendUsers.length ? rules.blendUsers : null;
  const blendMode  = blendUsers ? (rules?.blendMode || 'average') : null;

  if (blendMode === 'average') {
    const artistGroups = new Map();
    const trackGroups  = new Map();
    for (const uid of blendUsers) {
      db.prepare('SELECT artist_name, ranking_score FROM artist_stats WHERE user_plex_id = ?').all(uid)
        .forEach((r) => {
          const key = r.artist_name.toLowerCase();
          if (!artistGroups.has(key)) artistGroups.set(key, []);
          artistGroups.get(key).push(r.ranking_score);
        });
      db.prepare('SELECT plex_rating_key, tier, tier_weight, play_count, last_played_at, excluded_from_smart, manually_included FROM track_stats WHERE user_plex_id = ?').all(uid)
        .forEach((r) => {
          if (!trackGroups.has(r.plex_rating_key)) trackGroups.set(r.plex_rating_key, {
            weights: [],
            tiers: [],
            playCounts: [],
            lastPlayedAts: [],
            skipLimited: false,
          });
          const d = trackGroups.get(r.plex_rating_key);
          d.weights.push(r.tier_weight || 0);
          d.tiers.push(r.tier || 'curatorr');
          d.playCounts.push(r.play_count || 0);
          if (Number(r.last_played_at || 0) > 0) d.lastPlayedAts.push(Number(r.last_played_at || 0));
          if (isSkipLimitExcluded(r)) d.skipLimited = true;
        });
    }
    const avgArtistMap = new Map();
    for (const [name, scores] of artistGroups) {
      avgArtistMap.set(name, scores.reduce((a, b) => a + b, 0) / scores.length);
    }
    const avgTrackMap = new Map();
    for (const [key, data] of trackGroups) {
      const tierCounts = {};
      for (const t of data.tiers) tierCounts[t] = (tierCounts[t] || 0) + 1;
      const tier = Object.entries(tierCounts).sort((a, b) => b[1] - a[1])[0][0];
      avgTrackMap.set(key, {
        tier,
        tier_weight: data.weights.reduce((a, b) => a + b, 0) / data.weights.length,
        play_count: data.playCounts.length
          ? Math.round(data.playCounts.reduce((a, b) => a + b, 0) / data.playCounts.length)
          : 0,
        last_played_at: data.lastPlayedAts.length ? Math.max(...data.lastPlayedAts) : 0,
        // Any blend user who keeps skipping a track rules it out.
        excluded_from_smart: data.skipLimited ? 1 : 0,
        manually_included: 0,
      });
    }
    return { forUser: runWithMaps(avgArtistMap, avgTrackMap, usesRatings ? getAverageTrackRatingMap(db, blendUsers) : null), average: null };
  }

  if (blendMode === 'intersection' || blendMode === 'union' || blendMode === 'veto') {
    const perUserSets = blendUsers.map(runKeysForUser);
    let resultKeys;
    if (blendMode === 'intersection') {
      if (!perUserSets.length) return { forUser: { artistCount: 0, trackCount: 0, eligibleArtistCount: 0, eligibleTrackCount: 0 }, average: null };
      const [first, ...rest] = perUserSets;
      resultKeys = new Set([...first].filter((k) => rest.every((s) => s.has(k))));
    } else {
      resultKeys = new Set();
      for (const s of perUserSets) for (const k of s) resultKeys.add(k);
      if (blendMode === 'veto') {
        for (const uid of blendUsers) {
          for (const key of listBlendVetoTrackKeys(db, uid, rules)) resultKeys.delete(key);
        }
      }
    }
    const eligibleTracks = masterTracks.filter((t) => resultKeys.has(t.ratingKey));
    const eligibleArtistCount = new Set(eligibleTracks.map((t) => t.artistName)).size;
    const finalTracks = selectPreviewTracks(eligibleTracks.map((track) => ({
      ...track,
      rc: Number(track?.ratingCount || 0),
      tw: 0,
      pc: 0,
    })), {
      sortBy,
      topNPerArtist: topN,
      maxTracksPerAlbum: maxPerAlbum,
      maxTracks: maxT,
    });
    const artistCount = new Set(finalTracks.map((t) => t.artistName)).size;
    return {
      forUser: {
        artistCount,
        trackCount: finalTracks.length,
        eligibleArtistCount,
        eligibleTrackCount: eligibleTracks.length,
      },
      average: null,
    };
  }

  // ── Standard single-user or all-users average ──────────────────────────────
  if (userIdFilter) {
    return { forUser: runForUser(userIdFilter), average: null };
  }

  const allIds = db.prepare('SELECT DISTINCT user_plex_id FROM artist_stats').all().map((r) => r.user_plex_id);
  if (!allIds.length) return { forUser: null, average: { artistCount: 0, trackCount: 0, eligibleArtistCount: 0, eligibleTrackCount: 0 } };
  const results = allIds.map(runForUser);
  return {
    forUser: null,
    average: {
      artistCount: Math.round(results.reduce((s, r) => s + r.artistCount, 0) / results.length),
      trackCount:  Math.round(results.reduce((s, r) => s + r.trackCount,  0) / results.length),
      eligibleArtistCount: Math.round(results.reduce((s, r) => s + r.eligibleArtistCount, 0) / results.length),
      eligibleTrackCount: Math.round(results.reduce((s, r) => s + r.eligibleTrackCount, 0) / results.length),
    },
  };
}

// Manual override for the three-position track control. Neutral retains automatic exclusions.
export function setTrackPreference(db,userPlexId,ratingKey,preference){
 if(!['pinned','neutral','excluded'].includes(preference))throw new RangeError('Invalid track preference.');
 if(!userPlexId||!ratingKey)throw new Error('A listener and track are required.');
 db.transaction(()=>{
  if(preference==='pinned')return setTrackInclusion(db,userPlexId,ratingKey,true);
  if(preference==='excluded')return setTrackExclusion(db,userPlexId,ratingKey,true);
  const existing=db.prepare('SELECT 1 FROM track_stats WHERE user_plex_id=? AND plex_rating_key=?').get(userPlexId,ratingKey);
  if(!existing)return setTrackInclusion(db,userPlexId,ratingKey,false);
  db.prepare(`UPDATE track_stats SET manually_included=0,
    excluded_from_smart=CASE WHEN manually_excluded=1 THEN 0 ELSE excluded_from_smart END,
    manually_excluded=0,updated_at=? WHERE user_plex_id=? AND plex_rating_key=?`).run(Date.now(),userPlexId,ratingKey);
 })();
}
