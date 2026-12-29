import {createPlayerHistory as prepareInstallationPlayerHistory} from './services/player-history.js';
import {ACQUISITION_SCHEMA as installationAcquisitionSchema} from './services/acquisition-schema.js';
const prepareInstallationSchema=db=>{prepareInstallationPlayerHistory(db);db.exec(installationAcquisitionSchema);};
import {createInstallationBackup} from './services/installation-backup.js';
import {registerInstallationBackup} from './routes/api-installation-backup.js';
import { uiExperience } from './ui-experience.js';
import { setDefaultResultOrder } from 'dns';
setDefaultResultOrder('ipv4first');

import path from 'path';
import fs from 'fs';
import crypto from 'crypto';
import express from 'express';
import cookieSession from 'cookie-session';
import { exportJWK, calculateJwkThumbprint } from 'jose';
import { fileURLToPath } from 'url';
import { registerApiUtil } from './routes/api-util.js';
import { registerAuth } from './routes/auth.js';
import { registerApiPlex } from './routes/api-plex.js';
import { registerWizard, refreshMasterTrackCache } from './routes/wizard.js';
import { syncLastfmTags } from './services/lastfm-tags.js';
import { registerPages } from './routes/pages.js';
import { registerPlayer } from './routes/api-player.js';
import {registerAcquisition} from './routes/api-acquisition.js';
import { registerApiMusic } from './routes/api-music.js';
import { registerPlaylistBackup } from './routes/api-playlist-backup.js';
import { registerWebhooks } from './routes/webhooks.js';
import { registerSettings } from './routes/settings.js';
import { initDb, getUserPreferences, getAllUserIds, listLidarrRequests, updateLidarrRequest, requeueFailedLidarrRequests, removeQueuedLidarrRequest, listUserPersonalPlaylists, listUserGeneratedPlaylists, purgeUserScopedMusicData } from './db.js';
import { createRecommendationService } from './services/recommendations.js';
import {
  createLidarrService,
  DEFAULT_LIDARR_AUTOMATION_SETTINGS,
  normalizeLidarrMetadataProfileId,
  normalizeLidarrNewArtistMonitoringMode,
  normalizeLidarrQualityProfileId,
} from './services/lidarr.js';
import { createPlaylistService } from './services/playlists.js';
import { warmPlaylistBuilderOptions } from './services/playlist-builder-options.js';
import { createJobService } from './services/jobs.js';
import { rebuildSmartPlaylist } from './routes/api-music.js';
import { runTautulliDailySync } from './services/tautulli-sync.js';
import { runPlexHistorySync } from './services/plex-history-sync.js';
import { runPlexRatingSync } from './services/plex-rating-sync.js';
import { runLastfmHistorySync } from './services/lastfm-sync.js';
import { runLastfmHistoryBackfill } from './services/lastfm-backfill.js';
import { startMusicAssistant, stopMusicAssistant } from './services/music-assistant/index.js';
import { createTrackEnrichmentService } from './services/track-enrichment.js';
import { createSpotifyService } from './services/spotify.js';
import { createYouTubeService } from './services/youtube.js';
import { createTidalService } from './services/tidal.js';
import { parseReleaseHighlights } from './release-highlights.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const installationOptions={dataDir:process.env.DATA_DIR||path.join(__dirname,'..','data'),configPath:process.env.CONFIG_PATH||path.join(__dirname,'..','config','config.json'),dbPath:process.env.DB_PATH||path.join(process.env.DATA_DIR||path.join(__dirname,'..','data'),'curatorr.db'),iconsDir:path.join(__dirname,'..','public','icons','custom'),appVersion:process.env.APP_VERSION||JSON.parse(fs.readFileSync(path.join(__dirname,'..','package.json'),'utf8')).version,initDb,prepareSchema:prepareInstallationSchema};
let installationBackupService;
const installationBackups=()=>installationBackupService||(installationBackupService=createInstallationBackup(installationOptions));
const installationControl=path.join(installationOptions.dataDir,'.installation-backups');
if(fs.existsSync(path.join(installationControl,'pending.json'))||fs.existsSync(path.join(installationControl,'journal.json')))await installationBackups().applyPending();
const installationGenerationFile=path.join(installationControl,'session-generation');
const installationGeneration=fs.existsSync(installationGenerationFile)?fs.readFileSync(installationGenerationFile,'utf8'):'initial';


export const app = express();

// ─── Environment ─────────────────────────────────────────────────────────────

const PORT = process.env.PORT || 7676;
const BASE_URL = process.env.BASE_URL || `http://localhost:${PORT}`;
const CLIENT_ID = process.env.PLEX_CLIENT_ID || getOrCreatePlexClientId();
const PRODUCT = process.env.PLEX_PRODUCT || 'Curatorr';
const PLATFORM = process.env.PLEX_PLATFORM || 'Web';
const DEVICE_NAME = process.env.PLEX_DEVICE_NAME || 'Curatorr';
const SESSION_SECRET = process.env.SESSION_SECRET
  || (() => {
    console.warn('[security] SESSION_SECRET not set — generating random secret. Sessions will reset on restart. Set SESSION_SECRET for persistent sessions.');
    return crypto.randomBytes(32).toString('hex');
  })();
const SESSION_COOKIE_NAME = process.env.SESSION_COOKIE_NAME || 'curatorr_session';
const LOCAL_AUTH_MIN_PASSWORD = Math.max(1, Math.min(128, parseInt(process.env.LOCAL_AUTH_MIN_PASSWORD, 10) || 12));
const TRUST_PROXY_ENABLED = parseEnvFlag(process.env.TRUST_PROXY, false);
const TRUST_PROXY_HOPS = resolveProxyHopCount(process.env.TRUST_PROXY_HOPS, 1);
const TRUST_PROXY_SETTING = TRUST_PROXY_ENABLED ? TRUST_PROXY_HOPS : false;
const EMBED_ALLOWED_ORIGINS = resolveAllowedEmbedOrigins(process.env.EMBED_ALLOWED_ORIGINS || '');
const URLENCODED_BODY_LIMIT = String(process.env.URLENCODED_BODY_LIMIT || '8mb').trim() || '8mb';
const JSON_BODY_LIMIT = String(process.env.JSON_BODY_LIMIT || '4mb').trim() || '4mb';
const CONFIG_PATH = process.env.CONFIG_PATH || path.join(__dirname, '..', 'config', 'config.json');
const APP_VERSION = process.env.APP_VERSION || loadPackageVersion();
const ASSET_VERSION_BASE = normalizeVersionTag(APP_VERSION || '') || String(APP_VERSION || 'dev');
const ASSET_VERSION = `${ASSET_VERSION_BASE}-${String(process.env.ASSET_BUILD_ID || Date.now().toString(36))}`;
const RELEASE_NOTES_BASE_URL = 'https://github.com/MickyGX/curatorr/releases/tag/';
const RELEASE_NOTES_DIR = path.join(__dirname, '..', 'docs', 'release', 'releases');
const RELEASE_HIGHLIGHT_SECTIONS = ['Added', 'Changed', 'Fixed', 'Summary', 'Upgrade Notes'];
const RELEASE_HIGHLIGHT_LIMIT = 6;
const ADMIN_USERS = parseCsv(process.env.ADMIN_USERS || '');
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, '..', 'data');
const DB_PATH = process.env.DB_PATH || path.join(DATA_DIR, 'curatorr.db');
const PUBLIC_DIR = path.join(__dirname, '..', 'public');
const ICONS_DIR = path.join(PUBLIC_DIR, 'icons');
const USER_AVATAR_DIR = path.join(ICONS_DIR, 'custom', 'avatars');
const USER_AVATAR_BASE = '/icons/custom/avatars';
const MAX_USER_AVATAR_BYTES = 2 * 1024 * 1024;
const USER_AVATAR_ALLOWED_MIME = new Set(['image/png', 'image/jpeg', 'image/webp']);
const HTTP_ACCESS_LOGS = parseEnvFlag(process.env.HTTP_ACCESS_LOGS, true);
const HTTP_ACCESS_LOGS_SKIP_STATIC = parseEnvFlag(process.env.HTTP_ACCESS_LOGS_SKIP_STATIC, true);
const WEBHOOK_SECRET_ENV = String(process.env.WEBHOOK_SECRET || '').trim();
const LOG_BUFFER = [];
const LOG_PATH = process.env.LOG_PATH || path.join(DATA_DIR, 'logs.json');
const VERSION_CACHE_TTL_MS = 10 * 60 * 1000;
let versionCache = { fetchedAt: 0, payload: null };

function resolveServerTimeZone() {
  const envTz = String(process.env.TZ || '').trim();
  try {
    const tz = String(Intl.DateTimeFormat().resolvedOptions().timeZone || '').trim();
    if (tz) return tz;
  } catch (_err) { /* ignore */ }
  return envTz || 'UTC';
}

const SERVER_TIME_ZONE = resolveServerTimeZone();

const DEFAULT_LOG_SETTINGS = { maxEntries: 500, maxDays: 30, visibleRows: 25 };

const ALLOWED_BRAND_THEMES = new Set(['custom', 'curatorr', 'launcharr', 'rocketship', 'pulsarr', 'plex', 'radarr', 'sonarr', 'lidarr', 'readarr']);
const DEFAULT_THEME_SETTINGS = {
  mode: '',
  brandTheme: 'curatorr',
  customColor: '#8b5cf6',
  sidebarInvert: false,
  squareCorners: false,
  bgMotion: true,
  carouselFreeScroll: false,
  hideScrollbars: false,
};

const DEFAULT_SMART_PLAYLIST_SETTINGS = {
  skipThresholdSeconds: 20,
  songSkipLimit: 3,
  artistSkipLimit: 3,
  syncIntervalMinutes: 30,
  artistSkipRank: 2,
  artistBelterRank: 8,
  maxTrackDurationMins: 10,
  appendUsernameToPlaylistTitles: true,
  enableDailyMix: true,
  enableCuratorr: true,
  dailyMix: {
    favoriteLimit: 12,
    suggestedLimit: 8,
    freshLimit: 10,
    maxTracks: 24,
    maxTracksPerArtist: 1,
    repeatCooldownDays: 5,
    featureProfile: 'none',
    camelotFocus: '',
    camelotMode: 'exact',
    useSonicOrdering: false,
    useLoudnessOrdering: false,
    loudnessLookahead: 4,
    maxLoudnessStepDb: 6,
    sonicSeedCount: 3,
    sonicExpansionLimit: 12,
    sonicMaxDistance: 0.35,
    sonicStrategy: 'balanced',
  },
  curatorr: {
    targetTracks: 48,
    discoveryRatio: 0.35,
    maxTracksPerArtist: 2,
    repeatCooldownDays: 14,
    featureProfile: 'none',
    camelotFocus: '',
    camelotMode: 'exact',
    useSonicOrdering: false,
    useLoudnessOrdering: false,
    loudnessLookahead: 4,
    maxLoudnessStepDb: 6,
    sonicSeedCount: 4,
    sonicExpansionLimit: 16,
    sonicMaxDistance: 0.35,
    sonicStrategy: 'balanced',
  },
  crescive: {
    favouriteArtistTrackPct: 0.80,
    favouriteGenreArtistPct: 0.80,
    favouriteGenreTrackPct:  0.20,
    otherGenreArtistPct:     0.20,
    otherGenreTrackPct:      0.20,
  },
  curative: {
    favouriteArtistTrackPct: 1.00,
    favouriteGenreArtistPct: 1.00,
    favouriteGenreTrackPct:  0.80,
    otherGenreArtistPct:     0.50,
    otherGenreTrackPct:      0.50,
  },
  additionRules: {
    belter:     { playedPct: 0.50, addCount: 15 },
    decent:     { playedPct: 0.80, addCount: 10 },
    halfDecent: { playedPct: 1.00, addCount:  5 },
  },
  subtractionRules: {
    skip: [
      { playedPct: 0.20, removeCount: 15 },
      { playedPct: 0.50, removeCount: 10 },
      { playedPct: 0.80, removeCount:  5 },
    ],
  },
};

const ROLE_ORDER = ['guest', 'user', 'power-user', 'co-admin', 'admin'];

// ─── Startup helpers ──────────────────────────────────────────────────────────

function parseEnvFlag(value, fallback = false) {
  const raw = String(value || '').trim().toLowerCase();
  if (raw === 'true' || raw === '1' || raw === 'yes') return true;
  if (raw === 'false' || raw === '0' || raw === 'no') return false;
  return fallback;
}

function resolveProxyHopCount(value, fallback = 1) {
  const n = Number(value);
  return Number.isFinite(n) && n > 0 ? Math.floor(n) : fallback;
}

function parseCsv(value) {
  return String(value || '').split(',').map((s) => s.trim()).filter(Boolean);
}

function normalizeHttpOrigin(value) {
  const raw = String(value || '').trim();
  if (!raw) return '';
  try {
    const url = new URL(raw);
    if (url.protocol !== 'http:' && url.protocol !== 'https:') return '';
    return url.origin;
  } catch (_err) {
    return '';
  }
}

function resolveAllowedEmbedOrigins(value) {
  const parts = String(value || '').split(/[\n,]/);
  return [...new Set(parts.map(normalizeHttpOrigin).filter(Boolean))];
}

function normalizeIdentityList(value) {
  const list = Array.isArray(value) ? value : String(value || '').split(/[\n,]/);
  return [...new Set(list.map((entry) => String(entry || '').trim()).filter(Boolean))];
}

function loadPackageVersion() {
  try {
    const raw = fs.readFileSync(path.join(__dirname, '..', 'package.json'), 'utf8');
    return JSON.parse(raw).version || '';
  } catch (err) { return ''; }
}

function normalizeVersionTag(value) {
  const raw = String(value || '').trim().replace(/^v/i, '');
  return raw ? `v${raw}` : '';
}

function isSecureEnv() {
  if (process.env.COOKIE_SECURE === 'true') return true;
  const proto = String(process.env.PROTOCOL || '').trim().toLowerCase();
  if (proto === 'https') return true;
  try { return new URL(BASE_URL).protocol === 'https:'; } catch (err) { return false; }
}

function getOrCreatePlexClientId() {
  // DATA_DIR may not exist yet at this point; use a temp dir
  const dir = process.env.DATA_DIR || path.join(__dirname, '..', 'data');
  try {
    if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });
    const p = path.join(dir, 'plex_client_id');
    if (fs.existsSync(p)) {
      const existing = fs.readFileSync(p, 'utf8').trim();
      if (existing) return existing;
    }
    const id = crypto.randomUUID();
    fs.writeFileSync(p, id);
    return id;
  } catch (err) { return crypto.randomUUID(); }
}

function slugifyId(value) {
  return String(value || '').toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 32);
}

function uniqueList(items) {
  return [...new Set((Array.isArray(items) ? items : []).filter(Boolean))];
}

function safeMessage(err) {
  if (!err) return 'Unknown error';
  const message = String(err.message || String(err) || '').trim();
  const cause = err && typeof err === 'object' ? err.cause : null;
  if (!cause || typeof cause !== 'object') return message || 'Unknown error';
  const parts = [message].filter(Boolean);
  if (cause.code) parts.push(`code=${cause.code}`);
  if (cause.address) parts.push(`address=${cause.address}`);
  if (cause.port) parts.push(`port=${cause.port}`);
  return parts.join(', ') || 'Unknown error';
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function buildAppApiUrl(baseUrl, suffixPath) {
  let normalized = String(baseUrl || '').trim().replace(/\/+$/, '');
  if (!normalized) return new URL('about:blank');
  if (!/^https?:\/\//i.test(normalized)) normalized = `http://${normalized}`;
  const suffix = String(suffixPath || '').replace(/^\/+/, '');
  return new URL(`${normalized}/${suffix}`);
}

function normalizeBasePath(value) {
  let raw = String(value || '').trim();
  if (!raw) return '';
  if (/^https?:\/\//i.test(raw)) {
    try { raw = String(new URL(raw).pathname || '').trim(); } catch (_) { raw = ''; }
  }
  if (!raw) return '';
  let p = raw.replace(/[#?].*$/, '').replace(/\/{2,}/g, '/').trim();
  if (!p) return '';
  if (!p.startsWith('/')) p = `/${p}`;
  p = p.replace(/\/+$/, '');
  return p === '/' ? '' : p;
}

function getCookieValue(header, name) {
  const source = String(header || '');
  const prefix = `${name}=`;
  for (const part of source.split(';')) {
    const trimmed = part.trim();
    if (trimmed.startsWith(prefix)) return decodeURIComponent(trimmed.slice(prefix.length));
  }
  return '';
}

function makeGlobalPlaylistId() {
  return 'gp_' + Date.now().toString(36) + Math.random().toString(36).slice(2, 7);
}

function normalizeBaseUrl(value, options = {}) {
  let raw = String(value || '').trim();
  if (!raw) return '';
  if (!/^https?:\/\//i.test(raw)) raw = `http://${raw}`;
  try {
    const parsed = new URL(raw);
    if (options.stripWeb) parsed.pathname = parsed.pathname.replace(/\/web\/?$/i, '');
    parsed.pathname = parsed.pathname.replace(/\/+$/, '');
    parsed.search = '';
    parsed.hash = '';
    return parsed.toString().replace(/\/$/, '');
  } catch (err) { return ''; }
}

function buildPlexAuthHeaders(token, extraHeaders = {}) {
  const normalizedToken = String(token || '').trim();
  return {
    ...(normalizedToken ? { 'X-Plex-Token': normalizedToken } : {}),
    ...extraHeaders,
  };
}

function resolvePublicBaseUrl(req) {
  try {
    const proto = String(req?.headers?.['x-forwarded-proto'] || '').split(',')[0].trim() || req?.protocol || 'http';
    const host = String(req?.headers?.['x-forwarded-host'] || '').split(',')[0].trim() || req?.get?.('host') || '';
    if (host) return `${proto}://${host}`;
  } catch (err) { /* ignore */ }
  return BASE_URL;
}

function getWebhookSharedSecret(config = loadConfig()) {
  if (WEBHOOK_SECRET_ENV) return WEBHOOK_SECRET_ENV;
  return String(config?.webhooks?.sharedSecret || '').trim();
}

function getConfiguredWebhookBaseUrl(config = loadConfig()) {
  const explicit = normalizeBaseUrl(String(config?.tautulli?.curatorrUrl || '').trim());
  if (explicit) return explicit;
  const remote = normalizeBaseUrl(String(config?.general?.remoteUrl || '').trim());
  if (remote) return remote;
  const local = normalizeBaseUrl(String(config?.general?.localUrl || '').trim());
  if (local) return local;
  return normalizeBaseUrl(BASE_URL) || BASE_URL;
}

function buildConfiguredWebhookUrl(config, webhookPath) {
  const url = buildAppApiUrl(getConfiguredWebhookBaseUrl(config), webhookPath);
  const secret = getWebhookSharedSecret(config);
  if (secret) url.searchParams.set('key', secret);
  return url.toString();
}

// ─── Version ──────────────────────────────────────────────────────────────────

function buildReleaseNotesUrl(version) {
  const tag = normalizeVersionTag(version);
  return tag ? `${RELEASE_NOTES_BASE_URL}${encodeURIComponent(tag)}` : '';
}

function loadReleaseHighlights(versionTag, options = {}) {
  const normalized = normalizeVersionTag(versionTag);
  if (!normalized) return [];
  const maxItemsRaw = Number(options.maxItems);
  const maxItems = Number.isFinite(maxItemsRaw) ? Math.max(1, Math.min(20, maxItemsRaw)) : RELEASE_HIGHLIGHT_LIMIT;
  const releaseFilePath = path.join(RELEASE_NOTES_DIR, `${normalized}.md`);
  if (!fs.existsSync(releaseFilePath)) return [];
  try {
    const raw = fs.readFileSync(releaseFilePath, 'utf8');
    return parseReleaseHighlights(raw, { sections: RELEASE_HIGHLIGHT_SECTIONS, maxItems });
  } catch (err) {
    return [];
  }
}

function parseSemver(value) {
  const raw = String(value || '').trim().replace(/^v/i, '');
  const match = raw.match(/^(\d+)\.(\d+)\.(\d+)$/);
  if (!match) return null;
  return {
    major: Number(match[1]),
    minor: Number(match[2]),
    patch: Number(match[3]),
  };
}

function compareSemver(a, b) {
  if (a.major !== b.major) return a.major - b.major;
  if (a.minor !== b.minor) return a.minor - b.minor;
  return a.patch - b.patch;
}

function loadSettingsReleases(options = {}) {
  const limitRaw = Number(options.limit);
  const limit = Number.isFinite(limitRaw)
    ? Math.max(1, Math.min(30, Math.floor(limitRaw)))
    : 12;
  const currentVersion = normalizeVersionTag(options.currentVersion || '');
  let filenames = [];
  try {
    filenames = fs.readdirSync(RELEASE_NOTES_DIR);
  } catch (err) {
    return [];
  }
  return filenames
    .filter((filename) => /^v\d+\.\d+\.\d+\.md$/i.test(String(filename || '').trim()))
    .map((filename) => {
      const tag = normalizeVersionTag(String(filename || '').replace(/\.md$/i, ''));
      const semver = parseSemver(tag);
      if (!semver) return null;
      const fullPath = path.join(RELEASE_NOTES_DIR, filename);
      let publishedAt = '';
      try {
        const stats = fs.statSync(fullPath);
        publishedAt = stats?.mtime ? stats.mtime.toISOString() : '';
      } catch (err) {
        publishedAt = '';
      }
      const highlights = loadReleaseHighlights(tag, { maxItems: 3 });
      const primaryHighlight = String(highlights[0] || '').trim();
      const summary = primaryHighlight
        ? primaryHighlight.replace(/^[A-Za-z][A-Za-z\s]+:\s*/, '').trim()
        : 'Release notes are available.';
      return {
        tag,
        semver,
        publishedAt,
        releaseNotesUrl: buildReleaseNotesUrl(tag),
        summary,
        highlights,
      };
    })
    .filter(Boolean)
    .sort((left, right) => compareSemver(right.semver, left.semver))
    .slice(0, limit)
    .map((entry, index) => ({
      tag: entry.tag,
      publishedAt: entry.publishedAt,
      releaseNotesUrl: entry.releaseNotesUrl,
      summary: entry.summary,
      highlights: entry.highlights,
      isLatest: index === 0,
      isCurrent: Boolean(currentVersion && entry.tag === currentVersion),
    }));
}

async function fetchLatestDockerTag() {
  const res = await fetch('https://registry.hub.docker.com/v2/repositories/mickygx/curatorr/tags?page_size=50', {
    method: 'GET',
    headers: { Accept: 'application/json' },
    signal: AbortSignal.timeout(8000),
  });
  if (!res.ok) {
    const text = await res.text();
    throw new Error(`Docker Hub tag lookup failed (${res.status}): ${text.slice(0, 180)}`);
  }
  const payload = await res.json();
  const tags = Array.isArray(payload?.results) ? payload.results : [];
  const parsed = tags
    .map((tag) => {
      const name = String(tag?.name || '').trim();
      const semver = parseSemver(name);
      if (!semver) return null;
      return { name: normalizeVersionTag(name), semver };
    })
    .filter(Boolean);
  if (!parsed.length) return '';
  parsed.sort((a, b) => compareSemver(b.semver, a.semver));
  return parsed[0].name;
}

// ─── Logging ─────────────────────────────────────────────────────────────────

function applyLogRetention(entries, settings) {
  const maxEntries = settings?.maxEntries || DEFAULT_LOG_SETTINGS.maxEntries;
  const maxDays = settings?.maxDays || DEFAULT_LOG_SETTINGS.maxDays;
  const cutoff = Number.isFinite(maxDays) && maxDays > 0 ? Date.now() - (maxDays * 24 * 60 * 60 * 1000) : null;
  const filtered = Array.isArray(entries)
    ? entries.filter((e) => {
        if (!cutoff) return true;
        const ts = e?.ts ? Date.parse(e.ts) : NaN;
        return Number.isFinite(ts) ? ts >= cutoff : true;
      })
    : [];
  if (!Number.isFinite(maxEntries) || maxEntries <= 0) return filtered;
  return filtered.length <= maxEntries ? filtered : filtered.slice(filtered.length - maxEntries);
}

let _persistLogTimer = null;
function persistLogsToDisk(_settings) {
  // Debounce: coalesce rapid bursts of log entries into a single disk write (max once per second).
  // Without this, every pushLog() call triggers a synchronous 239KB write — during startup with
  // jobs firing immediately, dozens of writes per second block the event loop for 30+ seconds.
  if (_persistLogTimer) return;
  _persistLogTimer = setTimeout(() => {
    _persistLogTimer = null;
    try {
      const settings = resolveLogSettings(loadConfig());
      if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
      const pruned = applyLogRetention(LOG_BUFFER, settings);
      const tmpPath = LOG_PATH + '.tmp';
      fs.writeFileSync(tmpPath, JSON.stringify({ items: pruned }, null, 2));
      fs.renameSync(tmpPath, LOG_PATH);
    } catch (err) { /* avoid crash on disk errors */ }
  }, 1000).unref();
}

function loadLogsFromDisk(settings) {
  try {
    if (!fs.existsSync(LOG_PATH)) return;
    const parsed = JSON.parse(fs.readFileSync(LOG_PATH, 'utf8'));
    const items = Array.isArray(parsed?.items) ? parsed.items : [];
    const pruned = applyLogRetention(items, settings);
    LOG_BUFFER.splice(0, LOG_BUFFER.length, ...pruned);
  } catch (err) { /* ignore invalid log file */ }
}

function resolveLogSettings(config) {
  const raw = config?.logs && typeof config.logs === 'object' ? config.logs : {};
  const maxEntries = Number(raw.maxEntries);
  const maxDays = Number(raw.maxDays);
  const visibleRows = Number(raw.visibleRows);
  return {
    maxEntries: Number.isFinite(maxEntries) && maxEntries > 0 ? Math.floor(maxEntries) : DEFAULT_LOG_SETTINGS.maxEntries,
    maxDays: Number.isFinite(maxDays) && maxDays > 0 ? Math.floor(maxDays) : DEFAULT_LOG_SETTINGS.maxDays,
    visibleRows: Number.isFinite(visibleRows) && visibleRows > 0 ? Math.floor(visibleRows) : DEFAULT_LOG_SETTINGS.visibleRows,
  };
}

function pushLog(entry) {
  const settings = resolveLogSettings(loadConfig());
  const safeEntry = {
    ts: new Date().toISOString(),
    level: entry?.level || 'info',
    app: entry?.app || 'system',
    action: entry?.action || 'event',
    message: entry?.message || '',
    meta: entry?.meta || null,
  };
  LOG_BUFFER.push(safeEntry);
  const pruned = applyLogRetention(LOG_BUFFER, settings);
  if (pruned.length !== LOG_BUFFER.length) LOG_BUFFER.splice(0, LOG_BUFFER.length, ...pruned);
  persistLogsToDisk(settings);
  // Mirror errors to stdout so they surface in container logs (docker logs / Portainer),
  // not only the in-app Settings → Logs view that users often overlook.
  if (safeEntry.level === 'error') {
    console.error(`[${safeEntry.app}] ${safeEntry.action}: ${safeEntry.message}`);
  }
}

// ─── HTTP access log ──────────────────────────────────────────────────────────

function httpAccessLogMiddleware(req, res, next) {
  if (!HTTP_ACCESS_LOGS) return next();
  const start = Date.now();
  res.on('finish', () => {
    if (HTTP_ACCESS_LOGS_SKIP_STATIC) {
      if (/\.(css|js|png|svg|ico|webp|jpg|jpeg|woff2?|ttf|map)$/i.test(req.path || '')) return;
    }
    console.log(`[http] ${req.method} ${req.path} ${res.statusCode} ${Date.now() - start}ms`);
  });
  next();
}

// ─── Request body size guard ──────────────────────────────────────────────────

function createRequestBodySizeGuard(maxBytes) {
  return (req, res, next) => {
    let bytes = 0;
    req.on('data', (chunk) => {
      bytes += chunk.length;
      if (bytes > maxBytes) { res.status(413).send('Request too large.'); req.destroy(); }
    });
    next();
  };
}

// ─── CSRF ─────────────────────────────────────────────────────────────────────

const CSRF_SAFE_METHODS = new Set(['GET', 'HEAD', 'OPTIONS']);
// Webhooks come from media servers, not browsers, and each one checks the
// shared webhook key itself, so they are exempt from the session CSRF check.
const CSRF_EXEMPT_PATHS = new Set([
  '/webhook/tautulli',
  '/webhook/plex',
  '/webhook/jellyfin',
  '/webhook/emby',
  '/healthz',
  '/api/plex/pin',
]);

function csrfProtectionMiddleware(req, res, next) {
  if (CSRF_SAFE_METHODS.has(req.method)) return next();
  if (CSRF_EXEMPT_PATHS.has(req.path)) return next();
  const sessionToken = req.session?.csrfToken;
  const rawCsrf = req.body?._csrf;
  const headerToken = req.headers?.['x-csrf-token'] || (Array.isArray(rawCsrf) ? rawCsrf[0] : rawCsrf);
  if (!sessionToken || !headerToken || sessionToken !== headerToken) {
    return res.status(403).json({ error: 'Invalid CSRF token.' });
  }
  return next();
}

// ─── Config ───────────────────────────────────────────────────────────────────

const DEFAULT_JOBS_CONFIG = {
  masterTrackRefresh:  { intervalMinutes: 360,   enabled: true },
  smartPlaylistSync:   { intervalMinutes: 30,    enabled: true },
  lidarrReviewArtists: { intervalMinutes: 30,    enabled: true },
  lidarrProcessQueue:  { intervalMinutes: 20,    enabled: true },
  trackEnrichmentSync: { intervalMinutes: 360,   enabled: true },
  trackPlexLoudnessSync: { intervalMinutes: 180, enabled: true },
  trackFeatureImportSync: { intervalMinutes: 360, enabled: false },
  trackAnalysisPipeline: { intervalMinutes: 1440, enabled: false },
  tautulliDailySync:   { intervalMinutes: 1440,  enabled: true },
  plexHistorySync:     { intervalMinutes: 360,   enabled: true },
  plexRatingSync:      { intervalMinutes: 360,   enabled: true },
  lidarrRetryFailed:   { intervalMinutes: 1440,  enabled: true },
  lastfmTagSync:       { intervalMinutes: 10080, enabled: true },
  lastfmHistorySync:   { intervalMinutes: 60,    enabled: false },
  playlistWatchFolder: { intervalMinutes: 15,    enabled: true },
};

const DEFAULT_CONFIG = {
  wizard: { completed: false },
  webhooks: { sharedSecret: '' },
  plex: { url: '', token: '', machineId: '', libraries: [] },
  tautulli: { url: '', localUrl: '', remoteUrl: '', apiKey: '', enableHistoryRepair: false },
  lidarr: { url: '', localUrl: '', remoteUrl: '', apiKey: '', ...DEFAULT_LIDARR_AUTOMATION_SETTINGS },
  smartPlaylist: { ...DEFAULT_SMART_PLAYLIST_SETTINGS },
  discovery: { lastfmApiKey: '', region: 'united states', listenbrainzFallback: true, showTrendingArtists: true, showTrendingTracks: true, showSimilarArtists: true },
  filters: { mustIncludeArtists: [], neverIncludeArtists: [] },
  analysis: {
    featuresImportPath: '/app/data/track-features.json',
    analyzerResultsPath: '/app/data/track-features.results.json',
    analyzerMode: 'sidecar',
    analyzerCommand: '',
    analyzerWorkingDir: '',
    analyzerPythonBin: 'python3',
    analyzerSidecarUrl: 'http://127.0.0.1:8765',
    analyzerInputFormat: 'auto',
    analyzerOverwriteExisting: false,
    analyzerChunkSize: 100,
    analyzerChunkDelayMs: 0,
    analyzerTrackDelayMs: 0,
  },
  general: { serverName: 'Curatorr', remoteUrl: '', localUrl: '', basePath: '', playbackSource: 'plex', restrictGuests: false },
  users: [],
  theme: {},
  logs: { ...DEFAULT_LOG_SETTINGS },
  jobs: { ...DEFAULT_JOBS_CONFIG },
  globalPlaylists: [],
  playlistWatchFolder: { enabled: false, path: '', ownerUserId: '', audience: 'personal', removeMissing: false },
};

// config.json is read on nearly every request, so the raw text is cached and
// only re-read when the file changes (saveConfig renames a new file into
// place, so the inode changes on every save). Each call still parses a fresh
// object, because callers modify what they get back before saving it.
let configTextCache = { key: '', text: '' };
// The last config that parsed. If config.json becomes unreadable (a bad hand
// edit, a damaged disk), Curatorr keeps running on this instead of silently
// falling back to defaults, which the next save would then write to disk.
let lastGoodConfigText = '';
let lastConfigErrorKey = '';

function configFileKey(stat) {
  return `${stat.ino}:${stat.mtimeMs}:${stat.size}`;
}

function readConfigTextCached() {
  const stat = fs.statSync(CONFIG_PATH);
  const key = configFileKey(stat);
  if (configTextCache.key !== key) {
    configTextCache = { key, text: fs.readFileSync(CONFIG_PATH, 'utf8') };
  }
  return configTextCache;
}

function loadConfig() {
  if (!fs.existsSync(CONFIG_PATH)) {
    const dir = path.dirname(CONFIG_PATH);
    if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });
    fs.writeFileSync(CONFIG_PATH, JSON.stringify(DEFAULT_CONFIG, null, 2));
    return { ...DEFAULT_CONFIG };
  }
  let cached = null;
  try {
    cached = readConfigTextCached();
    const parsed = JSON.parse(cached.text);
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) throw new Error('config is not a JSON object');
    lastGoodConfigText = cached.text;
    return { ...DEFAULT_CONFIG, ...parsed };
  } catch (err) {
    const errorKey = cached?.key || String(err?.message || err);
    if (lastConfigErrorKey !== errorKey) {
      lastConfigErrorKey = errorKey;
      console.error(`[config] Could not read ${CONFIG_PATH}: ${err?.message || err}. ${lastGoodConfigText
        ? 'Using the last configuration that loaded successfully.'
        : 'Using default settings until it is fixed.'} The file will be backed up before Curatorr next saves settings.`);
    }
    if (lastGoodConfigText) return { ...DEFAULT_CONFIG, ...JSON.parse(lastGoodConfigText) };
    return { ...DEFAULT_CONFIG };
  }
}

// If the file on disk does not parse, keep a copy before replacing it so a
// broken hand edit can be recovered rather than overwritten.
function backupUnreadableConfig() {
  let text = '';
  try {
    text = fs.readFileSync(CONFIG_PATH, 'utf8');
  } catch {
    return;
  }
  try {
    JSON.parse(text);
    return;
  } catch {
    const backupPath = `${CONFIG_PATH}.unreadable-${new Date().toISOString().replace(/[:.]/g, '-')}`;
    try {
      fs.copyFileSync(CONFIG_PATH, backupPath);
      fs.chmodSync(backupPath, 0o600);
      console.error(`[config] ${CONFIG_PATH} could not be parsed. Saved a copy to ${backupPath} before writing new settings.`);
    } catch (copyErr) {
      console.error(`[config] Could not back up unreadable config before saving: ${copyErr?.message || copyErr}`);
    }
  }
}

function saveConfig(config) {
  const dir = path.dirname(CONFIG_PATH);
  if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });
  if (fs.existsSync(CONFIG_PATH)) backupUnreadableConfig();
  const tmpPath = CONFIG_PATH + '.tmp';
  const text = JSON.stringify(config, null, 2);
  // config.json holds server tokens, API keys and password hashes.
  fs.writeFileSync(tmpPath, text, { mode: 0o600 });
  fs.renameSync(tmpPath, CONFIG_PATH);
  configTextCache = { key: '', text: '' };
  lastGoodConfigText = text;
  lastConfigErrorKey = '';
}

function ensureWebhookSharedSecret() {
  if (WEBHOOK_SECRET_ENV) return WEBHOOK_SECRET_ENV;
  const config = loadConfig();
  const existing = String(config?.webhooks?.sharedSecret || '').trim();
  if (existing) return existing;
  const sharedSecret = crypto.randomBytes(24).toString('hex');
  saveConfig({
    ...config,
    webhooks: {
      ...(config?.webhooks && typeof config.webhooks === 'object' ? config.webhooks : {}),
      sharedSecret,
    },
  });
  console.warn('[security] Generated a webhook secret. Reconfigure Plex/Tautulli webhook URLs if this is an existing deployment.');
  return sharedSecret;
}

// ─── User management (local) ─────────────────────────────────────────────────

function normalizeUserKey(value) {
  return String(value || '').trim().toLowerCase();
}

function normalizeLocalRole(value, fallback = 'user') {
  const role = String(value || '').trim().toLowerCase();
  if (['admin', 'co-admin', 'power-user', 'user', 'guest', 'disabled'].includes(role)) return role;
  const fb = String(fallback || '').trim().toLowerCase();
  return ['admin', 'co-admin', 'power-user', 'user', 'guest', 'disabled'].includes(fb) ? fb : 'user';
}

function normalizeStoredAvatarPath(value) {
  const avatar = String(value || '').trim();
  if (!avatar) return '';
  if (avatar.startsWith('/icons/') || avatar.startsWith('http://') || avatar.startsWith('https://')) return avatar;
  return '';
}

function resolveLocalAvatarFallback(user) {
  const isSetup = Boolean(user?.isSetupAdmin || user?.setupAccount === true || String(user?.createdBy || '').toLowerCase() === 'setup');
  return isSetup ? '/icons/role.svg' : '/icons/user-profile.svg';
}

function resolveSetupAdminUserKey(users) {
  if (!Array.isArray(users) || !users.length) return '';
  const explicit = users.find((u) => u?.setupAccount === true || u?.createdBy === 'setup');
  if (explicit) return normalizeUserKey(explicit.username || explicit.email || '');
  const admins = users.filter((u) => u?.role === 'admin');
  if (!admins.length) return '';
  const sorted = admins.slice().sort((a, b) => {
    const aT = Date.parse(String(a?.createdAt || ''));
    const bT = Date.parse(String(b?.createdAt || ''));
    const sA = Number.isNaN(aT) ? Number.MAX_SAFE_INTEGER : aT;
    const sB = Number.isNaN(bT) ? Number.MAX_SAFE_INTEGER : bT;
    return sA !== sB ? sA - sB : String(a?.username || '').localeCompare(String(b?.username || ''));
  });
  return normalizeUserKey(sorted[0]?.username || sorted[0]?.email || '');
}

function normalizeLocalUsers(items) {
  if (!Array.isArray(items)) return [];
  const normalized = items.map((entry) => {
    if (!entry || typeof entry !== 'object') return null;
    const username = String(entry.username || '').trim();
    const passwordHash = String(entry.passwordHash || '').trim();
    const salt = String(entry.salt || '').trim();
    if (!username || !passwordHash || !salt) return null;
    const createdBy = String(entry.createdBy || '').toLowerCase() === 'setup' ? 'setup' : 'system';
    return {
      username, email: String(entry.email || '').trim(),
      role: normalizeLocalRole(entry.role, 'admin'),
      passwordHash, salt,
      avatar: normalizeStoredAvatarPath(entry.avatar || ''),
      createdBy, setupAccount: entry.setupAccount === true || createdBy === 'setup',
      systemCreated: entry.systemCreated !== false,
      createdAt: entry.createdAt ? String(entry.createdAt) : new Date().toISOString(),
    };
  }).filter(Boolean);

  const setupAdminKey = resolveSetupAdminUserKey(normalized);
  return normalized.map((entry) => {
    const isSetupAdmin = Boolean(setupAdminKey && normalizeUserKey(entry.username) === setupAdminKey);
    return { ...entry, isSetupAdmin, avatarFallback: resolveLocalAvatarFallback({ ...entry, isSetupAdmin }) };
  });
}

function resolveLocalUsers(config) { return normalizeLocalUsers(config?.users); }

function resolveSetupAdminUser(config) {
  return resolveLocalUsers(config).find((user) => user?.isSetupAdmin) || null;
}

function resolveSetupAdminIdentityList(config) {
  const setupAdmin = resolveSetupAdminUser(config);
  if (!setupAdmin) return [];
  return normalizeIdentityList([setupAdmin.username, setupAdmin.email]);
}

function isSetupAdminUser(config, userOrId) {
  const setupIds = new Set(resolveSetupAdminIdentityList(config).map((entry) => entry.toLowerCase()));
  if (!setupIds.size) return false;

  if (typeof userOrId === 'string') {
    const value = String(userOrId || '').trim().toLowerCase();
    return Boolean(value) && setupIds.has(value);
  }

  const user = userOrId && typeof userOrId === 'object' ? userOrId : {};
  const source = String(user?.source || '').trim().toLowerCase();
  if (source === 'local' && (
    user?.isSetupAdmin === true
    || user?.setupAccount === true
    || String(user?.createdBy || '').trim().toLowerCase() === 'setup'
  )) {
    return true;
  }

  return normalizeIdentityList([user?.username, user?.email])
    .map((entry) => entry.toLowerCase())
    .some((entry) => setupIds.has(entry));
}

function cleanupSetupAdminMusicState(db) {
  const config = loadConfig();
  const setupAdminIds = resolveSetupAdminIdentityList(config);
  if (!setupAdminIds.length) {
    return {
      dbCleanup: { userIds: [], tableCounts: {}, totalChanges: 0 },
      removedTokenAliases: [],
      removedPlexLoginAliases: [],
    };
  }

  const envFlag = String(process.env.CURATORR_ENABLE_SETUP_ADMIN_MUSIC_CLEANUP || '').trim().toLowerCase();
  const configFlag = config?.maintenance?.enableSetupAdminMusicCleanup === true;
  const enabled = configFlag || ['1', 'true', 'yes', 'on'].includes(envFlag);
  if (!enabled) {
    return {
      dbCleanup: { userIds: setupAdminIds, tableCounts: {}, totalChanges: 0 },
      removedTokenAliases: [],
      removedPlexLoginAliases: [],
      skipped: true,
      skipReason: 'setup-admin cleanup is disabled by default because legacy user ids can collide with real media-server users',
    };
  }

  const dbCleanup = purgeUserScopedMusicData(db, setupAdminIds);
  const loweredIds = new Set(setupAdminIds.map((entry) => entry.toLowerCase()));
  const sourceTokenMap = config?.plex?.userServerTokens && typeof config.plex.userServerTokens === 'object'
    ? config.plex.userServerTokens
    : {};
  const nextTokenMap = {};
  const removedTokenAliases = [];
  for (const [key, value] of Object.entries(sourceTokenMap)) {
    if (loweredIds.has(String(key || '').trim().toLowerCase())) {
      removedTokenAliases.push(String(key || '').trim());
      continue;
    }
    nextTokenMap[key] = value;
  }

  const loginStore = resolveUserLogins(config);
  const nextPlexLogins = {};
  const removedPlexLoginAliases = [];
  for (const [key, value] of Object.entries(loginStore.plex || {})) {
    if (loweredIds.has(String(key || '').trim().toLowerCase())) {
      removedPlexLoginAliases.push(String(key || '').trim());
      continue;
    }
    nextPlexLogins[key] = value;
  }

  if (removedTokenAliases.length || removedPlexLoginAliases.length) {
    saveConfig({
      ...config,
      plex: {
        ...(config?.plex && typeof config.plex === 'object' ? config.plex : {}),
        userServerTokens: nextTokenMap,
      },
      userLogins: {
        ...loginStore,
        plex: nextPlexLogins,
      },
    });
  }

  return {
    dbCleanup,
    removedTokenAliases,
    removedPlexLoginAliases,
  };
}

function serializeLocalUsers(users) {
  if (!Array.isArray(users)) return [];
  return users.map((entry) => {
    if (!entry || typeof entry !== 'object') return null;
    const username = String(entry.username || '').trim();
    const passwordHash = String(entry.passwordHash || '').trim();
    const salt = String(entry.salt || '').trim();
    if (!username || !passwordHash || !salt) return null;
    return {
      username, email: String(entry.email || '').trim(),
      role: normalizeLocalRole(entry.role, 'user'),
      passwordHash, salt,
      avatar: normalizeStoredAvatarPath(entry.avatar || ''),
      createdBy: String(entry.createdBy || '').toLowerCase() === 'setup' ? 'setup' : 'system',
      setupAccount: entry.setupAccount === true,
      systemCreated: entry.systemCreated !== false,
      createdAt: entry.createdAt ? String(entry.createdAt) : new Date().toISOString(),
    };
  }).filter(Boolean);
}

function hasLocalAdmin(config) { return resolveLocalUsers(config).some((u) => u.role === 'admin'); }

function roleRank(role) {
  const key = normalizeLocalRole(role, 'guest');
  const index = ROLE_ORDER.indexOf(key);
  return index >= 0 ? index : 0;
}

function findLocalUserIndex(users, identity = {}) {
  const un = normalizeUserKey(identity.username || '');
  const em = normalizeUserKey(identity.email || '');
  if (!Array.isArray(users) || !users.length) return -1;
  return users.findIndex((entry) => {
    const eu = normalizeUserKey(entry?.username || '');
    const ee = normalizeUserKey(entry?.email || '');
    return (un && eu === un) || (em && ee && ee === em);
  });
}

function isValidEmail(value) { return String(value || '').trim().includes('@'); }

// ─── Password ─────────────────────────────────────────────────────────────────

function hashPassword(password, salt) {
  return crypto.scryptSync(String(password || ''), salt, 64).toString('hex');
}

function verifyPassword(password, user) {
  if (!user?.passwordHash || !user?.salt) return false;
  try {
    return crypto.timingSafeEqual(
      Buffer.from(hashPassword(password, user.salt), 'hex'),
      Buffer.from(user.passwordHash, 'hex'),
    );
  } catch (err) { return false; }
}

function validateLocalPasswordStrength(password) {
  const pw = String(password || '');
  if (pw.length < LOCAL_AUTH_MIN_PASSWORD) return `Password must be at least ${LOCAL_AUTH_MIN_PASSWORD} characters.`;
  if (!/[A-Z]/.test(pw)) return 'Password must contain at least one uppercase letter.';
  if (!/[a-z]/.test(pw)) return 'Password must contain at least one lowercase letter.';
  if (!/[0-9]/.test(pw)) return 'Password must contain at least one number.';
  return null;
}

// ─── Session helpers ──────────────────────────────────────────────────────────

function setSessionUser(req, user, source = 'local') {
  const src = String(source || '').trim().toLowerCase() || 'local';
  req.session.user = {
    username: user.username,
    email: user.email || '',
    avatar: normalizeStoredAvatarPath(user?.avatar || ''),
    avatarFallback: src === 'local' ? resolveLocalAvatarFallback(user) : '/icons/user-profile.svg',
    role: user.role || 'admin',
    source: src,
    setupAccount: user?.setupAccount === true,
    isSetupAdmin: user?.isSetupAdmin === true || user?.setupAccount === true || String(user?.createdBy || '').toLowerCase() === 'setup',
  };
  req.session.viewRole = null;
  req.session.previewUserId = null;
}

function getActualRole(req) {
  return String(req.session?.user?.role || '').trim().toLowerCase() || 'guest';
}

function getEffectiveRole(req) {
  const viewRole = String(req.session?.viewRole || '').trim().toLowerCase();
  const actualRole = getActualRole(req);
  return (actualRole === 'admin' && viewRole) ? viewRole : actualRole;
}

function resolveRoleSwitchRedirectPath(req, _targetRole, _opts) {
  const referer = String(req.headers?.referer || '').trim();
  if (referer) {
    try {
      const url = new URL(referer);
      if (url.pathname.startsWith('/')) return url.pathname + url.search;
    } catch (err) { /* ignore */ }
  }
  return '/dashboard';
}

function isLocalAdminDataViewer(req) {
  const user = req.session?.user;
  const source = String(user?.source || '').trim().toLowerCase();
  return getActualRole(req) === 'admin' && source === 'local';
}

function getPreviewUserId(req) {
  if (!isLocalAdminDataViewer(req)) return '';
  return String(req.session?.previewUserId || '').trim();
}

function setPreviewUserId(req, userId) {
  if (!req.session || typeof req.session !== 'object') return '';
  if (!isLocalAdminDataViewer(req)) {
    req.session.previewUserId = null;
    return '';
  }
  const nextUserId = String(userId || '').trim();
  req.session.previewUserId = nextUserId || null;
  return nextUserId;
}

// ─── User login tracking ──────────────────────────────────────────────────────

function resolveUserLogins(config) {
  const raw = config?.userLogins && typeof config.userLogins === 'object' ? config.userLogins : {};
  return {
    plex: (typeof raw.plex === 'object' ? raw.plex : {}),
    curatorr: (typeof raw.curatorr === 'object' ? raw.curatorr : {}),
  };
}

function updateUserLogins(config, { identifier, plex, curatorr: appLogin }) {
  const key = normalizeUserKey(identifier);
  if (!key) return config;
  const store = resolveUserLogins(config);
  const now = new Date().toISOString();
  const next = { plex: { ...store.plex }, curatorr: { ...store.curatorr } };
  if (plex) next.plex[key] = now;
  if (appLogin) next.curatorr[key] = now;
  return { ...config, userLogins: next };
}

// ─── Plex admins ──────────────────────────────────────────────────────────────

function loadAdmins() {
  if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
  const p = path.join(DATA_DIR, 'admins.json');
  if (fs.existsSync(p)) {
    try {
      const data = JSON.parse(fs.readFileSync(p, 'utf8'));
      if (Array.isArray(data.admins)) return data.admins;
    } catch (err) { return []; }
  }
  if (ADMIN_USERS.length) { saveAdmins(ADMIN_USERS); return ADMIN_USERS; }
  return [];
}

function saveAdmins(admins) {
  if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
  fs.writeFileSync(path.join(DATA_DIR, 'admins.json'), JSON.stringify({ admins }, null, 2));
}

function loadCoAdmins() {
  if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
  const p = path.join(DATA_DIR, 'coadmins.json');
  if (fs.existsSync(p)) {
    try {
      const data = JSON.parse(fs.readFileSync(p, 'utf8'));
      if (Array.isArray(data.coAdmins)) return data.coAdmins;
    } catch (err) { return []; }
  }
  return [];
}

function saveCoAdmins(coAdmins) {
  if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
  fs.writeFileSync(path.join(DATA_DIR, 'coadmins.json'), JSON.stringify({ coAdmins }, null, 2));
}

function loadPowerUsers() {
  if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
  const p = path.join(DATA_DIR, 'powerusers.json');
  if (fs.existsSync(p)) {
    try {
      const data = JSON.parse(fs.readFileSync(p, 'utf8'));
      if (Array.isArray(data.powerUsers)) return data.powerUsers;
    } catch (err) { return []; }
  }
  return [];
}

function savePowerUsers(powerUsers) {
  if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
  fs.writeFileSync(path.join(DATA_DIR, 'powerusers.json'), JSON.stringify({ powerUsers }, null, 2));
}

function loadGuestUsers() {
  if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
  const p = path.join(DATA_DIR, 'guestusers.json');
  if (fs.existsSync(p)) {
    try {
      const data = JSON.parse(fs.readFileSync(p, 'utf8'));
      if (Array.isArray(data.guests)) return data.guests;
    } catch (err) { return []; }
  }
  return [];
}

function saveGuestUsers(guests) {
  if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
  fs.writeFileSync(path.join(DATA_DIR, 'guestusers.json'), JSON.stringify({ guests }, null, 2));
}

function loadDisabledUsers() {
  if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
  const p = path.join(DATA_DIR, 'disabledusers.json');
  if (fs.existsSync(p)) {
    try {
      const data = JSON.parse(fs.readFileSync(p, 'utf8'));
      if (Array.isArray(data.disabledUsers)) return data.disabledUsers;
    } catch (err) { return []; }
  }
  return [];
}

function saveDisabledUsers(disabledUsers) {
  if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
  fs.writeFileSync(path.join(DATA_DIR, 'disabledusers.json'), JSON.stringify({ disabledUsers }, null, 2));
}

function matchesAdminList(list, identifiers) {
  const normalized = list.map((v) => v.toLowerCase());
  return identifiers.some((v) => normalized.includes(String(v || '').toLowerCase()));
}

function resolveRole(plexUser) {
  const ids = [plexUser.username, plexUser.email, plexUser.title].filter(Boolean);
  if (matchesAdminList(loadDisabledUsers(), ids)) return 'disabled';
  if (matchesAdminList(loadAdmins(), ids)) return 'admin';
  if (matchesAdminList(loadCoAdmins(), ids)) return 'co-admin';
  if (matchesAdminList(loadPowerUsers(), ids)) return 'power-user';
  if (matchesAdminList(loadGuestUsers(), ids)) return 'guest';
  // Auto-promote if they match config.plex.adminUser — handles the case where the
  // server owner isn't in admins.json because plex.tv/api/users never returns the owner account.
  const configuredAdmin = String(loadConfig()?.plex?.adminUser || '').trim();
  if (configuredAdmin && matchesAdminList([configuredAdmin], ids)) {
    const admins = loadAdmins();
    if (!matchesAdminList(admins, ids)) saveAdmins([configuredAdmin, ...admins]);
    return 'admin';
  }
  if (!loadAdmins().length) {
    const key = ids[0];
    if (key) { saveAdmins([key]); return 'admin'; }
  }
  return 'user';
}

function normalizeLidarrAutomationScope(value) {
  const raw = String(value || '').trim().toLowerCase();
  if (raw === 'global') return 'global';
  if (raw === 'per-user' || raw === 'per_user' || raw === 'user') return 'per-user';
  return 'off';
}

function resolveLidarrAutomationSettings(config) {
  const source = (config?.lidarr && typeof config.lidarr === 'object') ? config.lidarr : {};
  const enabledUsers = normalizeIdentityList(source.enabledUsers || []);
  const normalizeAutoAddQuotas = (value = {}) => {
    const quotas = value && typeof value === 'object' ? value : {};
    const normalizeLimit = (input, fallback) => {
      const parsed = Number(input);
      if (!Number.isFinite(parsed)) return fallback;
      return Math.max(-1, Math.min(999, Math.round(parsed)));
    };
    return {
      weeklyArtists: normalizeLimit(quotas.weeklyArtists, DEFAULT_LIDARR_AUTOMATION_SETTINGS.autoAddQuotas.weeklyArtists),
      weeklyAlbums: normalizeLimit(quotas.weeklyAlbums, DEFAULT_LIDARR_AUTOMATION_SETTINGS.autoAddQuotas.weeklyAlbums),
    };
  };
  const normalizeRoleQuotas = (value = {}) => {
    const quotas = value && typeof value === 'object' ? value : {};
    return {
      admin: {
        ...DEFAULT_LIDARR_AUTOMATION_SETTINGS.roleQuotas.admin,
        ...(quotas.admin && typeof quotas.admin === 'object' ? quotas.admin : {}),
      },
      'co-admin': {
        ...DEFAULT_LIDARR_AUTOMATION_SETTINGS.roleQuotas['co-admin'],
        ...(quotas['co-admin'] && typeof quotas['co-admin'] === 'object' ? quotas['co-admin'] : {}),
      },
      'power-user': {
        ...DEFAULT_LIDARR_AUTOMATION_SETTINGS.roleQuotas['power-user'],
        ...(quotas['power-user'] && typeof quotas['power-user'] === 'object' ? quotas['power-user'] : {}),
      },
      user: {
        ...DEFAULT_LIDARR_AUTOMATION_SETTINGS.roleQuotas.user,
        ...(quotas.user && typeof quotas.user === 'object' ? quotas.user : {}),
      },
    };
  };
  let automationScope = source.automationEnabled === false
    ? 'off'
    : normalizeLidarrAutomationScope(source.automationScope);
  if (automationScope === 'per-user') automationScope = 'global';
  const automationEnabled = Boolean(source.automationEnabled) && automationScope !== 'off';
  return {
    ...DEFAULT_LIDARR_AUTOMATION_SETTINGS,
    ...source,
    automationEnabled,
    automationScope: automationEnabled ? automationScope : 'off',
    defaultQualityProfileId: normalizeLidarrQualityProfileId(source.defaultQualityProfileId),
    defaultMetadataProfileId: normalizeLidarrMetadataProfileId(source.defaultMetadataProfileId),
    newArtistMonitoringMode: normalizeLidarrNewArtistMonitoringMode(source.newArtistMonitoringMode),
    enabledUsers,
    autoAddQuotas: normalizeAutoAddQuotas(source.autoAddQuotas),
    roleQuotas: normalizeRoleQuotas(source.roleQuotas),
  };
}

function resolveUserIdentifiers(user) {
  return normalizeIdentityList([
    user?.username,
    user?.email,
    user?.plexId,
  ]).map((entry) => entry.toLowerCase());
}

function userHasOwnPlexToken(config, userOrId) {
  const source = (config?.plex && typeof config.plex === 'object') ? config.plex : {};
  const tokenMap = source.userServerTokens && typeof source.userServerTokens === 'object' ? source.userServerTokens : {};
  const ids = typeof userOrId === 'string'
    ? normalizeIdentityList([userOrId]).map((e) => e.toLowerCase())
    : resolveUserIdentifiers(userOrId);
  return ids.some((id) => String(tokenMap[id] || '').trim() !== '');
}

function resolveUserPlexServerToken(config, userOrId, fallbackToken = '') {
  const source = (config?.plex && typeof config.plex === 'object') ? config.plex : {};
  const tokenMap = source.userServerTokens && typeof source.userServerTokens === 'object'
    ? source.userServerTokens
    : {};
  const ids = typeof userOrId === 'string'
    ? normalizeIdentityList([userOrId]).map((entry) => entry.toLowerCase())
    : resolveUserIdentifiers(userOrId);
  for (const id of ids) {
    const token = String(tokenMap[id] || '').trim();
    if (token) return token;
  }
  return String(fallbackToken || source.token || '').trim();
}

// A setup admin whose username/email collides with a Plex identity that has signed
// in (and so holds its own Plex server token) is a real listener: background jobs
// must treat that music user ID as a normal user, not as the local setup account.
function isSetupAdminOnlyIdentity(config, userId) {
  if (!isSetupAdminUser(config, userId)) return false;
  return !userHasOwnPlexToken(config, userId);
}

function getScheduledPlaylistUserIds(db, config) {
  return getAllUserIds(db).filter((userId) => !isSetupAdminOnlyIdentity(config, userId));
}

function canUserAccessLidarrAutomation(config, user) {
  if (!user || typeof user !== 'object') return false;
  const role = normalizeLocalRole(user.role, 'guest');
  if (role === 'guest' || role === 'disabled') return false;
  if (String(user?.source || '').trim().toLowerCase() === 'local' && isSetupAdminUser(config, user)) return false;
  const lidarr = resolveLidarrAutomationSettings(config);
  if (!lidarr.automationEnabled || lidarr.automationScope === 'off') return false;
  const quota = lidarr.roleQuotas?.[role] || { weeklyArtists: 0, weeklyAlbums: 0 };
  const hasQuota = Number(quota.weeklyArtists || 0) !== 0 || Number(quota.weeklyAlbums || 0) !== 0;
  if (!hasQuota) return false;
  if (role !== 'power-user') return true;
  if (lidarr.automationScope === 'global') return true;
  const enabled = new Set((lidarr.enabledUsers || []).map((entry) => entry.toLowerCase()));
  return resolveUserIdentifiers(user).some((entry) => enabled.has(entry));
}

export { canUserAccessLidarrAutomation, cleanupSetupAdminMusicState, completePlexLogin, getScheduledPlaylistUserIds, isSetupAdminOnlyIdentity, isSetupAdminUser };

// ─── Auth middleware ──────────────────────────────────────────────────────────

function requireUser(req, res, next) {
  if (!req.session?.user) {
    if (req.path.startsWith('/api/')) return res.status(401).json({ error: 'Authentication required.' });
    return res.redirect(`/login?next=${encodeURIComponent(req.originalUrl)}`);
  }
  if (getActualRole(req) === 'disabled') {
    if (req.path.startsWith('/api/')) return res.status(403).json({ error: 'Account disabled.' });
    return res.status(403).send('Account disabled.');
  }
  const cfg = loadConfig();
  if (cfg.general?.restrictGuests && getActualRole(req) === 'guest') {
    if (req.path.startsWith('/api/')) return res.status(403).json({ error: 'Guest access restricted.' });
    return res.redirect('/login?restricted=1');
  }
  return next();
}

function requireAdmin(req, res, next) {
  if (!req.session?.user) {
    if (req.path.startsWith('/api/')) return res.status(401).json({ error: 'Authentication required.' });
    return res.redirect(`/login?next=${encodeURIComponent(req.originalUrl)}`);
  }
  if (getActualRole(req) !== 'admin') {
    if (req.path.startsWith('/api/')) return res.status(403).json({ error: 'Admin access required.' });
    return res.status(403).send('Admin access required.');
  }
  return next();
}

function requireSettingsAdmin(req, res, next) {
  if (!req.session?.user) {
    if (req.path.startsWith('/api/')) return res.status(401).json({ error: 'Authentication required.' });
    return res.redirect(`/login?next=${encodeURIComponent(req.originalUrl)}`);
  }
  const role = getActualRole(req);
  if (role !== 'admin' && role !== 'co-admin') {
    if (req.path.startsWith('/api/')) return res.status(403).json({ error: 'Admin access required.' });
    return res.status(403).send('Admin access required.');
  }
  return next();
}

function requireActualAdmin(req, res, next) { return requireAdmin(req, res, next); }

function requireWizardComplete(_req, res, next) {
  const config = loadConfig();
  if (!config.wizard?.completed) return res.redirect('/wizard');
  return next();
}

// ─── Theme ────────────────────────────────────────────────────────────────────

function normalizeThemeSettings(raw, fallback = DEFAULT_THEME_SETTINGS) {
  const source = (raw && typeof raw === 'object') ? raw : {};
  const fb = (fallback && typeof fallback === 'object') ? fallback : DEFAULT_THEME_SETTINGS;
  const brandTheme = String(source.brandTheme || fb.brandTheme || 'curatorr').trim().toLowerCase();
  const resolveThemeBool = (value, fallbackValue) => {
    if (value === undefined) return Boolean(fallbackValue);
    if (typeof value === 'boolean') return value;
    const normalized = String(value).trim().toLowerCase();
    if (!normalized) return false;
    if (['1', 'true', 'yes', 'on'].includes(normalized)) return true;
    if (['0', 'false', 'no', 'off'].includes(normalized)) return false;
    return Boolean(value);
  };
  return {
    mode: String(source.mode || fb.mode || '').trim().toLowerCase() || '',
    brandTheme: ALLOWED_BRAND_THEMES.has(brandTheme) ? brandTheme : (fb.brandTheme || 'curatorr'),
    customColor: String(source.customColor || fb.customColor || '#8b5cf6').trim(),
    sidebarInvert: resolveThemeBool(source.sidebarInvert, fb.sidebarInvert),
    squareCorners: resolveThemeBool(source.squareCorners, fb.squareCorners),
    bgMotion: resolveThemeBool(source.bgMotion, fb.bgMotion !== false),
    carouselFreeScroll: resolveThemeBool(source.carouselFreeScroll, fb.carouselFreeScroll),
    hideScrollbars: resolveThemeBool(source.hideScrollbars, fb.hideScrollbars),
  };
}

function resolveThemeDefaults(config) {
  return normalizeThemeSettings(config?.theme, DEFAULT_THEME_SETTINGS);
}

function resolveThemePreferenceKey(user) {
  const source = String(user?.source || '').toLowerCase() === 'plex' ? 'plex' : 'local';
  const un = normalizeUserKey(user?.username || '');
  const em = normalizeUserKey(user?.email || '');
  const identity = source === 'plex' ? (em || un) : (un || em);
  return identity ? `${source}:${identity}` : '';
}

function resolveUserThemePreferences(config, defaults) {
  const prefs = config?.themePreferences;
  if (!prefs || typeof prefs !== 'object') return {};
  const result = {};
  Object.entries(prefs).forEach(([key, val]) => {
    const k = String(key || '').trim().toLowerCase();
    if (k) result[k] = normalizeThemeSettings(val, defaults);
  });
  return result;
}

function resolveThemeSettingsForUser(config, user) {
  const defaults = resolveThemeDefaults(config);
  const key = resolveThemePreferenceKey(user);
  if (!key) return defaults;
  const prefs = resolveUserThemePreferences(config, defaults);
  return prefs[key] ? normalizeThemeSettings(prefs[key], defaults) : defaults;
}

function serializeUserThemePreferences(config, user, settings) {
  const key = resolveThemePreferenceKey(user);
  if (!key) return config;
  const prefs = config?.themePreferences && typeof config.themePreferences === 'object'
    ? { ...config.themePreferences } : {};
  prefs[key] = normalizeThemeSettings(settings, resolveThemeDefaults(config));
  return { ...config, themePreferences: prefs };
}

// ─── Avatar helpers ───────────────────────────────────────────────────────────

function detectAvatarMimeFromBuffer(buffer) {
  if (!Buffer.isBuffer(buffer) || buffer.length < 12) return '';
  if (buffer[0] === 0x89 && buffer[1] === 0x50 && buffer[2] === 0x4E && buffer[3] === 0x47) return 'image/png';
  if (buffer[0] === 0xFF && buffer[1] === 0xD8 && buffer[2] === 0xFF) return 'image/jpeg';
  if (buffer[0] === 0x52 && buffer[1] === 0x49 && buffer[2] === 0x46 && buffer[3] === 0x46
      && buffer[8] === 0x57 && buffer[9] === 0x45 && buffer[10] === 0x42 && buffer[11] === 0x50) return 'image/webp';
  return '';
}

function parseUserAvatarDataUrl(dataUrl) {
  const raw = String(dataUrl || '').trim();
  if (!raw) return { ok: false, error: 'Avatar image data is missing.' };
  const match = raw.match(/^data:(image\/[a-zA-Z0-9.+-]+);base64,([A-Za-z0-9+/=]+)$/);
  if (!match) return { ok: false, error: 'Avatar must be a valid PNG, JPG, or WEBP image.' };
  const requestedMime = String(match[1] || '').toLowerCase();
  const mime = requestedMime === 'image/jpg' ? 'image/jpeg' : requestedMime;
  if (!USER_AVATAR_ALLOWED_MIME.has(mime)) return { ok: false, error: 'Avatar type not allowed.' };
  let buffer;
  try { buffer = Buffer.from(String(match[2] || ''), 'base64'); } catch (e) { return { ok: false, error: 'Avatar could not be decoded.' }; }
  if (!buffer?.length) return { ok: false, error: 'Avatar image is empty.' };
  if (buffer.length > MAX_USER_AVATAR_BYTES) return { ok: false, error: 'Avatar image is too large. Maximum size is 2 MB.' };
  const decodedMime = detectAvatarMimeFromBuffer(buffer);
  if (!decodedMime || decodedMime !== mime) return { ok: false, error: 'Avatar content does not match file type.' };
  const ext = mime === 'image/png' ? 'png' : (mime === 'image/webp' ? 'webp' : 'jpg');
  return { ok: true, mime, ext, buffer };
}

function saveCustomUserAvatar(buffer, ext, nameHint = '') {
  if (!Buffer.isBuffer(buffer) || !buffer.length) return '';
  const safeExt = String(ext || '').toLowerCase();
  if (!['png', 'jpg', 'webp'].includes(safeExt)) return '';
  try {
    if (!fs.existsSync(USER_AVATAR_DIR)) fs.mkdirSync(USER_AVATAR_DIR, { recursive: true });
    const filename = `${slugifyId(nameHint) || 'avatar'}-${Date.now()}.${safeExt}`;
    fs.writeFileSync(path.join(USER_AVATAR_DIR, filename), buffer);
    return `${USER_AVATAR_BASE}/${filename}`;
  } catch (err) { return ''; }
}

// ─── Plex OAuth ───────────────────────────────────────────────────────────────

function plexHeaders() {
  return {
    'X-Plex-Client-Identifier': CLIENT_ID,
    'X-Plex-Product': PRODUCT,
    'X-Plex-Platform': PLATFORM,
    'X-Plex-Device': PLATFORM,
    'X-Plex-Device-Name': DEVICE_NAME,
  };
}

async function exchangePin(pinId) {
  const res = await fetch(`https://plex.tv/api/v2/pins/${pinId}`, {
    method: 'GET',
    headers: { Accept: 'application/json', ...plexHeaders() },
  });
  const text = await res.text();
  if (!res.ok) throw new Error(`PIN exchange failed (${res.status}): ${text}`);
  let data = {};
  try { data = text ? JSON.parse(text) : {}; } catch (err) { throw new Error(`PIN exchange JSON parse failed: ${text.slice(0, 180)}`); }
  return data.authToken || null;
}

async function exchangePinWithRetry(pinId, attempts = 20, delayMs = 1000) {
  let lastError = '';
  for (let i = 0; i < attempts; i += 1) {
    try {
      const token = await exchangePin(pinId);
      if (token) return { token, attempts: i + 1, error: '' };
    } catch (err) { lastError = safeMessage(err) || ''; }
    await sleep(delayMs);
  }
  return { token: null, attempts, error: lastError };
}

async function fetchPlexUser(token) {
  const res = await fetch('https://plex.tv/api/v2/user', {
    method: 'GET',
    headers: { Accept: 'application/json', 'X-Plex-Token': token, ...plexHeaders() },
  });
  if (!res.ok) {
    const text = await res.text();
    throw new Error(`Plex user lookup failed (${res.status}): ${text}`);
  }
  return res.json();
}

async function fetchPlexResources(token) {
  const res = await fetch('https://plex.tv/api/v2/resources?includeHttps=1&includeRelay=1', {
    method: 'GET',
    headers: { Accept: 'application/json', 'X-Plex-Token': token, ...plexHeaders() },
  });
  if (!res.ok) {
    const text = await res.text();
    throw new Error(`Plex resources request failed (${res.status}): ${text.slice(0, 180)}`);
  }
  return res.json();
}

async function fetchPlexHomeUsers(token) {
  const res = await fetch('https://plex.tv/api/v2/home/users', {
    method: 'GET',
    headers: { Accept: 'application/json', 'X-Plex-Token': token, ...plexHeaders() },
  });
  if (!res.ok) {
    const text = await res.text();
    throw new Error(`Plex home users request failed (${res.status}): ${text.slice(0, 180)}`);
  }
  const data = await res.json();
  if (Array.isArray(data)) return data;
  const users = data?.MediaContainer?.User || data?.users || [];
  return Array.isArray(users) ? users : [];
}

async function switchPlexHomeUser(mainToken, userId, pin) {
  const body = new URLSearchParams();
  if (pin) body.set('pin', String(pin));
  const res = await fetch(`https://plex.tv/api/v2/home/users/${encodeURIComponent(userId)}/switch`, {
    method: 'POST',
    headers: {
      Accept: 'application/json',
      'Content-Type': 'application/x-www-form-urlencoded',
      'X-Plex-Token': mainToken,
      ...plexHeaders(),
    },
    body: body.toString(),
  });
  if (!res.ok) {
    const text = await res.text();
    const err = new Error(`Plex home user switch failed (${res.status}): ${text.slice(0, 180)}`);
    err.status = res.status;
    throw err;
  }
  const data = await res.json();
  const authToken = data?.authToken || data?.user?.authToken || null;
  if (!authToken) throw new Error('No auth token returned from Plex home user switch.');
  return authToken;
}

function resolvePlexServerResource(resources, { machineId, plexUrl }) {
  const list = Array.isArray(resources)
    ? resources
    : (resources?.MediaContainer?.Device || resources?.mediaContainer?.Device || []);
  const servers = (Array.isArray(list) ? list : []).filter((item) => String(item?.provides || '').includes('server'));
  const machine = String(machineId || '').trim();
  if (machine) {
    const match = servers.find((item) => String(item?.clientIdentifier || item?.clientidentifier || '').trim() === machine);
    if (match) return match;
  }
  if (plexUrl) {
    try {
      const host = new URL(plexUrl).hostname.toLowerCase();
      const match = servers.find((server) => {
        const conns = Array.isArray(server?.connections) ? server.connections : (Array.isArray(server?.Connection) ? server.Connection : []);
        return conns.some((c) => { try { return new URL(c?.uri || '').hostname.toLowerCase() === host; } catch (e) { return false; } });
      });
      if (match) return match;
    } catch (err) { /* ignore */ }
  }
  const ownedServers = servers.filter((server) => isPlexServerOwner(server));
  if (ownedServers.length === 1) return ownedServers[0];
  return servers.length === 1 ? servers[0] : null;
}

function resolvePlexServerToken(resources, opts) {
  return resolvePlexServerResource(resources, opts)?.accessToken || '';
}

function resolvePlexMachineIdentifier(resources, opts) {
  const server = resolvePlexServerResource(resources, opts);
  return String(server?.clientIdentifier || server?.clientidentifier || '').trim();
}

function isPlexServerOwner(server) {
  if (!server) return false;
  const value = server?.owned ?? server?.owner ?? server?.isOwner;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'number') return value === 1;
  if (typeof value === 'string') return value.toLowerCase() === 'true' || value === '1';
  return false;
}

function parsePlexUsers(xmlText, options = {}) {
  const machineId = String(options.machineId || '').trim();
  const users = [];
  const blocks = String(xmlText || '').match(/<User\b[^>]*\/>|<User\b[^>]*>[\s\S]*?<\/User>/g) || [];
  blocks.forEach((block) => {
    const tagMatch = block.match(/<User\b[^>]*>/);
    if (!tagMatch) return;
    const attrs = {};
    tagMatch[0].replace(/(\w+)="([^"]*)"/g, (_m, k, v) => { attrs[k] = v; return ''; });
    const serverTags = block.match(/<Server\b[^>]*>/g) || [];
    const servers = serverTags.map((tag) => {
      const sa = {};
      tag.replace(/(\w+)="([^"]*)"/g, (_m, k, v) => { sa[k] = v; return ''; });
      return sa;
    });
    let serverMatch = machineId ? servers.find((s) => String(s.machineIdentifier || '') === machineId) : null;
    if (!serverMatch) serverMatch = servers.find((s) => String(s.owned || '') === '1') || servers[0] || null;
    users.push({
      id: attrs.id || attrs.uuid || '',
      uuid: attrs.uuid || '',
      username: attrs.username || '',
      email: attrs.email || '',
      title: attrs.title || '',
      thumb: attrs.thumb || '',
      lastSeenAt: serverMatch?.lastSeenAt || '',
    });
  });
  return users;
}

async function completePlexLogin(req, authToken) {
  const plexUser = await fetchPlexUser(authToken);
  if (!plexUser) throw new Error('Could not fetch Plex user info.');

  const role = resolveRole(plexUser);
  if (role === 'disabled') throw new Error('This Plex account is disabled.');
  const loginIdentifier = plexUser.email || plexUser.username || plexUser.title || plexUser.id || '';

  req.session.user = {
    username: plexUser.username || plexUser.title || loginIdentifier,
    email: plexUser.email || '',
    avatar: plexUser.thumb || '',
    avatarFallback: '/icons/user-profile.svg',
    role,
    source: 'plex',
    plexId: String(plexUser.id || '').trim(),
  };
  req.session.viewRole = null;
  req.session.previewUserId = null;
  req.session.pinId = null;

  // First-time Plex users should continue directly into the personal wizard
  // instead of relying on a later dashboard redirect to send them there.
  try {
    if (_routeCtx.db) {
      const prefs = getUserPreferences(_routeCtx.db, req.session.user.username);
      if (!prefs.userWizardCompleted) req.session.postLoginRedirect = '/wizard/user';
    }
  } catch (_err) {
    // Non-fatal: if preference lookup fails, normal post-login redirects still apply.
  }

  let config = loadConfig();
  config = updateUserLogins(config, { identifier: loginIdentifier, plex: true, curatorr: true });

  try {
    const resources = await fetchPlexResources(authToken);
    const plexCfg = config.plex || {};
    const serverLookup = { machineId: plexCfg.machineId || '', plexUrl: plexCfg.url || '' };
    const serverToken = resolvePlexServerToken(resources, serverLookup);
    if (serverToken) {
      req.session.plexServerToken = serverToken;
      const nextUserServerTokens = {
        ...(plexCfg.userServerTokens && typeof plexCfg.userServerTokens === 'object' ? plexCfg.userServerTokens : {}),
      };
      for (const id of resolveUserIdentifiers(req.session.user)) nextUserServerTokens[id] = serverToken;
      const serverResource = resolvePlexServerResource(resources, serverLookup);
      const needsPlexBootstrap = !String(plexCfg.token || '').trim()
        && String(plexCfg.url || '').trim()
        && (
          !config.wizard?.completed
          || !Array.isArray(plexCfg.availableLibraries) || !plexCfg.availableLibraries.length
          || !Array.isArray(plexCfg.libraries) || !plexCfg.libraries.length
        );
      const shouldPersistGlobalToken = (role === 'admin' || (needsPlexBootstrap && isPlexServerOwner(serverResource)));
      const machineId = resolvePlexMachineIdentifier(resources, serverLookup);
      config = {
        ...config,
        plex: {
          ...plexCfg,
          ...(shouldPersistGlobalToken && serverToken !== plexCfg.token ? { token: serverToken } : {}),
          ...(machineId && machineId !== plexCfg.machineId ? { machineId } : {}),
          userServerTokens: nextUserServerTokens,
        },
      };
    }
  } catch (err) { /* non-fatal */ }

  // Keep a password sign-in for this Plex account in step with a renamed
  // username, email or avatar.
  const plexId = req.session.user.plexId;
  const passwordLogin = plexId ? config.plexPasswordLogins?.[plexId] : null;
  if (passwordLogin) {
    config = {
      ...config,
      plexPasswordLogins: {
        ...config.plexPasswordLogins,
        [plexId]: {
          ...passwordLogin,
          username: req.session.user.username,
          email: req.session.user.email,
          avatar: req.session.user.avatar,
        },
      },
    };
  }

  saveConfig(config);
  pushLog({ level: 'info', app: 'plex', action: 'login.success', message: 'Plex login successful.', meta: { user: req.session.user.username, role } });
}

// ─── Password sign-in for Plex accounts ───────────────────────────────────────
// A Plex user can add a password as a fallback for networks that block Plex
// sign-in. It belongs to the Plex account (keyed by Plex account id) rather
// than being a separate local user, so signing in with it gives exactly the
// same identity, role checks and stored Plex token as a Plex sign-in.

function resolvePlexPasswordLogins(config = loadConfig()) {
  const raw = config?.plexPasswordLogins;
  return raw && typeof raw === 'object' && !Array.isArray(raw) ? raw : {};
}

function findPlexPasswordLogin(config, identifier) {
  const candidate = String(identifier || '').trim().toLowerCase();
  if (!candidate) return null;
  for (const [plexId, entry] of Object.entries(resolvePlexPasswordLogins(config))) {
    const username = String(entry?.username || '').trim().toLowerCase();
    const email = String(entry?.email || '').trim().toLowerCase();
    if (candidate === username || (email && candidate === email)) return { plexId, entry };
  }
  return null;
}

function completePlexPasswordLogin(req, { plexId, entry }) {
  const role = resolveRole({ username: entry.username, email: entry.email, title: entry.username });
  if (role === 'disabled') {
    const err = new Error('This Plex account is disabled.');
    err.code = 'disabled';
    throw err;
  }
  req.session.user = {
    username: entry.username,
    email: entry.email || '',
    avatar: entry.avatar || '',
    avatarFallback: '/icons/user-profile.svg',
    role,
    source: 'plex',
    plexId: String(plexId || '').trim(),
    authMethod: 'password',
  };
  req.session.viewRole = null;
  req.session.previewUserId = null;
  req.session.pinId = null;
  let config = loadConfig();
  const tokens = config?.plex?.userServerTokens || {};
  const serverToken = resolveUserIdentifiers(req.session.user).map((id) => tokens[id]).find(Boolean);
  if (serverToken) req.session.plexServerToken = serverToken;
  config = updateUserLogins(config, { identifier: entry.email || entry.username, curatorr: true });
  saveConfig(config);
  pushLog({ level: 'info', app: 'system', action: 'login.plex-password', message: 'Signed in with the password for a Plex account.', meta: { user: entry.username, role } });
}

async function ensureKeypair() {
  if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
  const privatePath = path.join(DATA_DIR, 'plex_private.pem');
  const publicPath = path.join(DATA_DIR, 'plex_public.json');
  if (fs.existsSync(privatePath) && fs.existsSync(publicPath)) {
    const privatePem = fs.readFileSync(privatePath, 'utf8');
    const publicBundle = JSON.parse(fs.readFileSync(publicPath, 'utf8'));
    return { privatePem, publicJwk: publicBundle.jwk, kid: publicBundle.kid };
  }
  const { publicKey, privateKey } = crypto.generateKeyPairSync('ed25519');
  const privatePem = privateKey.export({ format: 'pem', type: 'pkcs8' });
  const publicJwk = await exportJWK(publicKey);
  publicJwk.alg = 'EdDSA';
  const kid = await calculateJwkThumbprint(publicJwk);
  publicJwk.kid = kid;
  fs.writeFileSync(privatePath, privatePem);
  fs.writeFileSync(publicPath, JSON.stringify({ jwk: publicJwk, kid }, null, 2));
  return { privatePem, publicJwk, kid };
}

// ─── Plex library helpers ─────────────────────────────────────────────────────

async function fetchPlexLibraries(plexUrl, token) {
  const url = buildAppApiUrl(plexUrl, 'library/sections');
  const res = await fetch(url.toString(), {
    headers: buildPlexAuthHeaders(token, { Accept: 'application/json' }),
  });
  if (!res.ok) throw new Error(`Plex library fetch failed (${res.status})`);
  const json = await res.json();
  return (json?.MediaContainer?.Directory || []).map((d) => ({
    key: String(d.key || ''),
    title: String(d.title || ''),
    type: String(d.type || ''),
    agent: String(d.agent || ''),
  }));
}

async function fetchPlexMusicLibraries(plexUrl, token) {
  const all = await fetchPlexLibraries(plexUrl, token);
  return all.filter((lib) => lib.type === 'artist');
}

async function fetchPlexPlaylistsForToken(plexUrl, token) {
  const url = buildAppApiUrl(plexUrl, 'playlists?playlistType=audio');
  const res = await fetch(url.toString(), {
    headers: buildPlexAuthHeaders(token, { Accept: 'application/json' }),
    // Only used for page artwork/listing lookups; a slow Plex must not hold the page (issue #196).
    signal: AbortSignal.timeout(8000),
  });
  if (!res.ok) return [];
  const json = await res.json();
  return (json?.MediaContainer?.Metadata || []).map((pl) => ({
    ratingKey: String(pl.ratingKey || ''),
    title: String(pl.title || ''),
    smart: Boolean(pl.smart),
    leafCount: Number(pl.leafCount || 0),
    thumb: String(pl.thumb || ''),
    composite: String(pl.composite || ''),
    art: String(pl.art || ''),
    updatedAt: Number(pl.updatedAt || 0),
  }));
}

// ─── Express setup ────────────────────────────────────────────────────────────

app.set('view engine', 'ejs');
app.set('views', path.join(__dirname, 'views'));

// Serialise a value for embedding inside an inline <script>. Plain
// JSON.stringify would let a string containing "</script>" (for example an
// artist name or tag from media server or Last.fm metadata) end the script
// block early, so <, > and & are escaped. The result is still valid JSON/JS.
export function jsonForScript(value) {
  const json = JSON.stringify(value === undefined ? null : value);
  return String(json)
    .replace(/</g, '\\u003c')
    .replace(/>/g, '\\u003e')
    .replace(/&/g, '\\u0026')
    .replace(/\u2028/g, '\\u2028')
    .replace(/\u2029/g, '\\u2029');
}
app.locals.jsonForScript = jsonForScript;
app.set('trust proxy', TRUST_PROXY_SETTING);

app.use(httpAccessLogMiddleware);

// Security headers
app.use((_req, res, next) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Referrer-Policy', 'strict-origin-when-cross-origin');
  res.setHeader('X-Permitted-Cross-Domain-Policies', 'none');
  res.setHeader('Permissions-Policy', 'camera=(), microphone=(), geolocation=(), payment=(), usb=()');
  res.setHeader('Cross-Origin-Opener-Policy', 'same-origin-allow-popups');
  res.setHeader('Cross-Origin-Resource-Policy', 'same-origin');
  if (EMBED_ALLOWED_ORIGINS.length) {
    res.removeHeader('X-Frame-Options');
  } else {
    res.setHeader('X-Frame-Options', 'SAMEORIGIN');
  }
  const frameAncestors = ["'self'", ...EMBED_ALLOWED_ORIGINS].join(' ');
  res.setHeader('Content-Security-Policy', `frame-ancestors ${frameAncestors}; object-src 'none'; base-uri 'self'; form-action 'self'`);
  next();
});

app.use(uiExperience);
app.use(express.static(path.join(__dirname, '..', 'public')));
app.use(express.urlencoded({ extended: false, limit: URLENCODED_BODY_LIMIT }));
app.use(express.json({ limit: JSON_BODY_LIMIT }));

// Asset version + app name locals
app.use((_req, res, next) => {
  res.locals.assetVersion = ASSET_VERSION;
  res.locals.APP_NAME = 'Curatorr';
  res.locals.APP_VERSION = APP_VERSION;
  next();
});

// Session
app.use(
  cookieSession({
    name: SESSION_COOKIE_NAME,
    secret: SESSION_SECRET,
    httpOnly: true,
    sameSite: 'lax',
    secure: isSecureEnv(),
    maxAge: 7 * 24 * 60 * 60 * 1000,
  })
);

// Restore invalidates sessions issued before the restored installation.
app.use((req,res,next)=>{
 if(req.session?.user&&((req.session.installationGeneration||'initial')!==installationGeneration))req.session=null;
 if(req.session)req.session.installationGeneration=installationGeneration;
 if(fs.existsSync(path.join(installationControl,'pending.json'))&&!['/healthz','/api/installation-backups'].includes(req.path))return res.status(503).send('Restore is staged. Curatorr must restart to finish restoring.');
 next();
});
// CSRF token injection
app.use((req, res, next) => {
  if (!req.session || typeof req.session !== 'object') return next();
  if (!req.session.csrfToken) req.session.csrfToken = crypto.randomBytes(24).toString('hex');
  res.locals.csrfToken = req.session.csrfToken;
  return next();
});

app.use(csrfProtectionMiddleware);

// Body size limits for auth routes
app.use('/login', createRequestBodySizeGuard(32 * 1024));
app.use('/wizard', createRequestBodySizeGuard(64 * 1024));
app.use('/setup', createRequestBodySizeGuard(32 * 1024));
app.use('/logout', createRequestBodySizeGuard(8 * 1024));

// Sync local user role changes into session on every request
  app.use((req, _res, next) => {
  const sessionUser = req.session?.user;
  if (!sessionUser || typeof sessionUser !== 'object') return next();
  if (String(sessionUser.source || '').toLowerCase() === 'local') {
    const config = loadConfig();
    const users = resolveLocalUsers(config);
    const index = findLocalUserIndex(users, { username: sessionUser.username, email: sessionUser.email });
    if (index >= 0) {
      const localUser = users[index];
      req.session.user = {
        ...sessionUser,
        username: localUser.username,
        email: localUser.email || '',
        role: localUser.role || sessionUser.role || 'user',
        avatar: normalizeStoredAvatarPath(localUser.avatar || ''),
        avatarFallback: resolveLocalAvatarFallback(localUser),
        source: 'local',
      };
      if ((localUser.role || sessionUser.role || 'user') !== 'admin') req.session.previewUserId = null;
    }
  }
  if (!isLocalAdminDataViewer(req)) req.session.previewUserId = null;
  return next();
});

// Inject theme + server name into every response
app.use((req, res, next) => {
  const config = loadConfig();
  res.locals.themeDefaults = resolveThemeSettingsForUser(config, req.session?.user);
  res.locals.sidebarCollapsed = getCookieValue(req.headers?.cookie, 'curatorr_sidebar_collapsed') === 'true';
  res.locals.serverName = config?.general?.serverName || 'Curatorr';
  res.locals.wizardCompleted = Boolean(config?.wizard?.completed);
  res.locals.mediaServerType = String(config?.mediaServer?.type || 'plex');
  res.locals.generalSettings = {
    serverName: config?.general?.serverName || 'Curatorr',
    remoteUrl: config?.general?.remoteUrl || '',
    localUrl: config?.general?.localUrl || '',
    basePath: normalizeBasePath(config?.general?.basePath || ''),
    restrictGuests: Boolean(config?.general?.restrictGuests),
  };
  next();
});

// ─── Route context ────────────────────────────────────────────────────────────

const _routeCtx = {
  // middleware
  requireUser,
  requireAdmin,
  requireSettingsAdmin,
  requireActualAdmin,
  requireWizardComplete,
  // config
  loadConfig,
  saveConfig,
  // auth helpers
  getActualRole,
  getEffectiveRole,
  isLocalAdminDataViewer,
  getPreviewUserId,
  setPreviewUserId,
  resolveRoleSwitchRedirectPath,
  hasLocalAdmin,
  resolveLocalUsers,
  serializeLocalUsers,
  findLocalUserIndex,
  verifyPassword,
  hashPassword,
  validateLocalPasswordStrength,
  setSessionUser,
  updateUserLogins,
  resolvePublicBaseUrl,
  buildAppApiUrl,
  buildConfiguredWebhookUrl,
  getWebhookSharedSecret,
  normalizeBaseUrl,
  buildPlexAuthHeaders,
  normalizeIdentityList,
  normalizeLidarrAutomationScope,
  normalizeLidarrMetadataProfileId,
  normalizeLidarrNewArtistMonitoringMode,
  normalizeLidarrQualityProfileId,
  resolveLidarrAutomationSettings,
  isSetupAdminUser,
  isSetupAdminOnlyIdentity,
  cleanupSetupAdminMusicState,
  canUserAccessLidarrAutomation,
  userHasOwnPlexToken,
  resolveUserPlexServerToken,
  roleRank,
  safeMessage,
  slugifyId,
  uniqueList,
  isValidEmail,
  // plex
  plexHeaders,
  exchangePin,
  exchangePinWithRetry,
  completePlexLogin,
  completePlexPasswordLogin,
  findPlexPasswordLogin,
  resolvePlexPasswordLogins,
  fetchPlexUser,
  fetchPlexResources,
  fetchPlexHomeUsers,
  switchPlexHomeUser,
  fetchPlexLibraries,
  fetchPlexMusicLibraries,
  fetchPlexPlaylistsForToken,
  resolvePlexServerToken,
  resolvePlexServerResource,
  resolvePlexMachineIdentifier,
  isPlexServerOwner,
  parsePlexUsers,
  resolveRole,
  loadAdmins,
  saveAdmins,
  loadCoAdmins,
  saveCoAdmins,
  loadPowerUsers,
  savePowerUsers,
  loadGuestUsers,
  saveGuestUsers,
  loadDisabledUsers,
  saveDisabledUsers,
  // logging
  pushLog,
  LOG_BUFFER,
  applyLogRetention,
  persistLogsToDisk,
  resolveLogSettings,
  // theme
  normalizeThemeSettings,
  resolveThemeDefaults,
  resolveThemeSettingsForUser,
  resolveThemePreferenceKey,
  serializeUserThemePreferences,
  resolveUserThemePreferences,
  // avatars
  parseUserAvatarDataUrl,
  saveCustomUserAvatar,
  normalizeStoredAvatarPath,
  USER_AVATAR_BASE,
  // version
  normalizeVersionTag,
  APP_VERSION,
  SERVER_TIME_ZONE,
  VERSION_CACHE_TTL_MS,
  buildReleaseNotesUrl,
  loadReleaseHighlights,
  loadSettingsReleases,
  fetchLatestDockerTag,
  // constants
  PRODUCT,
  PLATFORM,
  DEVICE_NAME,
  CLIENT_ID,
  LOCAL_AUTH_MIN_PASSWORD,
  DATA_DIR,
  DB_PATH,
  DEFAULT_SMART_PLAYLIST_SETTINGS,
  DEFAULT_LIDARR_AUTOMATION_SETTINGS,
  makeGlobalPlaylistId,
  // mutable let — accessed via getter/setter so route files see current value
  get versionCache() { return versionCache; },
  set versionCache(v) { versionCache = v; },
};

// ─── Startup ──────────────────────────────────────────────────────────────────

let server = null;
let started = false;

export async function start() {
  if (server) return server;
  if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });

  if (!started) {
    // Pre-warm the NAS page cache by reading the DB file sequentially before opening it.
    // Without this, SQLite's random page reads on a cold NAS cache take 60-90 seconds.
    // A single sequential read loads the file into NAS RAM, making initDb near-instant.
    if (fs.existsSync(DB_PATH)) {
      try { fs.readFileSync(DB_PATH); } catch (_) {}
    }
    // Initialize SQLite DB
    const db = initDb(DB_PATH);
    const setupAdminCleanup = cleanupSetupAdminMusicState(db);
    _routeCtx.db = db;
    // Build the playlist builder option lists off-thread so the first page view doesn't scan the library.
    warmPlaylistBuilderOptions(db);
    _routeCtx.recommendationService = createRecommendationService(_routeCtx);
    _routeCtx.lidarrService = createLidarrService(_routeCtx);
    _routeCtx.playlistService = createPlaylistService(_routeCtx);
    _routeCtx.trackEnrichmentService = createTrackEnrichmentService(_routeCtx);
    _routeCtx.spotifyService = createSpotifyService(_routeCtx);
    _routeCtx.youtubeService = createYouTubeService(_routeCtx);
    _routeCtx.tidalService = createTidalService(_routeCtx);

    // Middleware: redirect Plex users who haven't completed the personal wizard.
    // Locally created Curatorr users can still launch it manually if they want.
    _routeCtx.requireUserWizardComplete = (req, res, next) => {
      if (!req.session?.user) return next();
      const source = String(req.session.user.source || '').trim().toLowerCase();
      const msType = String(loadConfig()?.mediaServer?.type || 'plex').toLowerCase();
      const isMediaServerUser = source === 'plex' || source === msType;
      if (!isMediaServerUser) return next();
      const userId = req.session.user.username;
      const prefs = getUserPreferences(db, userId);
      if (!prefs.userWizardCompleted) return res.redirect('/wizard/user');
      return next();
    };

    // Ensure Ed25519 keypair for Plex OAuth
    await ensureKeypair();

    // Load persisted logs
    loadLogsFromDisk(resolveLogSettings(loadConfig()));
    ensureWebhookSharedSecret();
    if (
      Number(setupAdminCleanup?.dbCleanup?.totalChanges || 0) > 0
      || (setupAdminCleanup?.removedTokenAliases || []).length
      || (setupAdminCleanup?.removedPlexLoginAliases || []).length
    ) {
      pushLog({
        level: 'info',
        app: 'system',
        action: 'setup_admin.cleanup',
        message: `Cleaned stale setup-admin music data (${Number(setupAdminCleanup?.dbCleanup?.totalChanges || 0)} row${Number(setupAdminCleanup?.dbCleanup?.totalChanges || 0) === 1 ? '' : 's'})`,
        meta: {
          userIds: setupAdminCleanup?.dbCleanup?.userIds || [],
          tableCounts: setupAdminCleanup?.dbCleanup?.tableCounts || {},
          removedTokenAliases: setupAdminCleanup?.removedTokenAliases || [],
          removedPlexLoginAliases: setupAdminCleanup?.removedPlexLoginAliases || [],
        },
      });
    }

    // Create job service and start scheduled jobs (if wizard is complete)
    const _jobFunctions = {
      masterTrackRefresh: () => refreshMasterTrackCache(_routeCtx),
      smartPlaylistSync: async () => {
        // better-sqlite3 is synchronous, so each playlist build (full-library scans +
        // per-track filtering) blocks Node's single thread. Without yielding, a server
        // with several users/playlists keeps the event loop busy long enough that the
        // HTTP healthcheck times out and the container is marked unhealthy (and may be
        // restarted by deunhealth / orchestrators mid-run). Yield to the event loop
        // after every build so healthchecks and the UI stay responsive during a sync.
        const yieldToLoop = () => new Promise((resolve) => setImmediate(resolve));
        const currentConfig = loadConfig();
        const userIds = getScheduledPlaylistUserIds(db, currentConfig);
        const failures = [];
        let syncedPersonal = 0;
        const isPersonalPlaylistDue = (schedule, generated) => {
          const normalized = String(schedule || 'daily').trim().toLowerCase();
          if (normalized === 'manual') return false;
          const lastBuiltAt = Number(generated?.lastBuiltAt || 0);
          if (!lastBuiltAt) return true;
          const age = Date.now() - lastBuiltAt;
          if (normalized === 'weekly') return age >= 7 * 24 * 60 * 60 * 1000;
          return age >= 24 * 60 * 60 * 1000;
        };
        for (const userId of userIds) {
          const prefs = getUserPreferences(db, userId);
          if (prefs.userWizardCompleted) {
            await rebuildSmartPlaylist(_routeCtx, userId);
            await yieldToLoop();
            const _sp = loadConfig().smartPlaylist || {};
            if (_sp.enableCrescive !== false) { await _routeCtx.playlistService.syncCrescive(userId).catch(() => {}); await yieldToLoop(); }
            if (_sp.enableCurative !== false) { await _routeCtx.playlistService.syncCurative(userId).catch(() => {}); await yieldToLoop(); }
            await _routeCtx.playlistService.syncLastfmStations(userId).catch(() => {});
            await _routeCtx.playlistService.syncListenbrainzPlaylists(userId).catch(() => {});
            await _routeCtx.refreshScheduledImportedPlaylistsForUser?.(userId).catch(() => {});
            await yieldToLoop();
            const regularGlobal = (loadConfig().globalPlaylists || []).filter((p) => p.enabled && !p.rules?.blendUsers?.length);
            for (const gp of regularGlobal) {
              await _routeCtx.playlistService.syncGlobalPlaylist(userId, gp).catch(() => {});
              await yieldToLoop();
            }
          }
          const generated = listUserGeneratedPlaylists(db, userId, { activeOnly: false });
          const generatedByKey = new Map(generated.map((entry) => [entry.playlistKey, entry]));
          // Combined playlists go last so they draw on freshly rebuilt sources.
          const personalPlaylists = listUserPersonalPlaylists(db, userId)
            .filter((p) => p.enabled)
            .sort((a, b) => Number(Boolean(a.rules?.combined)) - Number(Boolean(b.rules?.combined)));
          for (const pp of personalPlaylists) {
            const playlistKey = `personal:${pp.id}`;
            const existing = generatedByKey.get(playlistKey);
            if (existing?.active === false) continue;
            const schedule = pp.rules?.rebuildSchedule || 'daily';
            if (!isPersonalPlaylistDue(schedule, existing)) continue;
            try {
              await _routeCtx.playlistService.syncPersonalPlaylist(userId, pp, { trigger: 'auto' });
              syncedPersonal++;
            } catch (err) {
              const message = `Personal playlist "${pp.name || pp.id}" sync failed for ${userId}: ${safeMessage(err)}`;
              failures.push(message);
              pushLog({ level: 'warn', app: 'playlist', action: 'personal.sync-error', message });
            }
            await yieldToLoop();
          }
        }
        // Blend playlists: sync only for the users they were built from, not the whole server
        const blendGlobal = (loadConfig().globalPlaylists || []).filter((p) => p.enabled && p.rules?.blendUsers?.length);
        for (const gp of blendGlobal) {
          for (const blendUserId of gp.rules.blendUsers) {
            if (isSetupAdminOnlyIdentity(loadConfig(), blendUserId)) continue;
            await _routeCtx.playlistService.syncGlobalPlaylist(blendUserId, gp).catch(() => {});
            await yieldToLoop();
          }
        }
        if (failures.length) {
          throw new Error(`Smart playlist sync failed for ${failures.length} personal playlist(s): ${failures.slice(0, 3).join('; ')}`);
        }
        return { message: `Synced ${syncedPersonal} personal playlist${syncedPersonal === 1 ? '' : 's'}` };
      },
      tautulliDailySync: (options) => runTautulliDailySync(_routeCtx, options),
      plexHistorySync: (options) => runPlexHistorySync(_routeCtx, options),
      plexRatingSync: () => runPlexRatingSync(_routeCtx),
      lidarrReviewArtists: async () => {
        await _routeCtx.lidarrService?.markExistingLidarrArtists();
        await _routeCtx.lidarrService?.autoQueueSuggestedArtists({ perUserLimit: 1 });
        return _routeCtx.lidarrService?.reviewDueArtists({ limit: 20 });
      },
      lidarrProcessQueue: () => _routeCtx.lidarrService?.processQueuedRequests({ limit: 10 }),
      playlistWatchFolder: () => _routeCtx.scanPlaylistWatchFolder?.(),
      lidarrRetryFailed: async () => {
        const MAX_RETRIES = 3;
        const STUCK_PROCESSING_MS = 60 * 60 * 1000; // 1 hour
        const now = Date.now();
        const currentConfig = loadConfig();
        const userIds = getAllUserIds(db).filter((userId) => !isSetupAdminOnlyIdentity(currentConfig, userId));
        let requeued = 0;
        let unstuck = 0;
        let collapsed = 0;
        for (const userId of userIds) {
          // Reset requests stuck in processing for over an hour
          const processing = listLidarrRequests(db, userId, { statuses: ['processing'], limit: 100 });
          for (const req of processing) {
            if (now - Number(req.updatedAt || req.createdAt || 0) > STUCK_PROCESSING_MS) {
              try {
                updateLidarrRequest(db, req.id, { status: 'queued' }, userId);
                unstuck++;
              } catch (err) {
                // A queued row already covers this artist/album — draining the
                // stuck processing dupe keeps the unique index (and the job) intact.
                try { removeQueuedLidarrRequest(db, req.id, userId); collapsed++; } catch (_) {}
                pushLog({ level: 'warn', app: 'lidarr', action: 'retry.unstick-conflict', message: `Dropped duplicate stuck processing request ${req.id}: ${safeMessage(err)}` });
              }
            }
          }
          // Re-queue failed requests (dedup-aware, constraint-safe) under the retry limit.
          // Duplicate failed rows for the same artist/album used to throw a UNIQUE
          // constraint error here and permanently wedge the job (issue #142).
          try {
            const res = requeueFailedLidarrRequests(db, userId, { maxRetries: MAX_RETRIES, now });
            requeued += res.requeued;
            collapsed += res.collapsed;
          } catch (err) {
            pushLog({ level: 'warn', app: 'lidarr', action: 'retry.requeue-error', message: `Retry re-queue failed for ${userId}: ${safeMessage(err)}` });
          }
        }
        return { requeued, unstuck, collapsed };
      },
      dailyMixSync: async () => {
        const currentConfig = loadConfig();
        const userIds = getScheduledPlaylistUserIds(db, currentConfig);
        const smartPlaylistConfig = loadConfig().smartPlaylist || {};
        const failures = [];
        let synced = 0;
        for (const userId of userIds) {
          const prefs = getUserPreferences(db, userId);
          const generated = listUserGeneratedPlaylists(db, userId, { activeOnly: false });
          const dailyMix = generated.find((entry) => entry.playlistKey === 'daily-mix');
          const curatorr = generated.find((entry) => entry.playlistKey === 'curatorr');
          const hasBuiltInPlaylist = Boolean(
            (dailyMix && dailyMix.active !== false)
            || (curatorr && curatorr.active !== false),
          );
          if (!prefs.userWizardCompleted && !hasBuiltInPlaylist) continue;
          if (smartPlaylistConfig.enableDailyMix !== false && dailyMix?.active !== false && (prefs.userWizardCompleted || dailyMix)) {
            try {
              await _routeCtx.playlistService.syncDailyMix(userId, { trigger: 'auto' });
              synced++;
            } catch (err) {
              const message = `Daily Mix sync failed for ${userId}: ${safeMessage(err)}`;
              failures.push(message);
              pushLog({ level: 'warn', app: 'playlist', action: 'daily-mix.sync-error', message });
            }
          }
          if (smartPlaylistConfig.enableCuratorr !== false && curatorr?.active !== false && (prefs.userWizardCompleted || curatorr)) {
            try {
              await _routeCtx.playlistService.syncCuratorr(userId, { trigger: 'auto' });
              synced++;
            } catch (err) {
              const message = `Curatorr playlist sync failed for ${userId}: ${safeMessage(err)}`;
              failures.push(message);
              pushLog({ level: 'warn', app: 'playlist', action: 'curatorr.sync-error', message });
            }
          }
        }
        if (failures.length) {
          throw new Error(`Rotating playlist sync failed for ${failures.length} playlist(s): ${failures.slice(0, 3).join('; ')}`);
        }
        return { message: `Synced ${synced} rotating playlist${synced === 1 ? '' : 's'}` };
      },
      trackEnrichmentSync: () => _routeCtx.trackEnrichmentService?.runSync(),
      trackPlexLoudnessSync: () => _routeCtx.trackEnrichmentService?.runPlexLoudnessSync(),
      trackFeatureImportSync: () => _routeCtx.trackEnrichmentService?.importFeatureManifest({
        manifestPath: loadConfig().analysis?.featuresImportPath,
      }),
      trackAnalysisPipeline: () => _routeCtx.trackEnrichmentService?.runAutomatedAnalysis({
        manifestPath: loadConfig().analysis?.featuresImportPath,
        resultsPath: loadConfig().analysis?.analyzerResultsPath,
        analyzerMode: loadConfig().analysis?.analyzerMode,
        command: loadConfig().analysis?.analyzerCommand,
        workingDir: loadConfig().analysis?.analyzerWorkingDir,
        analyzerPythonBin: loadConfig().analysis?.analyzerPythonBin,
        analyzerSidecarUrl: loadConfig().analysis?.analyzerSidecarUrl,
        inputFormat: loadConfig().analysis?.analyzerInputFormat,
        overwriteExisting: loadConfig().analysis?.analyzerOverwriteExisting,
        chunkSize: loadConfig().analysis?.analyzerChunkSize || 0,
        chunkDelayMs: loadConfig().analysis?.analyzerChunkDelayMs || 0,
        trackDelayMs: loadConfig().analysis?.analyzerTrackDelayMs || 0,
      }),
      lastfmTagSync: () => syncLastfmTags(_routeCtx),
      lastfmHistorySync: () => runLastfmHistorySync(_routeCtx),
      lastfmHistoryBackfill: () => runLastfmHistoryBackfill(_routeCtx),
      suggestionRebuild: async () => {
        const currentConfig = loadConfig();
        const userIds = getAllUserIds(db).filter((userId) => !isSetupAdminOnlyIdentity(currentConfig, userId));
        let rebuilt = 0;
        for (const userId of userIds) {
          const prefs = getUserPreferences(db, userId);
          if (!prefs?.userWizardCompleted) continue;
          await _routeCtx.recommendationService?.rebuildSuggestionsForUser(userId, { artistLimit: 16 }).catch(() => {});
          rebuilt++;
        }
        return { message: `Rebuilt suggestions for ${rebuilt} user(s)` };
      },
    };
    _routeCtx.jobService = createJobService(_routeCtx, _jobFunctions);

    // Register all routes
    registerApiUtil(app, _routeCtx);
    registerAuth(app, _routeCtx);
    registerApiPlex(app, _routeCtx);
    registerWizard(app, _routeCtx);
    registerPages(app, _routeCtx);
    registerApiMusic(app, _routeCtx);
    registerPlayer(app, _routeCtx);
    registerAcquisition(app, _routeCtx);
    registerPlaylistBackup(app, _routeCtx);
    registerInstallationBackup(app,{requireActualAdmin,service:installationBackups,isBusy:()=>Object.values(_routeCtx.jobService?.getStatus()||{}).some(j=>j.isRunning)||_routeCtx.jobService?.getSequenceStatus()?.running===true});
    registerWebhooks(app, _routeCtx);
    registerSettings(app, _routeCtx);

    // 404 handler
    app.use((req, res) => {
      if (req.path.startsWith('/api/')) return res.status(404).json({ error: 'Not found.' });
      return res.status(404).render('error', { title: 'Not Found', message: 'Page not found.', status: 404 });
    });

    // Error handler
    app.use((err, req, res, _next) => {
      pushLog({ level: 'error', app: 'system', action: 'unhandled', message: safeMessage(err) });
      if (req.path.startsWith('/api/')) return res.status(500).json({ error: 'Internal server error.' });
      return res.status(500).render('error', { title: 'Error', message: 'An unexpected error occurred.', status: 500 });
    });

    started = true;
  }

  await new Promise((resolve, reject) => {
    const listener = app.listen(PORT, () => {
      const config = loadConfig();
      console.log(`[curatorr] ${normalizeVersionTag(APP_VERSION) || APP_VERSION} listening on port ${PORT}`);
      console.log(`[curatorr] Base URL: ${BASE_URL}`);
      if (!config?.wizard?.completed) {
        console.log('[curatorr] Setup wizard not complete — visit /wizard to get started.');
      }
      if (LOCAL_AUTH_MIN_PASSWORD < 12 && (TRUST_PROXY_ENABLED || process.env.COOKIE_SECURE === 'true')) {
        console.warn(`[security] LOCAL_AUTH_MIN_PASSWORD is set to ${LOCAL_AUTH_MIN_PASSWORD} but TRUST_PROXY or COOKIE_SECURE is enabled, suggesting this instance may be internet-facing. Consider raising LOCAL_AUTH_MIN_PASSWORD to at least 12.`);
      }
      resolve();
    });
    listener.on('error', reject);
    server = listener;
  });

  // Start background job timers after the server is already accepting connections.
  // Do not run jobs immediately on container start; NAS installs can become sluggish
  // if playlist/cache work begins while the app is still warming up. catchUp:true runs
  // jobs that are overdue (their interval elapsed while the process was down/restarting)
  // on a staggered delay, so long-interval jobs aren't starved by frequent restarts.
  const config0 = loadConfig();
  if (config0.wizard?.completed && parseEnvFlag(process.env.CURATORR_BACKGROUND_JOBS, true)) {
    _routeCtx.jobService.startAll({
      runImmediately: false,
      catchUp: true,
    });
    // Music Assistant is an additive play source (no-op unless enabled in settings).
    startMusicAssistant(_routeCtx);
  }

  return server;
}

export async function stop() {
  stopMusicAssistant();
  if (!server) return;
  server.closeAllConnections();
  await new Promise((resolve, reject) => {
    server.close((err) => (err ? reject(err) : resolve()));
  });
  server = null;
}

function gracefulShutdown(signal) {
  console.log(`[curatorr] Received ${signal}, shutting down…`);
  stop().catch(() => {}).finally(() => {
    try {
      // Checkpoint and truncate the WAL before exit so the next startup is fast.
      const db = _routeCtx.db;
      if (db && db.open) {
        db.pragma('wal_checkpoint(TRUNCATE)');
        db.close();
      }
    } catch (_err) {}
    process.exit(0);
  });
}

process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
process.on('SIGINT', () => gracefulShutdown('SIGINT'));

if (process.env.CURATORR_DISABLE_AUTOSTART !== '1') {
  start().catch((err) => {
    console.error('[curatorr] Fatal startup error:', err);
    // In Electron context, process.exit() kills the whole app before the tray
    // is created. Throw instead so the desktop wrapper can catch and show a dialog.
    if (process.versions.electron) throw err;
    process.exit(1);
  });
}
