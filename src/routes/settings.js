import {samplePlaylistPreview} from '../services/playlist-preview-sample.js';
import crypto from 'crypto';
import { dedupeMasterArtistNames, getUserPreferences, saveUserPreferences, updateLastfmBackfillCursor, PRESET_VALUES, previewGlobalPlaylist, getAllUserIds, listPlaylistWatchFiles, getMasterTracks, getDistinctLibraryKeys, TRACK_RATING_FILTER_VALUES } from '../db.js';
import { getPlaylistBuilderOptions } from '../services/playlist-builder-options.js';
import { applyFeaturePresetFilters, applyTrackFiltersWithReport } from '../services/playlists.js';
import { JOB_DEFS, JOB_GROUPS, buildJobRunSequence, resolveJobAvailability } from '../services/jobs.js';
import { clearLastfmKeyRejection } from '../services/lastfm-api.js';
import { normalizePlaylistWatchConfig } from '../services/playlist-watch-folder.js';
import { parsePlaylistArtworkDataUrl, savePlaylistArtworkBuffer, SYSTEM_PLAYLIST_ARTWORK_TYPES } from '../services/playlist-artwork.js';
import { pruneDeselectedPlexLibraries } from '../services/plex-library-cleanup.js';
import { runLastfmHistoryBackfillForUser } from '../services/lastfm-backfill.js';
import * as jellyfinAdapter from '../services/media-servers/jellyfin.js';
import * as navidromeAdapter from '../services/media-servers/navidrome.js';
import * as embyAdapter from '../services/media-servers/emby.js';
import { buildBlendableUsers } from './pages.js';
import {
  getMaConfig,
  getMusicAssistantStatus,
  probeMusicAssistant,
  restartMusicAssistant,
} from '../services/music-assistant/index.js';
import { normalizeMusicAssistantUrl } from '../services/music-assistant/client.js';

// Settings routes — GET /settings and all POST /settings/*

const DEFAULT_LASTFM_REGION = 'united kingdom';
const DEFAULT_ANALYSIS_FEATURES_PATH = '/app/data/track-features.json';
const DEFAULT_ANALYSIS_RESULTS_PATH = '/app/data/track-features.results.json';
const DEFAULT_ANALYSIS_SIDECAR_URL = 'http://127.0.0.1:8765';
const LEGACY_ANALYSIS_FEATURES_PATH = '/data/track-features.json';
const LEGACY_ANALYSIS_RESULTS_PATH = '/data/track-features.results.json';
const PLAYLIST_FEATURE_PRESETS = ['none', 'club', 'driving', 'workout', 'chill', 'harmonic', 'wakeup', 'downtempo'];
const CAMELOT_MODES = ['exact', 'adjacent', 'relative', 'harmonic'];
const PLAYLIST_SORT_VALUES = ['default', 'source', 'ratingCount', 'tierWeight', 'playCount', 'libraryAddedDesc', 'releaseDateDesc', 'random', 'bpmAsc', 'bpmDesc', 'energyAsc', 'energyDesc', 'danceabilityDesc', 'camelot', 'djFlow'];
const PLAYLIST_FINAL_ORDERING_VALUES = ['none', 'plexSonic', 'loudness', 'plexSonicLoudness'];
const PLAYLIST_ALBUM_POPULARITY_VALUES = ['all', 'top3Only', 'excludeTop3'];
const PLAYLIST_POPULARITY_VALUES = ['all', 'top50', 'top25', 'top10', 'top5', 'custom'];
const PLAYLIST_LAST_PLAYED_MODES = ['any', 'within', 'notWithin', 'never'];
const JOB_INTERVAL_MAX_MINUTES = 10080;
const OAUTH_PENDING_MAX_AGE_MS = 10 * 60 * 1000;

function normaliseTriStateInput(value) {
  if (!value) return { include: [], exclude: [], includeMode: 'any' };
  if (Array.isArray(value)) return { include: value.filter(Boolean), exclude: [], includeMode: 'any' };
  return {
    include: Array.isArray(value.include) ? value.include.filter(Boolean) : [],
    exclude: Array.isArray(value.exclude) ? value.exclude.filter(Boolean) : [],
    includeMode: value.includeMode === 'all' ? 'all' : 'any',
  };
}

// Playlist rule userRatings: '1'..'5' stars and 'unrated' only.
function normaliseRatingTriStateInput(value) {
  const triState = normaliseTriStateInput(value);
  const allowed = (list) => [...new Set(list.map(String).filter((v) => TRACK_RATING_FILTER_VALUES.includes(v)))];
  return { include: allowed(triState.include), exclude: allowed(triState.exclude), includeMode: 'any' };
}

function buildPlaylistPreviewSnapshot(db, userId, rules, trackFilters, smartSettings, options = {}) {
  const duplicateLimit = Math.max(0, Math.min(10000, Number(options.dedupeReportLimit || 0) || 0));
  const filterResult = trackFilters
    ? applyTrackFiltersWithReport(getMasterTracks(db), trackFilters, { duplicateLimit })
    : { tracks: getMasterTracks(db), duplicateCount: 0, duplicateMatches: [] };
  const baseTracks = filterResult.tracks;
  const filteredTracks = applyFeaturePresetFilters(baseTracks, rules || {});
  const result = previewGlobalPlaylist(db, rules || {}, userId, smartSettings || {}, filteredTracks);
  return {
    counts: result.forUser || result.average || {
      artistCount: 0,
      trackCount: 0,
      eligibleArtistCount: 0,
      eligibleTrackCount: 0,
    },
    featureTrackCount: filteredTracks.length,
    dedupeDuplicateCount: filterResult.duplicateCount || 0,
    dedupeDuplicateMatches: filterResult.duplicateMatches || [],
  };
}

const LASTFM_REGION_NAMES = [
  'afghanistan',
  'albania',
  'algeria',
  'andorra',
  'angola',
  'antigua and barbuda',
  'argentina',
  'armenia',
  'australia',
  'austria',
  'azerbaijan',
  'bahamas',
  'bahrain',
  'bangladesh',
  'barbados',
  'belarus',
  'belgium',
  'belize',
  'benin',
  'bhutan',
  'bolivia',
  'bosnia and herzegovina',
  'botswana',
  'brazil',
  'brunei',
  'bulgaria',
  'burkina faso',
  'burundi',
  'cabo verde',
  'cambodia',
  'cameroon',
  'canada',
  'central african republic',
  'chad',
  'chile',
  'china',
  'colombia',
  'comoros',
  'congo',
  'costa rica',
  'croatia',
  'cuba',
  'cyprus',
  'czechia',
  'democratic republic of the congo',
  'denmark',
  'djibouti',
  'dominica',
  'dominican republic',
  'ecuador',
  'egypt',
  'el salvador',
  'equatorial guinea',
  'eritrea',
  'estonia',
  'eswatini',
  'ethiopia',
  'fiji',
  'finland',
  'france',
  'gabon',
  'gambia',
  'georgia',
  'germany',
  'ghana',
  'greece',
  'grenada',
  'guatemala',
  'guinea',
  'guinea-bissau',
  'guyana',
  'haiti',
  'honduras',
  'hong kong',
  'hungary',
  'iceland',
  'india',
  'indonesia',
  'iran',
  'iraq',
  'ireland',
  'israel',
  'italy',
  'jamaica',
  'japan',
  'jordan',
  'kazakhstan',
  'kenya',
  'kiribati',
  'kuwait',
  'kyrgyzstan',
  'laos',
  'latvia',
  'lebanon',
  'lesotho',
  'liberia',
  'libya',
  'liechtenstein',
  'lithuania',
  'luxembourg',
  'madagascar',
  'malawi',
  'malaysia',
  'maldives',
  'mali',
  'malta',
  'marshall islands',
  'mauritania',
  'mauritius',
  'mexico',
  'micronesia',
  'moldova',
  'monaco',
  'mongolia',
  'montenegro',
  'morocco',
  'mozambique',
  'myanmar',
  'namibia',
  'nauru',
  'nepal',
  'netherlands',
  'new zealand',
  'nicaragua',
  'niger',
  'nigeria',
  'north korea',
  'north macedonia',
  'norway',
  'oman',
  'pakistan',
  'palau',
  'palestine',
  'panama',
  'papua new guinea',
  'paraguay',
  'peru',
  'philippines',
  'poland',
  'portugal',
  'qatar',
  'romania',
  'russia',
  'rwanda',
  'saint kitts and nevis',
  'saint lucia',
  'saint vincent and the grenadines',
  'samoa',
  'san marino',
  'sao tome and principe',
  'saudi arabia',
  'senegal',
  'serbia',
  'seychelles',
  'sierra leone',
  'singapore',
  'slovakia',
  'slovenia',
  'solomon islands',
  'somalia',
  'south africa',
  'south korea',
  'south sudan',
  'spain',
  'sri lanka',
  'sudan',
  'suriname',
  'sweden',
  'switzerland',
  'syria',
  'taiwan',
  'tajikistan',
  'tanzania',
  'thailand',
  'timor-leste',
  'togo',
  'tonga',
  'trinidad and tobago',
  'tunisia',
  'turkiye',
  'turkmenistan',
  'tuvalu',
  'uganda',
  'ukraine',
  'united arab emirates',
  'united kingdom',
  'united states',
  'uruguay',
  'uzbekistan',
  'vanuatu',
  'vatican city',
  'venezuela',
  'vietnam',
  'yemen',
  'zambia',
  'zimbabwe',
];

function titleCaseWords(value) {
  return String(value || '')
    .split(/\s+/)
    .filter(Boolean)
    .map((word) => word.charAt(0).toUpperCase() + word.slice(1))
    .join(' ');
}

function buildLastfmRegionOptions(selectedValue = DEFAULT_LASTFM_REGION) {
  const selected = String(selectedValue || DEFAULT_LASTFM_REGION).trim().toLowerCase() || DEFAULT_LASTFM_REGION;
  const options = new Map(
    LASTFM_REGION_NAMES.map((value) => [value, titleCaseWords(value)])
  );
  if (selected && !options.has(selected)) options.set(selected, titleCaseWords(selected));
  return [...options.entries()]
    .map(([value, label]) => ({ value, label }))
    .sort((a, b) => a.label.localeCompare(b.label));
}

function normalizeAnalysisSettings(rawAnalysis = {}) {
  const featuresImportPathRaw = String(rawAnalysis?.featuresImportPath || '').trim();
  const analyzerResultsPathRaw = String(rawAnalysis?.analyzerResultsPath || '').trim();
  const analyzerCommand = String(rawAnalysis?.analyzerCommand || '').trim();
  const analyzerSidecarUrl = String(rawAnalysis?.analyzerSidecarUrl || '').trim() || DEFAULT_ANALYSIS_SIDECAR_URL;
  const analyzerModeRaw = String(rawAnalysis?.analyzerMode || '').trim().toLowerCase();
  const isLegacyDockerPath = (
    featuresImportPathRaw === LEGACY_ANALYSIS_FEATURES_PATH
    || analyzerResultsPathRaw === LEGACY_ANALYSIS_RESULTS_PATH
  );
  let analyzerMode = ['sidecar', 'custom'].includes(analyzerModeRaw)
    ? analyzerModeRaw
    : '';
  if (analyzerModeRaw === 'builtin') analyzerMode = 'sidecar';
  if (!analyzerMode) analyzerMode = analyzerCommand ? 'custom' : 'sidecar';
  if (analyzerMode === 'custom' && !analyzerCommand) analyzerMode = 'sidecar';
  return {
    ...rawAnalysis,
    featuresImportPath: (
      !featuresImportPathRaw
      || featuresImportPathRaw === LEGACY_ANALYSIS_FEATURES_PATH
    ) ? DEFAULT_ANALYSIS_FEATURES_PATH : featuresImportPathRaw,
    analyzerResultsPath: (
      !analyzerResultsPathRaw
      || analyzerResultsPathRaw === LEGACY_ANALYSIS_RESULTS_PATH
    ) ? DEFAULT_ANALYSIS_RESULTS_PATH : analyzerResultsPathRaw,
    analyzerMode,
    analyzerCommand,
    analyzerWorkingDir: String(rawAnalysis?.analyzerWorkingDir || '').trim(),
    analyzerPythonBin: String(rawAnalysis?.analyzerPythonBin || 'python3').trim() || 'python3',
    analyzerSidecarUrl,
    analyzerInputFormat: ['auto', 'json', 'csv'].includes(String(rawAnalysis?.analyzerInputFormat || '').trim().toLowerCase())
      ? String(rawAnalysis?.analyzerInputFormat || '').trim().toLowerCase()
      : 'auto',
    analyzerOverwriteExisting: Boolean(rawAnalysis?.analyzerOverwriteExisting),
    analyzerChunkSize: Math.max(0, Math.floor(Number(rawAnalysis?.analyzerChunkSize) || 0)),
    analyzerChunkDelayMs: Math.max(0, Math.floor(Number(rawAnalysis?.analyzerChunkDelayMs) || 0)),
    analyzerTrackDelayMs: Math.max(0, Math.floor(Number(rawAnalysis?.analyzerTrackDelayMs) || 0)),
  };
}

function parseNullableNumber(value) {
  if (value === '' || value == null) return null;
  const num = Number(value);
  return Number.isFinite(num) ? num : null;
}

function parseNullableDayCount(value) {
  const num = parseNullableNumber(value);
  if (!Number.isFinite(num)) return null;
  return Math.max(1, Math.round(num));
}

function parseNullablePlayCount(value) {
  const num = parseNullableNumber(value);
  if (!Number.isFinite(num)) return null;
  return Math.max(0, Math.round(num));
}

function normalizePlaylistFeaturePreset(value) {
  const raw = String(value || '').trim().toLowerCase();
  return PLAYLIST_FEATURE_PRESETS.includes(raw) ? raw : 'none';
}

function buildPlaylistFeatureRuleConfig(input = {}) {
  return {
    albumPopularityMode: PLAYLIST_ALBUM_POPULARITY_VALUES.includes(String(input.albumPopularityMode || '').trim())
      ? String(input.albumPopularityMode).trim()
      : 'all',
    popularityMode: PLAYLIST_POPULARITY_VALUES.includes(String(input.popularityMode || '').trim())
      ? String(input.popularityMode).trim()
      : 'all',
    popularityPercent: parseNullableNumber(input.popularityPercent),
    featurePreset: normalizePlaylistFeaturePreset(input.featurePreset),
    bpmMin: parseNullableNumber(input.bpmMin),
    bpmMax: parseNullableNumber(input.bpmMax),
    energyMin: parseNullableNumber(input.energyMin),
    energyMax: parseNullableNumber(input.energyMax),
    danceabilityMin: parseNullableNumber(input.danceabilityMin),
    danceabilityMax: parseNullableNumber(input.danceabilityMax),
    camelotFocus: String(input.camelotFocus || '').trim().toUpperCase(),
    camelotMode: CAMELOT_MODES.includes(String(input.camelotMode || '').trim()) ? String(input.camelotMode).trim() : 'exact',
    seasonalGenres: Array.isArray(input.seasonalGenres) ? input.seasonalGenres.map(String).filter(Boolean) : [],
    seasonalKeywords: Array.isArray(input.seasonalKeywords) ? input.seasonalKeywords.map(String).filter(Boolean) : [],
    seasonalExcludeGenres: Array.isArray(input.seasonalExcludeGenres) ? input.seasonalExcludeGenres.map(String).filter(Boolean) : [],
    seasonalExcludeKeywords: Array.isArray(input.seasonalExcludeKeywords) ? input.seasonalExcludeKeywords.map(String).filter(Boolean) : [],
    seasonalGenresMode: String(input.seasonalGenresMode || '').trim() === 'all' ? 'all' : 'any',
    seasonalKeywordsMode: String(input.seasonalKeywordsMode || '').trim() === 'all' ? 'all' : 'any',
    lastPlayedMode: PLAYLIST_LAST_PLAYED_MODES.includes(String(input.lastPlayedMode || '').trim())
      ? String(input.lastPlayedMode).trim()
      : 'any',
    lastPlayedDays: parseNullableDayCount(input.lastPlayedDays),
    playCountMin: parseNullablePlayCount(input.playCountMin),
    playCountMax: parseNullablePlayCount(input.playCountMax),
    libraryAddedMode: ['within','notWithin'].includes(String(input.libraryAddedMode||'')) ? String(input.libraryAddedMode) : 'any',
    libraryAddedDays: parseNullableDayCount(input.libraryAddedDays),
    releaseYearMin: parseNullableNumber(input.releaseYearMin),
    releaseYearMax: parseNullableNumber(input.releaseYearMax),
    releaseDateAfter: String(input.releaseDateAfter||'').trim(),
    releaseDateBefore: String(input.releaseDateBefore||'').trim(),
    releaseDateMode: ['within','notWithin'].includes(String(input.releaseDateMode||'')) ? String(input.releaseDateMode) : 'any',
    releaseDateDays: parseNullableDayCount(input.releaseDateDays),
    excludeSkipLimited: input.excludeSkipLimited === true || input.excludeSkipLimited === 'true' || input.excludeSkipLimited === '1',
  };
}

function normalizeArtworkMode(value) {
  const raw = String(value || '').trim().toLowerCase();
  return ['auto', 'preserve', 'custom'].includes(raw) ? raw : 'auto';
}

function normalizePlaylistArtworkState(value = {}) {
  return {
    mode: normalizeArtworkMode(value?.mode || value?.artworkMode || 'auto'),
    customArtworkAsset: String(value?.customArtworkAsset || '').trim(),
    preservedArtworkAsset: String(value?.preservedArtworkAsset || '').trim(),
  };
}

function parsePlaylistArtworkInput(rawArtwork, fallbackArtwork = {}) {
  const fallback = normalizePlaylistArtworkState(fallbackArtwork);
  if (rawArtwork === undefined) return fallback;
  if (!rawArtwork || typeof rawArtwork !== 'object') return { mode: 'auto', customArtworkAsset: '', preservedArtworkAsset: '' };
  const mode = normalizeArtworkMode(rawArtwork.mode || rawArtwork.artworkMode || fallback.mode || 'auto');
  let customArtworkAsset = String(rawArtwork.customArtworkAsset || fallback.customArtworkAsset || '').trim();
  let preservedArtworkAsset = String(rawArtwork.preservedArtworkAsset || fallback.preservedArtworkAsset || '').trim();

  if (rawArtwork.customArtworkData !== undefined) {
    const artworkData = String(rawArtwork.customArtworkData || '').trim();
    if (!artworkData) {
      customArtworkAsset = '';
    } else {
      const parsed = parsePlaylistArtworkDataUrl(artworkData);
      if (!parsed.ok) throw new Error(parsed.error || 'Artwork image is invalid.');
      const saved = savePlaylistArtworkBuffer(parsed.buffer, parsed.ext, rawArtwork.nameHint || 'playlist', 'custom');
      if (!saved) throw new Error('Artwork image could not be saved.');
      customArtworkAsset = saved;
    }
  }

  if (mode === 'auto') preservedArtworkAsset = '';
  if (mode === 'custom' && !customArtworkAsset) throw new Error('Custom artwork is required.');
  return {
    mode,
    customArtworkAsset,
    preservedArtworkAsset,
  };
}

export function registerSettings(app, ctx) {
  const {
    requireUser,
    requireAdmin,
    requireSettingsAdmin,
    loadConfig,
    saveConfig,
    LOG_BUFFER,
    applyLogRetention,
    persistLogsToDisk,
    resolveLogSettings,
    resolveLocalUsers,
    serializeLocalUsers,
    findLocalUserIndex,
    hashPassword,
    validateLocalPasswordStrength,
    normalizeBaseUrl,
    normalizeIdentityList,
    normalizeLidarrAutomationScope,
    resolveLidarrAutomationSettings,
    isValidEmail,
    getEffectiveRole,
    getActualRole,
    pushLog,
    safeMessage,
    parseUserAvatarDataUrl,
    saveCustomUserAvatar,
    normalizeStoredAvatarPath,
    USER_AVATAR_BASE,
    normalizeVersionTag,
    APP_VERSION,
    SERVER_TIME_ZONE,
    loadSettingsReleases,
    DATA_DIR,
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
    parsePlexUsers,
    fetchPlexUser,
    fetchPlexHomeUsers,
    fetchPlexMusicLibraries,
    buildAppApiUrl,
    buildConfiguredWebhookUrl,
    getWebhookSharedSecret,
    LOCAL_AUTH_MIN_PASSWORD,
    db,
    jobService,
    makeGlobalPlaylistId,
    DEFAULT_SMART_PLAYLIST_SETTINGS,
    playlistService,
    resolvePublicBaseUrl,
    spotifyService,
    tidalService,
    lidarrService,
  } = ctx;
  const pendingOAuth = new Map();

  function prunePendingOAuth(now = Date.now()) {
    for (const [state, entry] of pendingOAuth) {
      if (now - Number(entry?.createdAt || 0) > OAUTH_PENDING_MAX_AGE_MS) pendingOAuth.delete(state);
    }
  }

  function rememberPendingOAuth(entry) {
    const state = String(entry?.state || '').trim();
    if (!state) return;
    prunePendingOAuth();
    pendingOAuth.set(state, {
      ...entry,
      state,
      createdAt: Number(entry?.createdAt || Date.now()),
    });
  }

  function consumePendingOAuth(state, provider) {
    const key = String(state || '').trim();
    if (!key) return null;
    const entry = pendingOAuth.get(key) || null;
    if (!entry || entry.provider !== provider) return null;
    pendingOAuth.delete(key);
    if (Date.now() - Number(entry.createdAt || 0) > OAUTH_PENDING_MAX_AGE_MS) return null;
    return entry;
  }

  const pendingOAuthCleanup = setInterval(() => prunePendingOAuth(), 60 * 1000);
  pendingOAuthCleanup.unref?.();

  function sanitizeRelativeReturnPath(value, fallback = '/user-settings') {
    const raw = String(value || '').trim();
    if (!raw.startsWith('/') || raw.startsWith('//')) return fallback;
    return raw;
  }

  function buildReachableWebhookUrl(config, req, webhookPath) {
    const configuredBase = normalizeBaseUrl(
      String(
        config?.tautulli?.curatorrUrl
        || config?.general?.remoteUrl
        || config?.general?.localUrl
        || ''
      ).trim()
    );
    if (configuredBase) return buildConfiguredWebhookUrl(config, webhookPath);
    const requestBase = normalizeBaseUrl(resolvePublicBaseUrl(req));
    if (!requestBase) return buildConfiguredWebhookUrl(config, webhookPath);
    const url = buildAppApiUrl(requestBase, webhookPath);
    const secret = String(getWebhookSharedSecret(config) || '').trim();
    if (secret) url.searchParams.set('key', secret);
    return url.toString();
  }

  // ── GET /settings ─────────────────────────────────────────────────────────

  app.get('/settings/library-snapshot', requireSettingsAdmin, (req, res) => {
    res.set('Cache-Control', 'no-store');
    res.json(db.prepare('SELECT COUNT(*) tracks,COUNT(DISTINCT artist_name) artists FROM master_tracks').get());
  });

  app.get('/settings', requireSettingsAdmin, async (req, res) => {
    const config = loadConfig();
    const themeDefaultsResult = String(req.query?.themeDefaultsResult || '').trim();
    const themeDefaultsError = String(req.query?.themeDefaultsError || '').trim();
    const actualRole = getActualRole(req);
    const canViewServiceSecrets = actualRole === 'admin';
    const currentUserId = String(req.session?.user?.username || '').trim();
    const currentUserKey = String(req.session?.user?.username || '').trim().toLowerCase();
    const userLogins = config?.userLogins?.curatorr && typeof config.userLogins.curatorr === 'object'
      ? config.userLogins.curatorr
      : {};
    const users = resolveLocalUsers(config).map((u) => {
      const loginKey = String(u.email || u.username || '').trim().toLowerCase();
      return {
        ...u,
        lastCuratorrLogin: userLogins[loginKey] || '',
        isCurrentSessionUser: currentUserKey && currentUserKey === String(u.username || '').trim().toLowerCase(),
        isOwnerAccount: Boolean(u.isSetupAdmin || u.setupAccount),
        canDelete: !(u.isSetupAdmin || u.setupAccount) && !(currentUserKey && currentUserKey === String(u.username || '').trim().toLowerCase()),
      };
    });
    const plexAdmins = loadAdmins();
    const plexCoAdmins = loadCoAdmins();
    const plexPowerUsers = loadPowerUsers();
    const plexGuestUsers = loadGuestUsers();
    const plexDisabledUsers = loadDisabledUsers();
    const lidarrAutomation = resolveLidarrAutomationSettings(config);
    let lidarrQualityProfiles = [];
    let lidarrQualityProfilesError = '';
    let lidarrMetadataProfiles = [];
    let lidarrMetadataProfilesError = '';
    if (actualRole === 'admin' && lidarrService?.isConfigured?.()) {
      try {
        const profiles = await lidarrService.getQualityProfiles();
        lidarrQualityProfiles = (Array.isArray(profiles) ? profiles : [])
          .map((profile) => ({
            id: Number(profile?.id || 0) || 0,
            name: String(profile?.name || profile?.title || '').trim() || `Profile ${profile?.id ?? ''}`.trim(),
          }))
          .filter((profile) => profile.id > 0)
          .sort((a, b) => a.name.localeCompare(b.name));
      } catch (err) {
        lidarrQualityProfilesError = safeMessage(err);
      }
      try {
        const profiles = await lidarrService.getMetadataProfiles();
        lidarrMetadataProfiles = (Array.isArray(profiles) ? profiles : [])
          .map((profile) => ({
            id: Number(profile?.id || 0) || 0,
            name: String(profile?.name || profile?.title || '').trim() || `Profile ${profile?.id ?? ''}`.trim(),
          }))
          .filter((profile) => profile.id > 0)
          .sort((a, b) => a.name.localeCompare(b.name));
      } catch (err) {
        lidarrMetadataProfilesError = safeMessage(err);
      }
    }
    const logSettings = resolveLogSettings(config);
    const renderedConfig = {
      ...config,
      slskd: {...config.slskd,apiKey:'',apiKeySet:!!config.slskd?.apiKey},
      analysis: normalizeAnalysisSettings(config.analysis),
      plex: {
        ...config.plex,
        token: canViewServiceSecrets ? String(config.plex?.token || '') : '',
        tokenSet: Boolean(String(config.plex?.token || '').trim()),
      },
      tautulli: {
        ...config.tautulli,
        apiKey: canViewServiceSecrets ? String(config.tautulli?.apiKey || '') : '',
        apiKeySet: Boolean(String(config.tautulli?.apiKey || '').trim()),
      },
      lidarr: {
        ...config.lidarr,
        apiKey: canViewServiceSecrets ? String(config.lidarr?.apiKey || '') : '',
        apiKeySet: Boolean(String(config.lidarr?.apiKey || '').trim()),
      },
      navidrome: { ...config.navidrome, apiKey: '', apiKeySet: Boolean(config.navidrome?.apiKey) },
      // The MA token is never rendered, even for admins.
      musicAssistant: (({ token: _token, ...rest }) => rest)(getMaConfig(config)),
    };
    const aboutCurrentVersion = normalizeVersionTag(APP_VERSION || '') || 'Unknown';
    const aboutReleases = loadSettingsReleases({ limit: 12, currentVersion: aboutCurrentVersion });

    const blendableUsers = await buildBlendableUsers(
      db,
      config,
      null,
      resolveLocalUsers,
      normalizeIdentityList,
      fetchPlexUser,
      fetchPlexHomeUsers,
      parsePlexUsers,
    );
    const playlistWatchFolder = normalizePlaylistWatchConfig(config.playlistWatchFolder);
    // Owners are users who completed setup (the same set global playlists sync to).
    const playlistWatchOwnerOptions = (() => {
      const names = new Map((blendableUsers || []).map((u) => [String(u.id || ''), String(u.name || '')]));
      let ids = [];
      try {
        ids = getAllUserIds(db).filter((id) => id && getUserPreferences(db, id)?.userWizardCompleted);
      } catch { ids = []; }
      if (playlistWatchFolder.ownerUserId && !ids.includes(playlistWatchFolder.ownerUserId)) ids.push(playlistWatchFolder.ownerUserId);
      return ids
        .map((id) => ({ id, name: names.get(id) && names.get(id) !== id ? `${names.get(id)} (${id})` : id }))
        .sort((a, b) => a.name.localeCompare(b.name));
    })();
    const playlistWatchFiles = (() => { try { return listPlaylistWatchFiles(db); } catch { return []; } })();
    // Cached; building these scans the whole library (issue #196).
    const builderOptions = await getPlaylistBuilderOptions(db);

    const maListenerOptions = canViewServiceSecrets ? listMaListenerOptions(config) : [];
    res.render('settings', {
      uiLibrarySnapshot: res.locals.uiNext ? { pending: true } : null,
      maListenerOptions,
      title: 'Settings — Curatorr',
      user: req.session.user,
      role: getEffectiveRole(req),
      actualRole,
      canViewServiceSecrets,
      mediaServerType: String(config?.mediaServer?.type || 'plex'),
      webhookUrls: canViewServiceSecrets ? {
        plex: buildReachableWebhookUrl(config, req, 'webhook/plex'),
        tautulli: buildReachableWebhookUrl(config, req, 'webhook/tautulli'),
        jellyfin: buildReachableWebhookUrl(config, req, 'webhook/jellyfin'),
        emby: buildReachableWebhookUrl(config, req, 'webhook/emby'),
      } : null,
      config: renderedConfig,
      users,
      plexAdmins,
      plexCoAdmins,
      plexPowerUsers,
      plexGuestUsers,
      plexDisabledUsers,
      lidarrAutomation,
      lidarrQualityProfiles,
      lidarrQualityProfilesError,
      lidarrMetadataProfiles,
      lidarrMetadataProfilesError,
      logSettings,
      plexPasswordLogins: Object.entries(ctx.resolvePlexPasswordLogins?.(config) || {}).map(([plexId, entry]) => ({
        plexId,
        username: String(entry?.username || ''),
        email: String(entry?.email || ''),
        updatedAt: Number(entry?.updatedAt || 0),
      })),
      jobDefs: JOB_DEFS,
      jobGroups: JOB_GROUPS,
      jobAvailability: resolveJobAvailability(config),
      jobStatus: jobService?.getStatus() || {},
      aboutCurrentVersion,
      aboutLatestVersion: String(aboutReleases[0]?.tag || '').trim() || aboutCurrentVersion,
      aboutDataDirectory: DATA_DIR || '/data',
      aboutServerTimeZone: SERVER_TIME_ZONE || 'UTC',
      aboutReleases,
      themeDefaultsResult,
      themeDefaultsError,
      lastfmRegionOptions: buildLastfmRegionOptions(renderedConfig.discovery?.region || DEFAULT_LASTFM_REGION),
      globalPlaylists: config.globalPlaylists || [],
      playlistWatchFolder,
      playlistWatchOwnerOptions,
      playlistWatchFiles,
      playlistWatchJobStatus: jobService?.getStatus()?.playlistWatchFolder || null,
      allUserIds: (() => { try { return db.prepare('SELECT DISTINCT user_plex_id FROM artist_stats').all().map((r) => r.user_plex_id); } catch { return []; } })(),
      blendableUsers,
      playlistFeatureCoverage: builderOptions.playlistFeatureCoverage,
      builderOptionsPending: builderOptions.builderOptionsPending,
      allGenres: builderOptions.allGenres,
      allMoods: builderOptions.allMoods,
      allArtistCountries: builderOptions.allArtistCountries,
      allLastfmTags: builderOptions.allLastfmTags,
      allTrackDecades: builderOptions.allTrackDecades,
      allLibraryKeys:   (() => {
        try {
          const keys = getDistinctLibraryKeys(db);
          const available = Array.isArray(config?.plex?.availableLibraries) ? config.plex.availableLibraries : [];
          const nameMap = new Map(available.map((l) => [String(l.key || ''), String(l.title || '')]));
          return keys.map((k) => ({ key: k.key, title: nameMap.get(k.key) || k.key }));
        } catch { return []; }
      })(),
      allPathSegments: builderOptions.allPathSegments,
      localAuthMinPassword: LOCAL_AUTH_MIN_PASSWORD,
      error: String(req.query?.error || '').trim() || null,
      success: String(req.query?.success || '').trim() || null,
      tab: req.query?.tab || 'general',
      requestedTab: String(req.query?.tab || '').trim(),
      extraCss: ['/styles-layout.css', '/styles-settings.css'],
    });
  });

  app.post('/settings/theme-defaults', requireSettingsAdmin, (req, res) => {
    try {
      const config = loadConfig();
      const { normalizeThemeSettings, resolveThemeDefaults } = ctx;
      const currentDefaults = resolveThemeDefaults(config);
      const nextDefaults = normalizeThemeSettings({
        mode: req.body?.theme_mode,
        brandTheme: req.body?.theme_brand_theme,
        customColor: req.body?.theme_custom_color,
        sidebarInvert: req.body?.theme_sidebar_invert,
        squareCorners: req.body?.theme_square_corners,
        bgMotion: req.body?.theme_bg_motion,
        carouselFreeScroll: req.body?.theme_carousel_free_scroll,
        hideScrollbars: req.body?.theme_hide_scrollbars,
      }, currentDefaults);
      saveConfig({
        ...config,
        theme: nextDefaults,
      });
      return res.redirect('/settings?tab=appearance&themeDefaultsResult=saved');
    } catch (_err) {
      const encoded = encodeURIComponent('Failed to save default theme.');
      return res.redirect(`/settings?tab=appearance&themeDefaultsError=${encoded}`);
    }
  });

  // ── Log settings ─────────────────────────────────────────────────────────

  app.post('/settings/logs', requireSettingsAdmin, (req, res) => {
    const config = loadConfig();
    const maxEntries = Number(req.body?.log_max_entries);
    const maxDays = Number(req.body?.log_max_days);
    const visibleRows = Number(req.body?.log_visible_rows);
    const current = resolveLogSettings(config);
    const nextSettings = {
      maxEntries: Number.isFinite(maxEntries) && maxEntries > 0 ? Math.floor(maxEntries) : current.maxEntries,
      maxDays: Number.isFinite(maxDays) && maxDays > 0 ? Math.floor(maxDays) : current.maxDays,
      visibleRows: Number.isFinite(visibleRows) && visibleRows > 0 ? Math.floor(visibleRows) : current.visibleRows,
    };
    saveConfig({ ...config, logs: nextSettings });
    const pruned = applyLogRetention(LOG_BUFFER, nextSettings);
    LOG_BUFFER.splice(0, LOG_BUFFER.length, ...pruned);
    persistLogsToDisk(nextSettings);
    pushLog({
      level: 'info',
      app: 'settings',
      action: 'logs.save',
      message: 'Updated Curatorr log retention settings.',
      meta: nextSettings,
    });
    return res.redirect('/settings?tab=logs&success=1');
  });

  // ── General settings ──────────────────────────────────────────────────────

  app.post('/settings/general', requireSettingsAdmin, (req, res) => {
    const config = loadConfig();
    const serverName = String(req.body?.serverName || 'Curatorr').trim() || 'Curatorr';
    const remoteUrl = normalizeBaseUrl(String(req.body?.remoteUrl || '').trim());
    const localUrl = normalizeBaseUrl(String(req.body?.localUrl || '').trim());
    const normalizedExistingAnalysis = normalizeAnalysisSettings(config.analysis);
    const nextAnalysis = normalizeAnalysisSettings({
      ...normalizedExistingAnalysis,
      featuresImportPath: req.body?.featuresImportPath,
      analyzerResultsPath: req.body?.analyzerResultsPath,
      analyzerMode: req.body?.analyzerMode,
      analyzerCommand: req.body?.analyzerCommand,
      analyzerWorkingDir: req.body?.analyzerWorkingDir,
      analyzerPythonBin: req.body?.analyzerPythonBin,
      analyzerSidecarUrl: req.body?.analyzerSidecarUrl,
      analyzerInputFormat: req.body?.analyzerInputFormat,
      analyzerOverwriteExisting: Boolean(req.body?.analyzerOverwriteExisting),
      analyzerChunkSize: req.body?.analyzerChunkSize,
      analyzerChunkDelayMs: req.body?.analyzerChunkDelayMs,
      analyzerTrackDelayMs: req.body?.analyzerTrackDelayMs,
    });
    const playbackSource = String(req.body?.playbackSource || config.general?.playbackSource || 'plex').trim().toLowerCase() === 'tautulli'
      ? 'tautulli'
      : 'plex';
    // normalizeBasePath is on ctx only for settings; inline it here
    const rawPath = String(req.body?.basePath || '').trim();
    const basePath = rawPath ? (rawPath.startsWith('/') ? rawPath.replace(/\/+$/, '') : `/${rawPath}`.replace(/\/+$/, '')) : '';
    // Checkbox: present = checked, absent = unchecked (form always submits this field via hidden sentinel)
    const restrictGuests = Boolean(req.body?.restrictGuests);
    const updated = {
      ...config,
      analysis: nextAnalysis,
      general: { ...config.general, serverName, remoteUrl, localUrl, basePath, playbackSource, restrictGuests },
    };
    saveConfig(updated);
    return res.redirect('/settings?tab=general&success=1');
  });

  // ── Plex settings ─────────────────────────────────────────────────────────

  app.post('/settings/plex', requireAdmin, async (req, res) => {
    const config = loadConfig();
    const localUrl = normalizeBaseUrl(String(req.body?.plexLocalUrl || '').trim());
    const remoteUrl = normalizeBaseUrl(String(req.body?.plexRemoteUrl || '').trim());
    const token = String(req.body?.plexToken || '').trim();
    const machineId = String(req.body?.machineId || '').trim();
    const adminUser = String(req.body?.plexAdminUser || '').trim();

    const librariesRaw = req.body?.libraries;
    const libraries = Array.isArray(librariesRaw) ? librariesRaw : (librariesRaw ? [librariesRaw] : config.plex?.libraries || []);
    const previousLibraries = Array.isArray(config.plex?.libraries) ? config.plex.libraries : [];
    const removedLibraries = previousLibraries.filter((key) => !libraries.includes(key));

    // Keep url in sync with localUrl so existing code that reads config.plex.url keeps working
    const updated = { ...config, plex: { ...config.plex, url: localUrl, localUrl, remoteUrl, machineId, adminUser, libraries, ...(token ? { token } : {}) } };
    saveConfig(updated);

    if (removedLibraries.length) {
      await pruneDeselectedPlexLibraries(ctx, { removedLibraryKeys: removedLibraries });
    }

    if (JSON.stringify(previousLibraries) !== JSON.stringify(libraries)) {
      const { refreshMasterTrackCache } = await import('./wizard.js');
      refreshMasterTrackCache(ctx).catch(() => {});
    }

    return res.redirect('/settings?tab=plex&success=1');
  });

  app.post('/settings/plex/refresh-libraries', requireAdmin, async (_req, res) => {
    const config = loadConfig();
    const plexUrl = normalizeBaseUrl(String(config?.plex?.localUrl || config?.plex?.url || '').trim());
    const plexToken = String(config?.plex?.token || '').trim();
    if (!plexUrl || !plexToken) {
      const message = encodeURIComponent('Save a working Plex URL and token before refreshing libraries.');
      return res.redirect(`/settings?tab=plex&error=${message}`);
    }

    let libraries = [];
    try {
      libraries = await fetchPlexMusicLibraries(plexUrl, plexToken);
    } catch (err) {
      pushLog({ level: 'error', app: 'plex', action: 'libraries.refresh.error', message: safeMessage(err) });
      const message = encodeURIComponent(`Could not refresh Plex libraries: ${safeMessage(err)}`);
      return res.redirect(`/settings?tab=plex&error=${message}`);
    }

    const validKeys = new Set(libraries.map((library) => String(library?.key || '').trim()).filter(Boolean));
    const previousLibraries = Array.isArray(config?.plex?.libraries) ? config.plex.libraries : [];
    const nextLibraries = previousLibraries.filter((key) => validKeys.has(String(key || '').trim()));
    const removedLibraries = previousLibraries.filter((key) => !nextLibraries.includes(key));
    const updated = {
      ...config,
      plex: {
        ...config.plex,
        url: plexUrl,
        localUrl: String(config?.plex?.localUrl || '').trim() ? plexUrl : (config?.plex?.localUrl || ''),
        availableLibraries: libraries,
        libraries: nextLibraries,
      },
    };
    saveConfig(updated);

    if (removedLibraries.length) {
      await pruneDeselectedPlexLibraries(ctx, { removedLibraryKeys: removedLibraries });
    }
    if (JSON.stringify(previousLibraries) !== JSON.stringify(nextLibraries)) {
      const { refreshMasterTrackCache } = await import('./wizard.js');
      refreshMasterTrackCache(ctx).catch(() => {});
    }

    pushLog({
      level: 'info',
      app: 'plex',
      action: 'libraries.refresh',
      message: `Refreshed Plex libraries: ${libraries.length} music librar${libraries.length === 1 ? 'y' : 'ies'} found.`,
      meta: { selectedLibraries: nextLibraries },
    });
    return res.redirect('/settings?tab=plex&success=1');
  });

  // ── Tautulli settings ─────────────────────────────────────────────────────

  app.post('/settings/tautulli', requireAdmin, (req, res) => {
    const config = loadConfig();
    const localUrl = normalizeBaseUrl(String(req.body?.tautulliLocalUrl || '').trim());
    const remoteUrl = normalizeBaseUrl(String(req.body?.tautulliRemoteUrl || '').trim());
    const apiKey = String(req.body?.apiKey || '').trim();
    const updated = { ...config, tautulli: { ...config.tautulli, url: localUrl, localUrl, remoteUrl, apiKey } };
    saveConfig(updated);
    return res.redirect('/settings?tab=tautulli&success=1');
  });

  // ── Jellyfin settings ─────────────────────────────────────────────────────

  app.post('/settings/jellyfin', requireAdmin, (req, res) => {
    const config = loadConfig();
    const url = normalizeBaseUrl(String(req.body?.jellyfinUrl || '').trim());
    const apiKey = String(req.body?.apiKey || '').trim();
    const librariesRaw = req.body?.libraries;
    const libraries = Array.isArray(librariesRaw) ? librariesRaw : (librariesRaw ? [librariesRaw] : config.jellyfin?.libraries || []);
    const updated = { ...config, jellyfin: { ...config.jellyfin, ...(url ? { url } : {}), ...(apiKey ? { apiKey, apiKeySet: true } : {}), libraries } };
    saveConfig(updated);
    return res.redirect('/settings?tab=jellyfin&success=1');
  });

  // ── Emby settings ─────────────────────────────────────────────────────────

  app.post('/settings/navidrome', requireAdmin, async (req, res) => {
    const config = loadConfig();
    const url = normalizeBaseUrl(String(req.body?.navidromeUrl || config.navidrome?.url || '').trim());
    let apiKey = config.navidrome?.apiKey || '';
    try {
      if (req.body?.serverPassword) {
        const auth = await navidromeAdapter.authenticate(url, String(req.body.serverUsername || '').trim(), String(req.body.serverPassword));
        if (!auth.isAdmin) throw new Error('An administrator account is required.');
        apiKey = url === config.navidrome?.url && apiKey ? navidromeAdapter.replaceAdminCredential(apiKey, auth.token) : auth.token;
      } else if (url !== config.navidrome?.url) throw new Error('Reconnect when changing the server URL.');
      const info = await navidromeAdapter.verifyConnection(url, apiKey);
      const availableLibraries = await navidromeAdapter.getLibraries(url, apiKey);
      const raw = req.body?.libraries;
      const libraries = Array.isArray(raw) ? raw : (raw ? [raw] : []);
      saveConfig({ ...config, navidrome: { ...config.navidrome, url, apiKey, ...info, libraries, availableLibraries } });
      return res.redirect('/settings?tab=navidrome&success=1');
    } catch { return res.status(400).send('Could not connect to Navidrome. Check the URL and administrator credentials.'); }
  });

  app.post('/settings/emby', requireAdmin, (req, res) => {
    const config = loadConfig();
    const url = normalizeBaseUrl(String(req.body?.embyUrl || '').trim());
    const apiKey = String(req.body?.apiKey || '').trim();
    const librariesRaw = req.body?.libraries;
    const libraries = Array.isArray(librariesRaw) ? librariesRaw : (librariesRaw ? [librariesRaw] : config.emby?.libraries || []);
    const updated = { ...config, emby: { ...config.emby, ...(url ? { url } : {}), ...(apiKey ? { apiKey, apiKeySet: true } : {}), libraries } };
    saveConfig(updated);
    return res.redirect('/settings?tab=emby&success=1');
  });

  // ── Music Assistant settings ──────────────────────────────────────────────

  // Curatorr listener ids a Music Assistant user can be mapped to: everyone with
  // play history plus local accounts.
  function listMaListenerOptions(config) {
    const ids = new Set();
    try {
      for (const row of ctx.db.prepare('SELECT DISTINCT user_plex_id FROM play_events WHERE user_plex_id != \'\'').all()) {
        ids.add(String(row.user_plex_id));
      }
    } catch (_err) { /* db not ready */ }
    for (const u of resolveLocalUsers(config)) {
      if (u?.username) ids.add(String(u.username));
    }
    return [...ids].sort((a, b) => a.localeCompare(b));
  }

  function requireActualAdminJson(req, res) {
    if (getActualRole(req) === 'admin') return true;
    res.status(403).json({ error: 'Admin access required.' });
    return false;
  }

  app.post('/settings/music-assistant', requireAdmin, (req, res) => {
    if (getActualRole(req) !== 'admin') return res.status(403).send('Admin access required.');
    const config = loadConfig();
    const current = config.musicAssistant || {};
    const url = normalizeMusicAssistantUrl(req.body?.maUrl);
    const token = String(req.body?.maToken || '').trim();
    let userMap = current.userMap || {};
    try {
      const parsed = JSON.parse(String(req.body?.maUserMap || '{}'));
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        userMap = Object.fromEntries(Object.entries(parsed)
          .map(([k, v]) => [String(k).trim(), String(v || '').trim()])
          .filter(([k]) => k));
      }
    } catch (_err) { /* keep existing map */ }
    const updated = {
      ...config,
      musicAssistant: {
        ...current,
        enabled: req.body?.maEnabled === 'on' || req.body?.maEnabled === 'true',
        url,
        ...(token ? { token } : {}),
        providerInstance: String(req.body?.maProviderInstance || '').trim(),
        defaultUser: String(req.body?.maDefaultUser || '').trim(),
        userMap,
      },
    };
    saveConfig(updated);
    restartMusicAssistant(ctx);
    pushLog({ level: 'info', app: 'settings', action: 'music-assistant.save', message: `Music Assistant settings saved (${updated.musicAssistant.enabled ? 'enabled' : 'disabled'}).` });
    return res.redirect('/settings?tab=music-assistant&success=1');
  });

  app.get('/api/music-assistant/status', requireAdmin, (req, res) => {
    if (!requireActualAdminJson(req, res)) return;
    return res.json(getMusicAssistantStatus());
  });

  app.post('/api/music-assistant/test', requireAdmin, async (req, res) => {
    if (!requireActualAdminJson(req, res)) return;
    const saved = getMaConfig(loadConfig());
    const url = normalizeMusicAssistantUrl(req.body?.url) || saved.url;
    const token = String(req.body?.token || '').trim() || saved.token;
    if (!url || !token) return res.status(400).json({ ok: false, error: 'Enter the Music Assistant URL and token.' });
    const result = await probeMusicAssistant({ url, token });
    return res.status(result.ok ? 200 : 502).json(result);
  });

  // ── Lidarr settings ───────────────────────────────────────────────────────

  app.post('/settings/lidarr', requireAdmin, (req, res) => {
    const config = loadConfig();
    const { normalizeLidarrNewArtistMonitoringMode } = ctx;
    const { normalizeLidarrMetadataProfileId } = ctx;
    const { normalizeLidarrQualityProfileId } = ctx;
    const localUrl = normalizeBaseUrl(String(req.body?.lidarrLocalUrl || '').trim());
    const remoteUrl = normalizeBaseUrl(String(req.body?.lidarrRemoteUrl || '').trim());
    const apiKey = String(req.body?.apiKey || '').trim();
    const automationEnabled = Boolean(req.body?.automationEnabled);
    const defaultMetadataProfileId = normalizeLidarrMetadataProfileId(req.body?.defaultMetadataProfileId);
    const defaultQualityProfileId = normalizeLidarrQualityProfileId(req.body?.defaultQualityProfileId);
    const newArtistMonitoringMode = normalizeLidarrNewArtistMonitoringMode(req.body?.newArtistMonitoringMode);
    const autoTriggerManualSearch = Boolean(req.body?.autoTriggerManualSearch);
    const autoAddArtists = Boolean(req.body?.autoAddArtists);
    const manualSearchFallbackAttempts = Math.max(1, Math.min(10, Number(req.body?.manualSearchFallbackAttempts) || 2));
    const manualSearchFallbackHours = Math.max(1, Math.min(168, Number(req.body?.manualSearchFallbackHours) || 24));
    const minimumReleasePeers = Math.max(0, Math.min(999, Number(req.body?.minimumReleasePeers) || 2));
    const preferApprovedReleases = Boolean(req.body?.preferApprovedReleases);
    const automationScope = automationEnabled ? 'global' : 'off';
    const normalizeQuota = (value, fallback) => {
      const parsed = Number(value);
      if (!Number.isFinite(parsed)) return fallback;
      return Math.max(-1, Math.min(999, Math.round(parsed)));
    };
    const roleQuotas = {
      admin: {
        weeklyArtists: -1,
        weeklyAlbums: -1,
      },
      'co-admin': {
        weeklyArtists: normalizeQuota(req.body?.coAdminWeeklyArtists, 3),
        weeklyAlbums: normalizeQuota(req.body?.coAdminWeeklyAlbums, 6),
      },
      'power-user': {
        weeklyArtists: normalizeQuota(req.body?.powerUserWeeklyArtists, 1),
        weeklyAlbums: normalizeQuota(req.body?.powerUserWeeklyAlbums, 2),
      },
      user: {
        weeklyArtists: normalizeQuota(req.body?.userWeeklyArtists, 0),
        weeklyAlbums: normalizeQuota(req.body?.userWeeklyAlbums, 0),
      },
    };
    const autoAddQuotas = {
      weeklyArtists: normalizeQuota(req.body?.autoAddWeeklyArtists, 1),
      weeklyAlbums: normalizeQuota(req.body?.autoAddWeeklyAlbums, 1),
    };
    const updated = {
      ...config,
      lidarr: {
        ...config.lidarr,
        url: localUrl,
        localUrl,
        remoteUrl,
        apiKey,
        automationEnabled,
        defaultMetadataProfileId,
        defaultQualityProfileId,
        newArtistMonitoringMode,
        autoTriggerManualSearch,
        autoAddArtists,
        autoAddQuotas,
        manualSearchFallbackAttempts,
        manualSearchFallbackHours,
        minimumReleasePeers,
        preferApprovedReleases,
        automationScope: automationEnabled && automationScope !== 'off' ? 'global' : 'off',
        enabledUsers: [],
        roleQuotas,
      },
    };
    saveConfig(updated);
    return res.redirect('/settings?tab=lidarr&success=1');
  });

  // ── Smart playlist settings ───────────────────────────────────────────────

  app.post('/settings/smart-playlist', requireSettingsAdmin, async (req, res) => {
    const config = loadConfig();
    const VALID_PRESETS = ['cautious', 'measured', 'aggressive'];
    const defaultPreset = VALID_PRESETS.includes(req.body?.defaultPreset) ? req.body.defaultPreset : (config.smartPlaylist?.defaultPreset || 'measured');
    const skipThresholdSeconds = Math.max(15, Math.min(45, Number(req.body?.skipThresholdSeconds) || 30));
    const completionThresholdSeconds = Math.max(15, Math.min(45, Number(req.body?.completionThresholdSeconds) || 30));
    const songSkipLimit = Math.max(1, Math.min(3, Number(req.body?.songSkipLimit) || 2));
    const syncIntervalMinutes = Math.max(5, Math.min(1440, Number(req.body?.syncIntervalMinutes) || 30));
    const skipWeight = Math.max(-1.5, Math.min(-0.5, Number(req.body?.skipWeight) || -1));
    const belterWeight = Math.max(0.5, Math.min(1.5, Number(req.body?.belterWeight) || 1));
    // halfDecentWeight and decentWeight are always derived (skipWeight/2, belterWeight/2) — not stored
    const artistSkipRank = Math.max(0, Math.min(5, Number(req.body?.artistSkipRank) || 2));
    const artistBelterRank = Math.max(5, Math.min(10, Number(req.body?.artistBelterRank) || 8));
    const maxTrackDurationMins = Math.max(0, Math.min(180, Number(req.body?.maxTrackDurationMins) || 0));
    const playlistId = String(req.body?.playlistId || config.smartPlaylist?.playlistId || '').trim();
    const playlistTitle = String(req.body?.playlistTitle || 'Curatorr Smart Playlist').trim();
    const appendUsernameToPlaylistTitles = Boolean(req.body?.appendUsernameToPlaylistTitles);
    const previousAppendUsernameToPlaylistTitles = config.smartPlaylist?.appendUsernameToPlaylistTitles !== false;

    const updated = {
      ...config,
      smartPlaylist: {
        ...config.smartPlaylist,
        defaultPreset,
        skipThresholdSeconds, completionThresholdSeconds, songSkipLimit,
        syncIntervalMinutes, skipWeight, belterWeight,
        artistSkipRank, artistBelterRank,
        maxTrackDurationMins,
        appendUsernameToPlaylistTitles,
        playlistId, playlistTitle,
      },
    };
    saveConfig(updated);
    if (previousAppendUsernameToPlaylistTitles !== appendUsernameToPlaylistTitles) {
      const renameResult = await playlistService?.renameAllGeneratedPlaylistTitles(updated).catch((err) => {
        pushLog({
          level: 'warn',
          app: 'settings',
          action: 'playlist.rename',
          message: `Generated playlist rename pass failed after title toggle change: ${safeMessage(err)}`,
        });
        return null;
      });
      if (renameResult) {
        pushLog({
          level: 'info',
          app: 'settings',
          action: 'playlist.rename',
          message: `Generated playlist titles updated after username suffix toggle change: ${renameResult.renamed}/${renameResult.processed} renamed.`,
        });
      }
    }
    return res.redirect('/settings?tab=smart-playlist&success=1');
  });

  // ── Playlist watch folder ─────────────────────────────────────────────────

  app.post('/settings/playlist-watch-folder', requireAdmin, (req, res) => {
    const config = loadConfig();
    const next = normalizePlaylistWatchConfig({
      enabled: Boolean(req.body?.enabled),
      path: req.body?.path,
      ownerUserId: req.body?.ownerUserId,
      audience: req.body?.audience === 'global' ? 'global' : 'personal',
      removeMissing: Boolean(req.body?.removeMissing),
      strictPaths: Boolean(req.body?.strictPaths),
      syncPeriod: req.body?.syncPeriod,
      // Not on the form: keep a limit set by hand in the config file.
      maxFiles: config.playlistWatchFolder?.maxFiles,
    });
    if (next.enabled && (!next.path || !next.ownerUserId)) {
      return res.redirect('/settings?tab=smart-playlist&error=' + encodeURIComponent('Set a folder path and an owner before enabling the playlist watch folder.') + '#playlist-watch-folder');
    }
    saveConfig({ ...config, playlistWatchFolder: next });
    pushLog({ level: 'info', app: 'settings', action: 'playlist-watch-folder.save', message: `Playlist watch folder ${next.enabled ? `enabled for ${next.path}` : 'disabled'}` });
    if (next.enabled) jobService?.runJob('playlistWatchFolder').catch(() => {});
    return res.redirect('/settings?tab=smart-playlist&success=1#playlist-watch-folder');
  });

  app.post('/settings/system-playlist-artwork', requireAdmin, (req, res) => {
    const config = loadConfig();
    if (String(config.mediaServer?.type || 'plex').toLowerCase() !== 'plex') {
      return res.status(400).send('System playlist covers currently require Plex.');
    }
    const defaults = { ...(config.smartPlaylist?.defaultArtwork || {}) };
    try {
      // Validate every image before saving any files or changing configuration.
      const uploads = new Map();
      for (const type of SYSTEM_PLAYLIST_ARTWORK_TYPES) {
        const data = String(req.body?.[`cover_${type}`] || '').trim();
        if (data) {
          const parsed = parsePlaylistArtworkDataUrl(data);
          if (!parsed.ok) throw new Error(parsed.error);
          uploads.set(type, parsed);
        }
      }
      for (const type of SYSTEM_PLAYLIST_ARTWORK_TYPES) {
        if (req.body?.[`clear_${type}`] === 'on') delete defaults[type];
        const image = uploads.get(type);
        if (image) {
          const asset = savePlaylistArtworkBuffer(image.buffer, image.ext, type, 'system-default');
          if (!asset) throw new Error('Cover could not be saved.');
          defaults[type] = asset;
        }
      }
      saveConfig({ ...config, smartPlaylist: { ...config.smartPlaylist, defaultArtwork: defaults } });
      return res.redirect('/settings?tab=smart-playlist&success=1#system-playlist-artwork');
    } catch (err) {
      return res.redirect('/settings?tab=smart-playlist&error=' + encodeURIComponent(err.message) + '#system-playlist-artwork');
    }
  });

  // ── Imported playlist defaults ────────────────────────────────────────────

  app.post('/settings/playlist-imports', requireAdmin, (req, res) => {
    const config = loadConfig();
    const raw = String(req.body?.defaultSyncPeriod || '').trim().toLowerCase();
    const defaultSyncPeriod = ['disabled', 'daily', 'weekly', 'monthly'].includes(raw) ? raw : 'disabled';
    saveConfig({ ...config, playlistImports: { ...(config.playlistImports || {}), defaultSyncPeriod } });
    pushLog({ level: 'info', app: 'settings', action: 'playlist-imports.save', message: `Default auto-refresh for new imported playlists set to ${defaultSyncPeriod}` });
    return res.redirect('/settings?tab=smart-playlist&success=1#playlist-imports');
  });

  // ── Crescive / Curative / rule settings ──────────────────────────────────

  app.post('/settings/smart-playlist-types', requireAdmin, (req, res) => {
    const config = loadConfig();
    const SONIC_STRATEGIES = ['balanced', 'favor-favorites', 'favor-discovery'];
    const FEATURE_PROFILES = ['none', 'club', 'driving', 'workout', 'chill', 'harmonic', 'downtempo'];
    const pct = (name, def) => {
      const raw = Number(req.body?.[name]);
      const value = Number.isFinite(raw) ? raw : def;
      return Math.max(0, Math.min(100, value)) / 100;
    };
    const int = (name, min, max, def) => {
      const raw = Number(req.body?.[name]);
      const value = Number.isFinite(raw) ? raw : def;
      return Math.max(min, Math.min(max, value));
    };
    const oneOf = (name, values, def) => {
      const raw = String(req.body?.[name] || '').trim();
      return values.includes(raw) ? raw : def;
    };
    const parseFilters = (prefix) => {
      const fields = [].concat(req.body?.[`${prefix}_rule_field`] || []);
      const ops    = [].concat(req.body?.[`${prefix}_rule_op`]    || []);
      const vals   = [].concat(req.body?.[`${prefix}_rule_val`]   || []);
      const css    = [].concat(req.body?.[`${prefix}_rule_cs`]    || []);
      const rules = [];
      for (let i = 0; i < fields.length; i++) {
        const field = String(fields[i] || '').trim();
        const operator = String(ops[i] || '').trim();
        const value = String(vals[i] || '').trim();
        if (field && operator && value) rules.push({ field, operator, value, caseSensitive: css[i] === 'on' });
      }
      const excludeLibraryKeys = [].concat(req.body?.[`${prefix}_excludeLibraryKeys`] || []).map(String).filter(Boolean);
      const deduplicateByMbid = req.body?.[`${prefix}_deduplicateByMbid`] === 'on';
      const deduplicateByArtistTitle = req.body?.[`${prefix}_deduplicateByArtistTitle`] === 'on';
      const deduplicateByDuration = req.body?.[`${prefix}_deduplicateByDuration`] === 'on';
      const deduplicateIgnoreLikelyVariants = req.body?.[`${prefix}_deduplicateIgnoreLikelyVariants`] === 'on';
      const deduplicateIgnoreLiveAlbums = req.body?.[`${prefix}_deduplicateIgnoreLiveAlbums`] === 'on';
      const preferArtistFolderOverCompilation = req.body?.[`${prefix}_preferArtistFolderOverCompilation`] === 'on';
      const preferStudioRecordings = req.body?.[`${prefix}_preferStudioRecordings`] === 'on';
      return { rules, excludeLibraryKeys, deduplicateByMbid, deduplicateByArtistTitle, deduplicateByDuration, deduplicateIgnoreLikelyVariants, deduplicateIgnoreLiveAlbums, preferArtistFolderOverCompilation, preferStudioRecordings };
    };
    const crescive = {
      capMultiplier:           pct('cr_capMultiplier',        100),
      favouriteArtistTrackPct: pct('cr_favArtistTrackPct',    80),
      favouriteGenreArtistPct: pct('cr_favGenreArtistPct',    80),
      favouriteGenreTrackPct:  pct('cr_favGenreTrackPct',     20),
      otherGenreArtistPct:     pct('cr_otherArtistPct',       20),
      otherGenreTrackPct:      pct('cr_otherTrackPct',        20),
      sortBy:                  oneOf('cr_sortBy', PLAYLIST_SORT_VALUES, 'default'),
      finalOrdering:           oneOf('cr_finalOrdering', PLAYLIST_FINAL_ORDERING_VALUES, 'none'),
      trackFilters:            parseFilters('cr'),
    };
    const curative = {
      capMultiplier:           pct('cu_capMultiplier',        100),
      favouriteArtistTrackPct: pct('cu_favArtistTrackPct',   100),
      favouriteGenreArtistPct: pct('cu_favGenreArtistPct',   100),
      favouriteGenreTrackPct:  pct('cu_favGenreTrackPct',     80),
      otherGenreArtistPct:     pct('cu_otherArtistPct',       50),
      otherGenreTrackPct:      pct('cu_otherTrackPct',        50),
      sortBy:                  oneOf('cu_sortBy', PLAYLIST_SORT_VALUES, 'default'),
      finalOrdering:           oneOf('cu_finalOrdering', PLAYLIST_FINAL_ORDERING_VALUES, 'none'),
      trackFilters:            parseFilters('cu'),
    };
    const dailyMixFinalOrdering = oneOf(
      'dm_finalOrdering',
      PLAYLIST_FINAL_ORDERING_VALUES,
      req.body?.dm_useSonicOrdering === 'on'
        ? (req.body?.dm_useLoudnessOrdering === 'on' ? 'plexSonicLoudness' : 'plexSonic')
        : (req.body?.dm_useLoudnessOrdering === 'on' ? 'loudness' : 'none'),
    );
    const curatorrFinalOrdering = oneOf(
      'ct_finalOrdering',
      PLAYLIST_FINAL_ORDERING_VALUES,
      req.body?.ct_useSonicOrdering === 'on'
        ? (req.body?.ct_useLoudnessOrdering === 'on' ? 'plexSonicLoudness' : 'plexSonic')
        : (req.body?.ct_useLoudnessOrdering === 'on' ? 'loudness' : 'none'),
    );
    const dailyMix = {
      sortBy: oneOf('dm_sortBy', PLAYLIST_SORT_VALUES, 'default'),
      favoriteLimit: int('dm_favoriteLimit', 1, 100, 12),
      suggestedLimit: int('dm_suggestedLimit', 0, 100, 8),
      freshLimit: int('dm_freshLimit', 0, 100, 10),
      maxTracks: int('dm_maxTracks', 1, 200, 24),
      maxTracksPerArtist: int('dm_maxTracksPerArtist', 1, 5, 1),
      repeatCooldownDays: int('dm_repeatCooldownDays', 0, 60, 5),
      favoriteRepeatDays: int('dm_favoriteRepeatDays', 0, 60, 7),
      otherRepeatDays: int('dm_otherRepeatDays', 0, 30, 3),
      featureProfile: oneOf('dm_featureProfile', FEATURE_PROFILES, 'none'),
      camelotFocus: String(req.body?.dm_camelotFocus || '').trim().toUpperCase(),
      camelotMode: oneOf('dm_camelotMode', CAMELOT_MODES, 'exact'),
      useSonicOrdering: dailyMixFinalOrdering === 'plexSonic' || dailyMixFinalOrdering === 'plexSonicLoudness',
      useLoudnessOrdering: dailyMixFinalOrdering === 'loudness' || dailyMixFinalOrdering === 'plexSonicLoudness',
      loudnessLookahead: int('dm_loudnessLookahead', 2, 10, 4),
      maxLoudnessStepDb: int('dm_maxLoudnessStepDb', 1, 20, 6),
      sonicSeedCount: int('dm_sonicSeedCount', 1, 10, 3),
      sonicExpansionLimit: int('dm_sonicExpansionLimit', 1, 50, 12),
      sonicMaxDistance: pct('dm_sonicMaxDistance', 35),
      finalOrdering: dailyMixFinalOrdering,
      sonicStrategy: oneOf('dm_sonicStrategy', SONIC_STRATEGIES, 'balanced'),
      trackFilters: parseFilters('dm'),
    };
    const curatorr = {
      sortBy: oneOf('ct_sortBy', PLAYLIST_SORT_VALUES, 'default'),
      targetTracks: int('ct_targetTracks', 1, 200, 48),
      discoveryRatio: pct('ct_discoveryRatio', 35),
      maxTracksPerArtist: int('ct_maxTracksPerArtist', 1, 5, 2),
      repeatCooldownDays: int('ct_repeatCooldownDays', 0, 90, 14),
      featureProfile: oneOf('ct_featureProfile', FEATURE_PROFILES, 'none'),
      camelotFocus: String(req.body?.ct_camelotFocus || '').trim().toUpperCase(),
      camelotMode: oneOf('ct_camelotMode', CAMELOT_MODES, 'exact'),
      useSonicOrdering: curatorrFinalOrdering === 'plexSonic' || curatorrFinalOrdering === 'plexSonicLoudness',
      useLoudnessOrdering: curatorrFinalOrdering === 'loudness' || curatorrFinalOrdering === 'plexSonicLoudness',
      loudnessLookahead: int('ct_loudnessLookahead', 2, 10, 4),
      maxLoudnessStepDb: int('ct_maxLoudnessStepDb', 1, 20, 6),
      sonicSeedCount: int('ct_sonicSeedCount', 1, 10, 4),
      sonicExpansionLimit: int('ct_sonicExpansionLimit', 1, 50, 16),
      sonicMaxDistance: pct('ct_sonicMaxDistance', 35),
      finalOrdering: curatorrFinalOrdering,
      sonicStrategy: oneOf('ct_sonicStrategy', SONIC_STRATEGIES, 'balanced'),
      trackFilters: parseFilters('ct'),
    };
    const enableDailyMix = req.body?.enableDailyMix === 'on';
    const enableCuratorr = req.body?.enableCuratorr === 'on';
    const enableCrescive = req.body?.enableCrescive === 'on';
    const enableCurative = req.body?.enableCurative === 'on';
    const wasDailyMix = config.smartPlaylist?.enableDailyMix !== false;
    const wasCuratorr = config.smartPlaylist?.enableCuratorr !== false;
    const wasCrescive = config.smartPlaylist?.enableCrescive !== false;
    const wasCurative = config.smartPlaylist?.enableCurative !== false;
    saveConfig({
      ...config,
      smartPlaylist: {
        ...config.smartPlaylist,
        enableDailyMix,
        enableCuratorr,
        enableCrescive,
        enableCurative,
        dailyMix,
        curatorr,
        crescive,
        curative,
      },
    });

    // Remove playlists for any type that was just disabled
    if (wasDailyMix && !enableDailyMix) {
      playlistService.removeSmartPlaylistType('daily-mix').catch((err) => pushLog({ level: 'warn', app: 'playlist', action: 'daily-mix.remove', message: `Error removing Daily Mix playlists: ${err.message}` }));
    }
    if (wasCuratorr && !enableCuratorr) {
      playlistService.removeSmartPlaylistType('curatorr').catch((err) => pushLog({ level: 'warn', app: 'playlist', action: 'curatorr.remove', message: `Error removing Curatorr playlists: ${err.message}` }));
    }
    if (wasCrescive && !enableCrescive) {
      playlistService.removeSmartPlaylistType('crescive').catch((err) => pushLog({ level: 'warn', app: 'playlist', action: 'crescive.remove', message: `Error removing crescive playlists: ${err.message}` }));
    }
    if (wasCurative && !enableCurative) {
      playlistService.removeSmartPlaylistType('curative').catch((err) => pushLog({ level: 'warn', app: 'playlist', action: 'curative.remove', message: `Error removing curative playlists: ${err.message}` }));
    }

    return res.redirect('/settings?tab=smart-playlist&success=1');
  });

  // ── Discovery settings ────────────────────────────────────────────────────

  app.post('/settings/discovery', requireSettingsAdmin, (req, res) => {
    const config = loadConfig();
    const lastfmApiKey = String(req.body?.lastfmApiKey || '').trim();
    const region = String(req.body?.region || DEFAULT_LASTFM_REGION).trim().toLowerCase() || DEFAULT_LASTFM_REGION;
    const showTrendingArtists = Boolean(req.body?.showTrendingArtists);
    const showTrendingTracks  = Boolean(req.body?.showTrendingTracks);
    const showSimilarArtists  = Boolean(req.body?.showSimilarArtists);
    const similarArtistThreshold = Math.max(1, Math.min(5, Number(req.body?.similarArtistThreshold) || 3));
    const similarArtistMinRole = ['admin', 'co-admin', 'power-user', 'user', 'disabled'].includes(req.body?.similarArtistMinRole)
      ? req.body.similarArtistMinRole : 'power-user';
    // A newly saved key (or a key whose owner has just subscribed) gets a fresh try.
    clearLastfmKeyRejection();
    const listenbrainzFallback = Boolean(req.body?.listenbrainzFallback);
    saveConfig({ ...config, discovery: { lastfmApiKey, region, listenbrainzFallback, showTrendingArtists, showTrendingTracks, showSimilarArtists, similarArtistThreshold, similarArtistMinRole } });
    return res.redirect('/settings?tab=discovery&success=1');
  });

  // ── Artist filters ────────────────────────────────────────────────────────

  app.post('/settings/filters', requireSettingsAdmin, (req, res) => {
    const userPlexId = String(req.session?.user?.username || '').trim();
    const existingPrefs = userPlexId ? getUserPreferences(db, userPlexId) : { likedGenres: [], ignoredGenres: [], likedArtists: [], ignoredArtists: [], userWizardCompleted: false };
    const parseCsv = (value) => {
      const values = Array.isArray(value) ? value : [value];
      return dedupeMasterArtistNames(values
        .flatMap((entry) => String(entry || '').split(/[\n,]/))
        .map((entry) => entry.trim())
        .filter(Boolean));
    };
    const mustInclude = parseCsv(req.body?.mustIncludeArtists);
    const neverInclude = parseCsv(req.body?.neverIncludeArtists);
    saveUserPreferences(db, userPlexId, {
      likedGenres: existingPrefs.likedGenres || [],
      ignoredGenres: existingPrefs.ignoredGenres || [],
      likedArtists: mustInclude,
      ignoredArtists: neverInclude,
      userWizardCompleted: Boolean(existingPrefs.userWizardCompleted),
    });
    return res.redirect('/settings?tab=filters&success=1');
  });

  app.post('/user-settings/filters', requireUser, (req, res) => {
    const userPlexId = String(req.session?.user?.username || '').trim();
    const existingPrefs = userPlexId ? getUserPreferences(db, userPlexId) : { likedGenres: [], ignoredGenres: [], likedArtists: [], ignoredArtists: [], userWizardCompleted: false };
    const parseCsv = (value) => {
      const values = Array.isArray(value) ? value : [value];
      return dedupeMasterArtistNames(values
        .flatMap((entry) => String(entry || '').split(/[\n,]/))
        .map((entry) => entry.trim())
        .filter(Boolean));
    };
    const mustInclude = parseCsv(req.body?.mustIncludeArtists);
    const neverInclude = parseCsv(req.body?.neverIncludeArtists);
    saveUserPreferences(db, userPlexId, {
      likedGenres: existingPrefs.likedGenres || [],
      ignoredGenres: existingPrefs.ignoredGenres || [],
      likedArtists: mustInclude,
      ignoredArtists: neverInclude,
      userWizardCompleted: Boolean(existingPrefs.userWizardCompleted),
    });
    return res.redirect('/user-settings?success=filters-updated');
  });

  // ── Local users ───────────────────────────────────────────────────────────

  app.post('/settings/local-users/add', requireAdmin, (req, res) => {
    const config = loadConfig();
    const username = String(req.body?.username || '').trim();
    const email = String(req.body?.email || '').trim();
    const password = String(req.body?.password || '');
    const role = ['admin', 'co-admin', 'power-user', 'user', 'guest', 'disabled'].includes(req.body?.role)
      ? req.body.role : 'user';

    if (!username) return res.redirect('/settings?tab=users&error=username-required');
    if (email && !isValidEmail(email)) return res.redirect('/settings?tab=users&error=email-invalid');
    const pwErr = validateLocalPasswordStrength(password);
    if (pwErr) return res.redirect(`/settings?tab=users&error=${encodeURIComponent(pwErr)}`);

    const users = resolveLocalUsers(config);
    if (users.find((u) => u.username.toLowerCase() === username.toLowerCase())) {
      return res.redirect('/settings?tab=users&error=username-taken');
    }
    // A Plex account with a password sign-in already answers to this name.
    if (ctx.findPlexPasswordLogin?.(config, username) || (email && ctx.findPlexPasswordLogin?.(config, email))) {
      return res.redirect('/settings?tab=users&error=username-taken');
    }

    const salt = crypto.randomBytes(16).toString('hex');
    const newUser = {
      username, email, role,
      passwordHash: hashPassword(password, salt),
      salt, avatar: '',
      createdBy: 'system', setupAccount: false, systemCreated: true,
      createdAt: new Date().toISOString(),
    };

    saveConfig({ ...config, users: serializeLocalUsers([...users, newUser]) });
    pushLog({ level: 'info', app: 'settings', action: 'user.add', message: `Local user added: ${username}` });
    return res.redirect('/settings?tab=users&success=1');
  });

  // Admins can remove (not set) a Plex account's password sign-in.
  app.post('/settings/plex-password/remove', requireAdmin, (req, res) => {
    const plexId = String(req.body?.plexId || '').trim();
    const config = loadConfig();
    const logins = ctx.resolvePlexPasswordLogins?.(config) || {};
    if (!plexId || !logins[plexId]) return res.redirect('/settings?tab=users&error=' + encodeURIComponent('That password sign-in no longer exists.') + '#plex-password-logins');
    const { [plexId]: removed, ...rest } = logins;
    saveConfig({ ...config, plexPasswordLogins: rest });
    pushLog({ level: 'info', app: 'settings', action: 'plex-password.admin-remove', message: `Admin removed password sign-in for Plex account ${removed.username || plexId}` });
    return res.redirect('/settings?tab=users&success=plex-password-removed#plex-password-logins');
  });

  app.post('/settings/local-users/role', requireAdmin, (req, res) => {
    const config = loadConfig();
    const username = String(req.body?.username || '').trim();
    const role = ['admin', 'co-admin', 'power-user', 'user', 'guest', 'disabled'].includes(req.body?.role)
      ? req.body.role
      : 'user';
    if (!username) return res.redirect('/settings?tab=users&error=username-required');

    const users = resolveLocalUsers(config);
    const idx = findLocalUserIndex(users, { username });
    if (idx < 0) return res.redirect('/settings?tab=users&error=not-found');

    const target = users[idx];
    if (target.isSetupAdmin || target.setupAccount) {
      return res.redirect('/settings?tab=users&error=cannot-change-setup-admin');
    }

    const currentSessionUser = String(req.session?.user?.username || '').trim().toLowerCase();
    if (currentSessionUser && currentSessionUser === String(target.username || '').trim().toLowerCase() && role !== 'admin') {
      return res.redirect('/settings?tab=users&error=cannot-demote-current-session');
    }

    if (target.role === 'admin' && role !== 'admin') {
      const otherAdminExists = users.some((entry, index) => index !== idx && entry.role === 'admin');
      if (!otherAdminExists) return res.redirect('/settings?tab=users&error=last-admin');
    }

    const updatedUsers = users.map((entry, index) => (index === idx ? { ...entry, role } : entry));
    saveConfig({ ...config, users: serializeLocalUsers(updatedUsers) });
    pushLog({ level: 'info', app: 'settings', action: 'user.role', message: `Updated role for ${username} to ${role}` });
    return res.redirect('/settings?tab=users&success=1');
  });

  app.post('/settings/local-users/remove', requireAdmin, (req, res) => {
    const config = loadConfig();
    const username = String(req.body?.username || '').trim();
    if (!username) return res.redirect('/settings?tab=users&error=username-required');

    const users = resolveLocalUsers(config);
    const idx = findLocalUserIndex(users, { username });
    if (idx < 0) return res.redirect('/settings?tab=users&error=not-found');

    const target = users[idx];
    if (target.isSetupAdmin || target.setupAccount) {
      return res.redirect('/settings?tab=users&error=cannot-remove-setup-admin');
    }

    const updated = users.filter((_, i) => i !== idx);
    saveConfig({ ...config, users: serializeLocalUsers(updated) });
    pushLog({ level: 'info', app: 'settings', action: 'user.remove', message: `Local user removed: ${username}` });
    return res.redirect('/settings?tab=users&success=1');
  });

  // ── Plex admins/co-admins ─────────────────────────────────────────────────

  app.post('/settings/plex-admins', requireAdmin, (req, res) => {
    const admins = String(req.body?.admins || '').split(/[\n,]/).map((s) => s.trim()).filter(Boolean);
    const coAdmins = String(req.body?.coAdmins || '').split(/[\n,]/).map((s) => s.trim()).filter(Boolean);
    const powerUsers = String(req.body?.powerUsers || '').split(/[\n,]/).map((s) => s.trim()).filter(Boolean);
    const guests = String(req.body?.guests || '').split(/[\n,]/).map((s) => s.trim()).filter(Boolean);
    const disabledUsers = String(req.body?.disabledUsers || '').split(/[\n,]/).map((s) => s.trim()).filter(Boolean);
    saveAdmins(admins);
    saveCoAdmins(coAdmins);
    savePowerUsers(powerUsers);
    saveGuestUsers(guests);
    saveDisabledUsers(disabledUsers);
    return res.redirect('/settings?tab=users&success=1');
  });

  app.get('/settings/plex-users', requireAdmin, async (_req, res) => {
    const config = loadConfig();
    const { token, machineId } = config.plex || {};
    if (!token) return res.status(400).json({ error: 'Plex not configured.' });

    const curatorrLoginStore = config?.userLogins?.curatorr && typeof config.userLogins.curatorr === 'object'
      ? config.userLogins.curatorr
      : {};
    const plexLoginStore = config?.userLogins?.plex && typeof config.userLogins.plex === 'object'
      ? config.userLogins.plex
      : {};
    const admins = loadAdmins();
    const coAdmins = loadCoAdmins();
    const powerUsers = loadPowerUsers();
    const guests = loadGuestUsers();
    const disabledUsers = loadDisabledUsers();
    const ownerKey = admins[0] ? String(admins[0]).trim().toLowerCase() : '';
    const hasMatch = (list, ids) => {
      const set = new Set((Array.isArray(list) ? list : []).map((entry) => String(entry || '').trim().toLowerCase()).filter(Boolean));
      return ids.some((id) => set.has(id));
    };
    const resolveLogin = (ids) => {
      for (const id of ids) {
        if (curatorrLoginStore[id]) return curatorrLoginStore[id];
      }
      for (const id of ids) {
        if (plexLoginStore[id]) return plexLoginStore[id];
      }
      return '';
    };
    const normalizePlexLastSeen = (value) => {
      const raw = String(value || '').trim();
      if (!raw) return '';
      const numeric = Number(raw);
      if (Number.isFinite(numeric) && numeric > 0) {
        const stamp = numeric > 1e12 ? numeric : numeric * 1000;
        const date = new Date(stamp);
        return Number.isNaN(date.getTime()) ? '' : date.toISOString();
      }
      const parsed = Date.parse(raw);
      return Number.isNaN(parsed) ? '' : new Date(parsed).toISOString();
    };

    try {
      pushLog({ level: 'info', app: 'plex', action: 'users', message: 'Fetching Plex users for settings.' });

      // Fetch managed/home/shared users and the token owner in parallel.
      // plex.tv/api/users intentionally omits the server owner, so we fetch
      // them separately via /api/v2/user and inject them at the top of the list.
      const [usersRes, ownerUser] = await Promise.all([
        fetch('https://plex.tv/api/users', { headers: { Accept: 'application/xml', 'X-Plex-Token': token } }),
        fetchPlexUser(token).catch(() => null),
      ]);
      if (!usersRes.ok) throw new Error(`Failed to fetch Plex users (${usersRes.status})`);
      const xmlText = await usersRes.text();
      const users = parsePlexUsers(xmlText, { machineId: machineId || '' });

      const mapUser = (user, forceOwner = false) => {
        const ids = normalizeIdentityList([
          user.email,
          user.username,
          user.title,
          user.id,
          user.uuid,
        ]).map((entry) => entry.toLowerCase());
        const identifier = user.email || user.username || user.title || user.id || user.uuid || 'plex-user';
        const locked = forceOwner || (ownerKey ? ids.includes(ownerKey) : false);
        let role = 'user';
        if (locked) role = 'admin';
        else if (hasMatch(disabledUsers, ids)) role = 'disabled';
        else if (hasMatch(admins, ids)) role = 'admin';
        else if (hasMatch(coAdmins, ids)) role = 'co-admin';
        else if (hasMatch(powerUsers, ids)) role = 'power-user';
        else if (hasMatch(guests, ids)) role = 'guest';

        return {
          id: user.id || user.uuid || identifier,
          name: user.title || user.username || user.email || 'Plex User',
          username: user.username || '',
          email: user.email || '',
          identifier,
          lastPlexSeen: normalizePlexLastSeen(user.lastSeenAt || ''),
          lastCuratorrLogin: resolveLogin(ids),
          role,
          locked,
        };
      };

      const payload = users.map((u) => mapUser(u));

      // Inject the server owner at the top if they aren't already in the list.
      if (ownerUser) {
        const ownerIds = new Set(
          normalizeIdentityList([ownerUser.email, ownerUser.username, ownerUser.title, String(ownerUser.id || ''), String(ownerUser.uuid || '')])
            .map((v) => v.toLowerCase()),
        );
        const alreadyPresent = payload.some((u) => [u.email, u.username, u.identifier, u.id]
          .some((v) => v && ownerIds.has(String(v).toLowerCase())));
        if (!alreadyPresent) {
          payload.unshift(mapUser({
            id: String(ownerUser.id || ''),
            uuid: String(ownerUser.uuid || ''),
            username: ownerUser.username || '',
            email: ownerUser.email || '',
            title: ownerUser.title || ownerUser.username || ownerUser.email || '',
            lastSeenAt: '',
          }, true));
        }
      }

      return res.json({ ok: true, users: payload });
    } catch (err) {
      pushLog({ level: 'error', app: 'plex', action: 'users', message: safeMessage(err) });
      return res.status(500).json({ error: safeMessage(err) });
    }
  });

  // ── Jellyfin / Emby user list for role assignment ─────────────────────────
  app.get('/settings/ms-users', requireAdmin, async (_req, res) => {
    const config = loadConfig();
    const msType = String(config?.mediaServer?.type || 'plex').trim().toLowerCase();
    if (msType !== 'jellyfin' && msType !== 'emby' && msType !== 'navidrome') {
      return res.status(400).json({ error: 'This endpoint is only available for Jellyfin/Emby.' });
    }
    const msCfg = config?.[msType] || {};
    const msUrl  = String(msCfg?.url    || '').trim();
    const msKey  = String(msCfg?.apiKey || '').trim();
    if (!msUrl || !msKey) return res.status(400).json({ error: `${msType} not configured.` });

    const curatorrLoginStore = config?.userLogins?.curatorr && typeof config.userLogins.curatorr === 'object'
      ? config.userLogins.curatorr : {};
    const admins         = loadAdmins();
    const coAdmins       = loadCoAdmins();
    const powerUsers     = loadPowerUsers();
    const guests         = loadGuestUsers();
    const disabledUsers  = loadDisabledUsers();
    const ownerKey       = admins[0] ? String(admins[0]).trim().toLowerCase() : '';
    const hasMatch = (list, ids) => {
      const set = new Set((Array.isArray(list) ? list : []).map((e) => String(e || '').trim().toLowerCase()).filter(Boolean));
      return ids.some((id) => set.has(id));
    };
    const resolveLogin = (ids) => {
      for (const id of ids) if (curatorrLoginStore[id]) return curatorrLoginStore[id];
      return '';
    };
    const lastPlayStmt = db.prepare('SELECT MAX(started_at) AS last_play_at FROM play_events WHERE user_plex_id = ?');

    try {
      const adapter = msType === 'navidrome' ? navidromeAdapter : (msType === 'emby' ? embyAdapter : jellyfinAdapter);
      const users   = await adapter.getUsers(msUrl, msKey);
      const payload = users.map((u) => {
        const identifier = u.name;
        const ids = [u.name.toLowerCase()];
        const locked = ownerKey ? ids.includes(ownerKey) : false;
        let role = 'user';
        if (locked) role = 'admin';
        else if (hasMatch(disabledUsers, ids)) role = 'disabled';
        else if (hasMatch(admins, ids))        role = 'admin';
        else if (hasMatch(coAdmins, ids))      role = 'co-admin';
        else if (hasMatch(powerUsers, ids))    role = 'power-user';
        else if (hasMatch(guests, ids))        role = 'guest';
        const lastPlayAt = Number(lastPlayStmt.get(identifier)?.last_play_at || 0);
        const lastPlayIso = lastPlayAt ? new Date(lastPlayAt).toISOString() : '';
        return {
          id: u.id,
          name: u.name,
          username: u.name,
          email: '',
          identifier,
          lastPlexSeen: lastPlayIso,
          lastCuratorrLogin: resolveLogin(ids),
          role,
          locked,
        };
      });
      return res.json({ ok: true, users: payload });
    } catch (err) {
      pushLog({ level: 'error', app: msType, action: 'users', message: safeMessage(err) });
      return res.status(500).json({ error: safeMessage(err) });
    }
  });

  app.post('/settings/roles', requireAdmin, (req, res) => {
    const roles = Array.isArray(req.body?.roles) ? req.body.roles : [];
    const admins = loadAdmins();
    const owner = admins[0] ? String(admins[0]).trim() : '';
    const ownerKey = owner.toLowerCase();
    const nextAdmins = owner ? [owner] : [];
    const nextCoAdmins = [];
    const nextPowerUsers = [];
    const nextGuests = [];
    const nextDisabledUsers = [];
    const seen = new Set();
    const pushUnique = (bucket, target, value) => {
      const raw = String(value || '').trim();
      if (!raw) return;
      const key = raw.toLowerCase();
      if (seen.has(`${bucket}:${key}`)) return;
      seen.add(`${bucket}:${key}`);
      target.push(raw);
    };

    roles.forEach((entry) => {
      const identifier = String(entry?.identifier || '').trim();
      const role = String(entry?.role || 'user').trim().toLowerCase();
      if (!identifier) return;
      if (ownerKey && identifier.toLowerCase() === ownerKey) return;
      if (role === 'admin') pushUnique('admin', nextAdmins, identifier);
      else if (role === 'co-admin') pushUnique('co-admin', nextCoAdmins, identifier);
      else if (role === 'power-user') pushUnique('power-user', nextPowerUsers, identifier);
      else if (role === 'guest') pushUnique('guest', nextGuests, identifier);
      else if (role === 'disabled') pushUnique('disabled', nextDisabledUsers, identifier);
    });

    saveAdmins(nextAdmins);
    saveCoAdmins(nextCoAdmins);
    savePowerUsers(nextPowerUsers);
    saveGuestUsers(nextGuests);
    saveDisabledUsers(nextDisabledUsers);
    return res.json({ ok: true });
  });

  // ── User settings (self) ──────────────────────────────────────────────────

  app.post('/user-settings/password', requireUser, (req, res) => {
    const config = loadConfig();
    const sessionUser = req.session.user;
    if (String(sessionUser.source || '').toLowerCase() !== 'local') {
      return res.redirect('/user-settings?error=not-local');
    }

    const current = String(req.body?.currentPassword || '');
    const newPw = String(req.body?.newPassword || '');
    const confirm = String(req.body?.confirmPassword || '');

    const users = resolveLocalUsers(config);
    const idx = findLocalUserIndex(users, { username: sessionUser.username, email: sessionUser.email });
    if (idx < 0) return res.redirect('/user-settings?error=not-found');

    const { verifyPassword } = ctx;
    if (!verifyPassword(current, users[idx])) {
      return res.redirect('/user-settings?error=wrong-password');
    }

    const pwErr = validateLocalPasswordStrength(newPw);
    if (pwErr) return res.redirect(`/user-settings?error=${encodeURIComponent(pwErr)}`);
    if (newPw !== confirm) return res.redirect('/user-settings?error=passwords-mismatch');

    const salt = crypto.randomBytes(16).toString('hex');
    const updatedUsers = users.map((u, i) => i === idx ? { ...u, passwordHash: hashPassword(newPw, salt), salt } : u);
    saveConfig({ ...config, users: serializeLocalUsers(updatedUsers) });
    return res.redirect('/user-settings?success=password-changed');
  });

  // ── Password sign-in for a Plex account ──────────────────────────────────

  // Setting or changing it needs a real Plex sign-in, so someone who only has
  // the password cannot use it to lock the owner out. Removing it is allowed
  // either way, since that only takes access away.
  app.post('/user-settings/plex-password', requireUser, (req, res) => {
    const sessionUser = req.session.user;
    const plexId = String(sessionUser?.plexId || '').trim();
    if (String(sessionUser?.source || '').toLowerCase() !== 'plex' || !plexId) {
      return res.redirect('/user-settings?error=' + encodeURIComponent('Only Plex accounts can add a password sign-in.'));
    }
    if (sessionUser.authMethod === 'password') {
      return res.redirect('/user-settings?error=' + encodeURIComponent('Sign in with Plex to set or change this password.'));
    }
    const newPw = String(req.body?.newPassword || '');
    const confirm = String(req.body?.confirmPassword || '');
    const pwErr = validateLocalPasswordStrength(newPw);
    if (pwErr) return res.redirect(`/user-settings?error=${encodeURIComponent(pwErr)}`);
    if (newPw !== confirm) return res.redirect('/user-settings?error=passwords-mismatch');

    const config = loadConfig();
    const names = [sessionUser.username, sessionUser.email].map((v) => String(v || '').trim().toLowerCase()).filter(Boolean);
    const clash = resolveLocalUsers(config).some((u) => names.includes(String(u.username || '').trim().toLowerCase())
      || (u.email && names.includes(String(u.email).trim().toLowerCase())));
    if (clash) {
      return res.redirect('/user-settings?error=' + encodeURIComponent('A local Curatorr account already uses this username or email. Ask an admin to rename or remove it first.'));
    }
    const other = names.map((name) => ctx.findPlexPasswordLogin?.(config, name)).find((found) => found && found.plexId !== plexId);
    if (other) {
      return res.redirect('/user-settings?error=' + encodeURIComponent('Another Plex account already uses this username or email for password sign-in.'));
    }

    const salt = crypto.randomBytes(16).toString('hex');
    const existing = ctx.resolvePlexPasswordLogins?.(config) || {};
    saveConfig({
      ...config,
      plexPasswordLogins: {
        ...existing,
        [plexId]: {
          username: sessionUser.username,
          email: sessionUser.email || '',
          avatar: sessionUser.avatar || '',
          passwordHash: hashPassword(newPw, salt),
          salt,
          updatedAt: Date.now(),
        },
      },
    });
    pushLog({ level: 'info', app: 'settings', action: 'plex-password.set', message: `Password sign-in set for Plex account ${sessionUser.username}` });
    return res.redirect('/user-settings?success=plex-password-set');
  });

  app.post('/user-settings/plex-password/remove', requireUser, (req, res) => {
    const sessionUser = req.session.user;
    const plexId = String(sessionUser?.plexId || '').trim();
    if (String(sessionUser?.source || '').toLowerCase() !== 'plex' || !plexId) {
      return res.redirect('/user-settings?error=' + encodeURIComponent('Only Plex accounts can add a password sign-in.'));
    }
    const config = loadConfig();
    const { [plexId]: _removed, ...rest } = ctx.resolvePlexPasswordLogins?.(config) || {};
    saveConfig({ ...config, plexPasswordLogins: rest });
    pushLog({ level: 'info', app: 'settings', action: 'plex-password.remove', message: `Password sign-in removed for Plex account ${sessionUser.username}` });
    return res.redirect('/user-settings?success=plex-password-removed');
  });

  app.post('/user-settings/avatar', requireUser, (req, res) => {
    const config = loadConfig();
    const sessionUser = req.session.user;

    const result = parseUserAvatarDataUrl(req.body?.avatarData);
    if (!result.ok) return res.redirect(`/user-settings?error=${encodeURIComponent(result.error)}`);

    const avatarPath = saveCustomUserAvatar(result.buffer, result.ext, sessionUser.username);
    if (!avatarPath) return res.redirect('/user-settings?error=avatar-save-failed');

    // Update local user record if local auth
    if (String(sessionUser.source || '').toLowerCase() === 'local') {
      const users = resolveLocalUsers(config);
      const idx = findLocalUserIndex(users, { username: sessionUser.username });
      if (idx >= 0) {
        const updatedUsers = users.map((u, i) => i === idx ? { ...u, avatar: avatarPath } : u);
        saveConfig({ ...config, users: serializeLocalUsers(updatedUsers) });
      }
    }

    // Update session
    req.session.user = { ...req.session.user, avatar: normalizeStoredAvatarPath(avatarPath) };
    return res.redirect('/user-settings?success=avatar-updated');
  });

  // ── Theme ─────────────────────────────────────────────────────────────────

  app.post('/user-settings/theme', requireUser, (req, res) => {
    const config = loadConfig();
    const { normalizeThemeSettings, serializeUserThemePreferences } = ctx;
    const settings = normalizeThemeSettings({
      mode: req.body?.mode ?? req.body?.theme_mode,
      brandTheme: req.body?.brandTheme ?? req.body?.theme_brand_theme,
      customColor: req.body?.customColor ?? req.body?.theme_custom_color,
      sidebarInvert: req.body?.sidebarInvert ?? req.body?.theme_sidebar_invert,
      squareCorners: req.body?.squareCorners ?? req.body?.theme_square_corners,
      bgMotion: req.body?.bgMotion ?? req.body?.theme_bg_motion,
      carouselFreeScroll: req.body?.carouselFreeScroll ?? req.body?.theme_carousel_free_scroll,
      hideScrollbars: req.body?.hideScrollbars ?? req.body?.theme_hide_scrollbars,
    });
    const updated = serializeUserThemePreferences(config, req.session.user, settings);
    saveConfig(updated);
    return res.redirect('/user-settings?success=theme-updated');
  });

  // ── Curation preset ───────────────────────────────────────────────────────

  app.post('/user-settings/preset', requireUser, (req, res) => {
    const userPlexId = String(req.session?.user?.username || '').trim();
    const preset = String(req.body?.preset || '').trim();
    if (!preset || !PRESET_VALUES[preset]) {
      return res.redirect('/user-settings?error=invalid-preset');
    }
    const prefs = getUserPreferences(db, userPlexId);
    saveUserPreferences(db, userPlexId, { ...prefs, smartConfig: { preset } });
    return res.redirect('/user-settings?success=preset-updated');
  });

  // ── Last.fm username ──────────────────────────────────────────────────────

  app.post('/user-settings/lastfm', requireUser, (req, res) => {
    const userPlexId = String(req.session?.user?.username || '').trim();
    if (!userPlexId) return res.redirect('/user-settings?error=not-found');
    const lastfmUsername = String(req.body?.lastfmUsername || '').trim();
    const prefs = getUserPreferences(db, userPlexId);
    saveUserPreferences(db, userPlexId, {
      ...prefs,
      lastfmUsername,
      lastfmEnabledStations: [],
    });
    return res.redirect('/user-settings?success=lastfm-updated');
  });

  app.post('/user-settings/listenbrainz', requireUser, (req, res) => {
    const userPlexId = String(req.session?.user?.username || '').trim();
    if (!userPlexId) return res.redirect('/user-settings?error=not-found');
    const listenbrainzUsername = String(req.body?.listenbrainzUsername || '').trim();
    const listenbrainzToken = String(req.body?.listenbrainzToken || '').trim();
    const prefs = getUserPreferences(db, userPlexId);
    saveUserPreferences(db, userPlexId, {
      ...prefs,
      listenbrainzUsername,
      listenbrainzToken,
      listenbrainzEnabledPlaylists: [],
    });
    pushLog({
      level: 'info',
      app: 'listenbrainz',
      action: 'settings.saved',
      message: `ListenBrainz settings saved for ${userPlexId}.`,
      meta: {
        username: listenbrainzUsername,
        enabledPlaylists: [],
        tokenConfigured: Boolean(listenbrainzToken),
      },
    });
    return res.redirect('/user-settings?success=listenbrainz-updated');
  });

  app.get('/user-settings/spotify/connect', requireUser, (req, res) => {
    if (!spotifyService?.isConfigured()) return res.redirect('/user-settings?error=spotify-not-configured');
    const state = globalThis.crypto?.randomUUID ? globalThis.crypto.randomUUID() : `${Date.now().toString(36)}${Math.random().toString(36).slice(2, 8)}`;
    const returnTo = sanitizeRelativeReturnPath(req.query?.returnTo, '/user-settings');
    const userPlexId = String(req.session?.user?.username || '').trim();
    if (!userPlexId) return res.redirect('/user-settings?error=not-found');
    try {
      const requestBase = resolvePublicBaseUrl(req);
      const auth = spotifyService.getAuthorizationUrl({
        baseUrl: requestBase,
        state,
      });
      const pending = {
        provider: 'spotify',
        state,
        returnTo,
        redirectUri: auth.redirectUri,
        userPlexId,
        createdAt: Date.now(),
      };
      rememberPendingOAuth(pending);
      req.session.spotifyAuth = pending;
      return res.redirect(auth.url);
    } catch (err) {
      return res.redirect(`/user-settings?error=${encodeURIComponent(String(err?.message || 'spotify-connect-failed'))}`);
    }
  });

  app.get('/user-settings/spotify/callback', async (req, res) => {
    const state = String(req.query?.state || '').trim();
    const sessionPending = req.session?.spotifyAuth || null;
    if (req.session) delete req.session.spotifyAuth;
    const pending = consumePendingOAuth(state, 'spotify') || sessionPending;
    if (!spotifyService?.isConfigured()) return res.redirect('/user-settings?error=spotify-not-configured');
    const sessionUserPlexId = String(req.session?.user?.username || '').trim();
    const userPlexId = String(pending?.userPlexId || sessionUserPlexId || '').trim();
    if (!userPlexId) return res.redirect('/user-settings?error=not-found');
    const error = String(req.query?.error || '').trim();
    if (error) {
      return res.redirect(`${sanitizeRelativeReturnPath(pending?.returnTo, '/user-settings')}?error=${encodeURIComponent(`spotify-${error}`)}`);
    }
    const code = String(req.query?.code || '').trim();
    if (!pending || !pending.state || state !== pending.state || !code) {
      return res.redirect('/user-settings?error=spotify-auth-invalid');
    }
    if (sessionUserPlexId && sessionUserPlexId !== userPlexId) {
      return res.redirect('/user-settings?error=spotify-auth-user-mismatch');
    }
    try {
      const token = await spotifyService.exchangeCode({
        code,
        redirectUri: String(pending.redirectUri || '').trim(),
      });
      const profile = await spotifyService.getCurrentUserProfile(token.accessToken);
      const prefs = getUserPreferences(db, userPlexId);
      saveUserPreferences(db, userPlexId, {
        ...prefs,
        spotifyUserId: String(profile?.id || '').trim(),
        spotifyDisplayName: String(profile?.display_name || profile?.id || '').trim(),
        spotifyAccessToken: token.accessToken,
        spotifyRefreshToken: token.refreshToken,
        spotifyTokenExpiresAt: token.expiresAt,
      });
      const target = sanitizeRelativeReturnPath(pending.returnTo, '/user-settings');
      const sep = target.includes('?') ? '&' : '?';
      return res.redirect(`${target}${sep}success=spotify-connected`);
    } catch (err) {
      return res.redirect(`/user-settings?error=${encodeURIComponent(`spotify-auth-failed:${safeMessage(err)}`)}`);
    }
  });

  app.post('/user-settings/spotify/disconnect', requireUser, (req, res) => {
    const userPlexId = String(req.session?.user?.username || '').trim();
    if (!userPlexId) return res.redirect('/user-settings?error=not-found');
    const prefs = getUserPreferences(db, userPlexId);
    saveUserPreferences(db, userPlexId, {
      ...prefs,
      spotifyUserId: '',
      spotifyDisplayName: '',
      spotifyAccessToken: '',
      spotifyRefreshToken: '',
      spotifyTokenExpiresAt: 0,
    });
    return res.redirect('/user-settings?success=spotify-disconnected');
  });

  app.get('/user-settings/tidal/connect', requireUser, (req, res) => {
    if (!tidalService?.isConfigured()) return res.redirect('/user-settings?error=tidal-not-configured');
    const state = crypto.randomUUID();
    const returnTo = sanitizeRelativeReturnPath(req.query?.returnTo, '/user-settings');
    const userPlexId = String(req.session?.user?.username || '').trim();
    if (!userPlexId) return res.redirect('/user-settings?error=not-found');
    try {
      const { codeVerifier, codeChallenge } = tidalService.createPkcePair();
      const auth = tidalService.getAuthorizationUrl({
        baseUrl: resolvePublicBaseUrl(req),
        state,
        codeChallenge,
      });
      const pending = {
        provider: 'tidal',
        state,
        returnTo,
        redirectUri: auth.redirectUri,
        codeVerifier,
        userPlexId,
        createdAt: Date.now(),
      };
      rememberPendingOAuth(pending);
      req.session.tidalAuth = pending;
      return res.redirect(auth.url);
    } catch (err) {
      return res.redirect(`/user-settings?error=${encodeURIComponent(String(err?.message || 'tidal-connect-failed'))}`);
    }
  });

  app.get('/user-settings/tidal/callback', async (req, res) => {
    const state = String(req.query?.state || '').trim();
    const sessionPending = req.session?.tidalAuth || null;
    if (req.session) delete req.session.tidalAuth;
    const pending = consumePendingOAuth(state, 'tidal') || sessionPending;
    if (!tidalService?.isConfigured()) return res.redirect('/user-settings?error=tidal-not-configured');
    const sessionUserPlexId = String(req.session?.user?.username || '').trim();
    const userPlexId = String(pending?.userPlexId || sessionUserPlexId || '').trim();
    if (!userPlexId) return res.redirect('/user-settings?error=not-found');
    const error = String(req.query?.error || '').trim();
    if (error) {
      return res.redirect(`${sanitizeRelativeReturnPath(pending?.returnTo, '/user-settings')}?error=${encodeURIComponent(`tidal-${error}`)}`);
    }
    const code = String(req.query?.code || '').trim();
    if (!pending || !pending.state || state !== pending.state || !code || !pending.codeVerifier) {
      return res.redirect('/user-settings?error=tidal-auth-invalid');
    }
    if (sessionUserPlexId && sessionUserPlexId !== userPlexId) {
      return res.redirect('/user-settings?error=tidal-auth-user-mismatch');
    }
    try {
      const token = await tidalService.exchangeCode({
        code,
        redirectUri: String(pending.redirectUri || '').trim(),
        codeVerifier: String(pending.codeVerifier || '').trim(),
      });
      const profile = await tidalService.getCurrentUser(token.accessToken);
      const prefs = getUserPreferences(db, userPlexId);
      saveUserPreferences(db, userPlexId, {
        ...prefs,
        tidalUserId: String(profile?.id || token.userId || '').trim(),
        tidalDisplayName: String(profile?.displayName || profile?.username || '').trim(),
        tidalCountryCode: String(profile?.countryCode || '').trim(),
        tidalAccessToken: token.accessToken,
        tidalRefreshToken: token.refreshToken,
        tidalTokenExpiresAt: token.expiresAt,
      });
      const target = sanitizeRelativeReturnPath(pending.returnTo, '/user-settings');
      const sep = target.includes('?') ? '&' : '?';
      return res.redirect(`${target}${sep}success=tidal-connected`);
    } catch (err) {
      return res.redirect(`/user-settings?error=${encodeURIComponent(`tidal-auth-failed:${safeMessage(err)}`)}`);
    }
  });

  app.post('/user-settings/tidal/disconnect', requireUser, (req, res) => {
    const userPlexId = String(req.session?.user?.username || '').trim();
    if (!userPlexId) return res.redirect('/user-settings?error=not-found');
    const prefs = getUserPreferences(db, userPlexId);
    saveUserPreferences(db, userPlexId, {
      ...prefs,
      tidalUserId: '',
      tidalDisplayName: '',
      tidalCountryCode: '',
      tidalAccessToken: '',
      tidalRefreshToken: '',
      tidalTokenExpiresAt: 0,
    });
    return res.redirect('/user-settings?success=tidal-disconnected');
  });

  app.post('/user-settings/lastfm/run-backfill', requireUser, (req, res) => {
    const userPlexId = String(req.session?.user?.username || '').trim();
    if (!userPlexId) return res.status(403).json({ error: 'Not authenticated' });
    runLastfmHistoryBackfillForUser(ctx, userPlexId).catch(() => {});
    return res.json({ ok: true });
  });

  app.post('/user-settings/lastfm/reset-backfill', requireUser, (req, res) => {
    const userPlexId = String(req.session?.user?.username || '').trim();
    if (!userPlexId) return res.redirect('/user-settings?error=not-found');
    updateLastfmBackfillCursor(db, userPlexId, 0);
    return res.redirect('/user-settings?success=backfill-reset');
  });

  // ── Jobs settings ─────────────────────────────────────────────────────────

  app.post('/settings/jobs', requireAdmin, (req, res) => {
    const config = loadConfig();
    const current = config.jobs || {};
    const updated = {};
    for (const jobId of Object.keys(JOB_DEFS)) {
      if (JOB_DEFS[jobId].manualOnly) continue;
      const maxIntervalMinutes = Math.max(JOB_INTERVAL_MAX_MINUTES, Number(JOB_DEFS[jobId].defaultIntervalMinutes || 0));
      const intervalMinutes = Math.max(1, Math.min(maxIntervalMinutes, Number(req.body?.[`${jobId}_interval`]) || JOB_DEFS[jobId].defaultIntervalMinutes));
      const enabled = Boolean(req.body?.[`${jobId}_enabled`]);
      updated[jobId] = { ...current[jobId], intervalMinutes, enabled };
      jobService?.reschedule(jobId, intervalMinutes, enabled);
    }
    const enableHistoryRepair = Boolean(req.body?.tautulli_enableHistoryRepair);
    // keep smartPlaylist.syncIntervalMinutes in sync for backwards compatibility
    const syncInterval = updated.smartPlaylistSync?.intervalMinutes;
    const nextSmartPlaylist = syncInterval
      ? { ...config.smartPlaylist, syncIntervalMinutes: syncInterval }
      : config.smartPlaylist;
    saveConfig({
      ...config,
      jobs: updated,
      smartPlaylist: nextSmartPlaylist,
      tautulli: {
        ...config.tautulli,
        enableHistoryRepair,
      },
    });
    return res.redirect('/settings?tab=jobs&success=1');
  });

  // ── Jobs API ──────────────────────────────────────────────────────────────

  app.get('/api/jobs/status', requireAdmin, (req, res) => {
    res.json(jobService?.getStatus() || {});
  });

  // "Run all jobs" (no group) or "Run group": visible, enabled jobs one at a time.
  app.post('/api/jobs/run-sequence', requireAdmin, (req, res) => {
    if (!jobService) return res.status(503).json({ error: 'Job service unavailable' });
    const group = String(req.body?.group || '').trim();
    if (group && !JOB_GROUPS.some((entry) => entry.key === group)) return res.status(404).json({ error: 'Unknown job group' });
    if (jobService.getSequenceStatus().running) return res.status(409).json({ error: 'Jobs are already running in sequence.' });
    const jobIds = buildJobRunSequence(loadConfig(), group);
    if (!jobIds.length) return res.status(400).json({ error: 'No enabled jobs to run.' });
    jobService.runSequence(jobIds, { group });
    res.json({ ok: true, group, jobIds });
  });

  app.get('/api/jobs/sequence', requireAdmin, (req, res) => {
    res.json(jobService?.getSequenceStatus() || { running: false, jobIds: [], results: [] });
  });

  app.post('/api/jobs/:jobId/run', requireAdmin, (req, res) => {
    const jobId = String(req.params.jobId || '');
    if (!JOB_DEFS[jobId]) return res.status(404).json({ error: 'Unknown job' });
    if (!jobService) return res.status(503).json({ error: 'Job service unavailable' });
    let options;
    // Manual Tautulli backfill: look back further than the daily ~26h window.
    if (jobId === 'tautulliDailySync' && req.body?.days != null && req.body.days !== '') {
      const days = Number(req.body.days);
      if (!Number.isInteger(days) || days < 1 || days > 365) {
        return res.status(400).json({ error: 'Backfill days must be a whole number from 1 to 365.' });
      }
      // Never look back less than the daily job's own window.
      options = { lookbackHours: Math.max(days * 24, 26), backfillDays: days };
    }
    // Manual Plex history backfill: look back further than the default 7 days.
    if (jobId === 'plexHistorySync' && req.body?.days != null && req.body.days !== '') {
      const days = Number(req.body.days);
      if (!Number.isInteger(days) || days < 1 || days > 365) {
        return res.status(400).json({ error: 'Backfill days must be a whole number from 1 to 365.' });
      }
      options = { backfillDays: days };
    }
    if (jobService.getStatus()?.[jobId]?.isRunning) {
      return res.status(409).json({ error: 'Job is already running.' });
    }
    jobService.runJob(jobId, options).catch(() => {});
    res.json({ ok: true, jobId, startedAt: Date.now() });
  });

  // ── Global Playlist CRUD ──────────────────────────────────────────────────

  // GET /api/playlists/global — list
  app.get('/api/playlists/global', requireAdmin, (req, res) => {
    const config = loadConfig();
    res.json({ ok: true, playlists: config.globalPlaylists || [] });
  });

  // GET /api/playlists/global/:id — fetch one
  app.get('/api/playlists/global/:id', requireAdmin, (req, res, next) => {
    const id = String(req.params.id || '');
    if (id === 'preview') return next();
    const config = loadConfig();
    const playlist = (config.globalPlaylists || []).find((entry) => String(entry?.id || '') === id);
    if (!playlist) return res.status(404).json({ error: 'Not found' });
    res.json({ ok: true, playlist });
  });

  // POST /api/playlists/global — create
  app.post('/api/playlists/global', requireAdmin, (req, res) => {
    const name = String(req.body?.name || '').trim();
    if (!name) return res.status(400).json({ error: 'Name is required' });
    let artwork;
    try {
      artwork = parsePlaylistArtworkInput(req.body?.artwork, { mode: 'auto', customArtworkAsset: '', preservedArtworkAsset: '' });
    } catch (err) {
      return res.status(400).json({ error: safeMessage(err) });
    }
    const BLEND_MODES = ['average', 'intersection', 'union', 'veto'];
    const blendUsers = Array.isArray(req.body?.blendUsers) ? req.body.blendUsers.filter(Boolean) : [];
    const rules = {
      artistTiers: normaliseTriStateInput(req.body?.artistTiers),
      trackTiers:  normaliseTriStateInput(req.body?.trackTiers),
      userRatings: normaliseRatingTriStateInput(req.body?.userRatings),
      genres:      normaliseTriStateInput(req.body?.genres),
      moods:       normaliseTriStateInput(req.body?.moods),
      artistCountries: normaliseTriStateInput(req.body?.artistCountries),
      albumGenres: normaliseTriStateInput(req.body?.albumGenres),
      albumStyles: normaliseTriStateInput(req.body?.albumStyles),
      albumMoods: normaliseTriStateInput(req.body?.albumMoods),
      tags:        normaliseTriStateInput(req.body?.tags),
      decades:     normaliseTriStateInput(req.body?.decades),
      topNPerArtist: req.body?.topNPerArtist ? Number(req.body.topNPerArtist) : null,
      maxTracksPerAlbum: req.body?.maxTracksPerAlbum ? Number(req.body.maxTracksPerAlbum) : null,
      maxTracks:     req.body?.maxTracks     ? Number(req.body.maxTracks)     : null,
      sortBy: PLAYLIST_SORT_VALUES.includes(String(req.body?.sortBy || '').trim()) ? String(req.body.sortBy).trim() : 'ratingCount',
      finalOrdering: PLAYLIST_FINAL_ORDERING_VALUES.includes(String(req.body?.finalOrdering || '').trim()) ? String(req.body.finalOrdering).trim() : 'none',
      blendUsers,
      blendMode: blendUsers.length && BLEND_MODES.includes(req.body?.blendMode) ? req.body.blendMode : 'average',
      artwork,
      ...buildPlaylistFeatureRuleConfig(req.body || {}),
    };
    const gpFilters = req.body?.trackFilters !== undefined ? (() => {
      const tf = req.body.trackFilters || {};
      const tfRules = (Array.isArray(tf.rules) ? tf.rules : [])
        .filter((r) => r && r.field && r.operator && r.value != null && r.value !== '')
        .map((r) => ({ field: String(r.field), operator: String(r.operator), value: String(r.value), caseSensitive: Boolean(r.caseSensitive) }));
      const includeFolders = Array.isArray(tf.includeFolders) ? tf.includeFolders.map(String).filter(Boolean) : [];
      const excludeFolders = Array.isArray(tf.excludeFolders) ? tf.excludeFolders.map(String).filter(Boolean) : [];
      return {
        rules: tfRules,
        includeFolders,
        excludeFolders,
        deduplicateByMbid: Boolean(tf.deduplicateByMbid),
        deduplicateByArtistTitle: Boolean(tf.deduplicateByArtistTitle),
        deduplicateByDuration: Boolean(tf.deduplicateByDuration),
        deduplicateIgnoreLikelyVariants: Boolean(tf.deduplicateIgnoreLikelyVariants),
        deduplicateIgnoreLiveAlbums: Boolean(tf.deduplicateIgnoreLiveAlbums),
        preferArtistFolderOverCompilation: Boolean(tf.preferArtistFolderOverCompilation),
        preferStudioRecordings: Boolean(tf.preferStudioRecordings),
      };
    })() : undefined;
    const entry = { id: makeGlobalPlaylistId(), name, rules, trackFilters: gpFilters, enabled: true, createdAt: Date.now() };
    const config = loadConfig();
    const smartSettings = config.smartPlaylist || {};
    const preview = buildPlaylistPreviewSnapshot(db, null, rules, gpFilters, smartSettings);
    if (Number(preview.counts.trackCount || 0) <= 0) {
      return res.status(422).json({
        error: 'This setup matches 0 tracks. Adjust the filters before saving.',
        code: 'ZERO_TRACK_PLAYLIST',
        canSaveDraft: false,
        counts: preview.counts,
      });
    }
    const playlists = [...(config.globalPlaylists || []), entry];
    saveConfig({ ...config, globalPlaylists: playlists });
    pushLog({ level: 'info', app: 'playlist', action: 'global.create', message: `Global playlist created: ${name}` });
    res.json({ ok: true, playlist: entry });
    // Sync immediately in background. Blend playlists only go to blend users; regular to all.
    setImmediate(async () => {
      const syncIds = blendUsers.length
        ? blendUsers
        : getAllUserIds(db).filter((uid) => getUserPreferences(db, uid).userWizardCompleted);
      for (const userId of syncIds) {
        await playlistService?.syncGlobalPlaylist(userId, entry).catch(() => {});
      }
    });
  });

  // PUT /api/playlists/global/:id — update
  app.put('/api/playlists/global/:id', requireAdmin, (req, res) => {
    const id = String(req.params.id || '');
    const config = loadConfig();
    const playlists = config.globalPlaylists || [];
    const idx = playlists.findIndex((p) => p.id === id);
    if (idx === -1) return res.status(404).json({ error: 'Not found' });
    const existing = playlists[idx];
    const BLEND_MODES = ['average', 'intersection', 'union', 'veto'];
    const updBlendUsers = req.body?.blendUsers !== undefined
      ? (Array.isArray(req.body.blendUsers) ? req.body.blendUsers.filter(Boolean) : [])
      : (existing.rules?.blendUsers || []);
    let artwork;
    try {
      artwork = parsePlaylistArtworkInput(
        req.body?.artwork,
        normalizePlaylistArtworkState(existing.rules?.artwork || {}),
      );
    } catch (err) {
      return res.status(400).json({ error: safeMessage(err) });
    }
    const updated = {
      ...existing,
      name: req.body?.name !== undefined ? String(req.body.name).trim() || existing.name : existing.name,
      enabled: req.body?.enabled !== undefined ? Boolean(req.body.enabled) : existing.enabled,
      rules: {
        artistTiers: req.body?.artistTiers !== undefined ? normaliseTriStateInput(req.body?.artistTiers) : existing.rules?.artistTiers || [],
        trackTiers:  req.body?.trackTiers  !== undefined ? normaliseTriStateInput(req.body?.trackTiers)  : existing.rules?.trackTiers  || [],
        userRatings: req.body?.userRatings !== undefined ? normaliseRatingTriStateInput(req.body?.userRatings) : normaliseRatingTriStateInput(existing.rules?.userRatings),
        genres:      req.body?.genres      !== undefined ? normaliseTriStateInput(req.body?.genres)      : existing.rules?.genres      || [],
        moods:       req.body?.moods       !== undefined ? normaliseTriStateInput(req.body?.moods)       : existing.rules?.moods       || [],
        artistCountries: req.body?.artistCountries !== undefined ? normaliseTriStateInput(req.body?.artistCountries) : existing.rules?.artistCountries || [],
        albumGenres: req.body?.albumGenres !== undefined ? normaliseTriStateInput(req.body?.albumGenres) : existing.rules?.albumGenres || [],
        albumStyles: req.body?.albumStyles !== undefined ? normaliseTriStateInput(req.body?.albumStyles) : existing.rules?.albumStyles || [],
        albumMoods: req.body?.albumMoods !== undefined ? normaliseTriStateInput(req.body?.albumMoods) : existing.rules?.albumMoods || [],
        tags:        req.body?.tags        !== undefined ? normaliseTriStateInput(req.body?.tags)        : existing.rules?.tags        || [],
        decades:     req.body?.decades     !== undefined ? normaliseTriStateInput(req.body?.decades)     : existing.rules?.decades     || [],
        topNPerArtist: req.body?.topNPerArtist !== undefined ? (req.body.topNPerArtist ? Number(req.body.topNPerArtist) : null) : existing.rules?.topNPerArtist,
        maxTracksPerAlbum: req.body?.maxTracksPerAlbum !== undefined ? (req.body.maxTracksPerAlbum ? Number(req.body.maxTracksPerAlbum) : null) : existing.rules?.maxTracksPerAlbum,
        maxTracks:     req.body?.maxTracks     !== undefined ? (req.body.maxTracks     ? Number(req.body.maxTracks)     : null) : existing.rules?.maxTracks,
        sortBy: req.body?.sortBy !== undefined ? (PLAYLIST_SORT_VALUES.includes(String(req.body.sortBy).trim()) ? String(req.body.sortBy).trim() : 'ratingCount') : existing.rules?.sortBy || 'ratingCount',
        finalOrdering: req.body?.finalOrdering !== undefined ? (PLAYLIST_FINAL_ORDERING_VALUES.includes(String(req.body.finalOrdering).trim()) ? String(req.body.finalOrdering).trim() : 'none') : existing.rules?.finalOrdering || 'none',
        blendUsers: updBlendUsers,
        blendMode: req.body?.blendMode !== undefined
          ? (BLEND_MODES.includes(req.body.blendMode) ? req.body.blendMode : 'average')
          : (existing.rules?.blendMode || 'average'),
        artwork,
        ...buildPlaylistFeatureRuleConfig({
          ...existing.rules, ...req.body,
          featurePreset: req.body?.featurePreset !== undefined ? req.body.featurePreset : existing.rules?.featurePreset,
          bpmMin: req.body?.bpmMin !== undefined ? req.body.bpmMin : existing.rules?.bpmMin,
          bpmMax: req.body?.bpmMax !== undefined ? req.body.bpmMax : existing.rules?.bpmMax,
          energyMin: req.body?.energyMin !== undefined ? req.body.energyMin : existing.rules?.energyMin,
          energyMax: req.body?.energyMax !== undefined ? req.body.energyMax : existing.rules?.energyMax,
          danceabilityMin: req.body?.danceabilityMin !== undefined ? req.body.danceabilityMin : existing.rules?.danceabilityMin,
          danceabilityMax: req.body?.danceabilityMax !== undefined ? req.body.danceabilityMax : existing.rules?.danceabilityMax,
          camelotFocus: req.body?.camelotFocus !== undefined ? req.body.camelotFocus : existing.rules?.camelotFocus,
          camelotMode: req.body?.camelotMode !== undefined ? req.body.camelotMode : existing.rules?.camelotMode,
          lastPlayedMode: req.body?.lastPlayedMode !== undefined ? req.body.lastPlayedMode : existing.rules?.lastPlayedMode,
          lastPlayedDays: req.body?.lastPlayedDays !== undefined ? req.body.lastPlayedDays : existing.rules?.lastPlayedDays,
          playCountMin: req.body?.playCountMin !== undefined ? req.body.playCountMin : existing.rules?.playCountMin,
          playCountMax: req.body?.playCountMax !== undefined ? req.body.playCountMax : existing.rules?.playCountMax,
          excludeSkipLimited: req.body?.excludeSkipLimited !== undefined ? req.body.excludeSkipLimited : existing.rules?.excludeSkipLimited,
        }),
      },
      trackFilters: req.body?.trackFilters !== undefined ? (() => {
        const tf = req.body.trackFilters || {};
        const tfRules = (Array.isArray(tf.rules) ? tf.rules : [])
          .filter((r) => r && r.field && r.operator && r.value != null && r.value !== '')
          .map((r) => ({ field: String(r.field), operator: String(r.operator), value: String(r.value), caseSensitive: Boolean(r.caseSensitive) }));
        const includeFolders = Array.isArray(tf.includeFolders) ? tf.includeFolders.map(String).filter(Boolean) : [];
        const excludeFolders = Array.isArray(tf.excludeFolders) ? tf.excludeFolders.map(String).filter(Boolean) : [];
        return {
          rules: tfRules,
          includeFolders,
          excludeFolders,
          deduplicateByMbid: Boolean(tf.deduplicateByMbid),
          deduplicateByArtistTitle: Boolean(tf.deduplicateByArtistTitle),
          deduplicateByDuration: Boolean(tf.deduplicateByDuration),
          deduplicateIgnoreLikelyVariants: Boolean(tf.deduplicateIgnoreLikelyVariants),
          deduplicateIgnoreLiveAlbums: Boolean(tf.deduplicateIgnoreLiveAlbums),
          preferArtistFolderOverCompilation: tf.preferArtistFolderOverCompilation !== undefined
            ? Boolean(tf.preferArtistFolderOverCompilation)
            : Boolean(existing.trackFilters?.preferArtistFolderOverCompilation),
          preferStudioRecordings: tf.preferStudioRecordings !== undefined
            ? Boolean(tf.preferStudioRecordings)
            : Boolean(existing.trackFilters?.preferStudioRecordings),
        };
      })() : existing.trackFilters,
      updatedAt: Date.now(),
    };
    const smartSettings = config.smartPlaylist || {};
    const preview = buildPlaylistPreviewSnapshot(db, null, updated.rules, updated.trackFilters, smartSettings);
    if (Number(preview.counts.trackCount || 0) <= 0) {
      return res.status(422).json({
        error: 'This setup matches 0 tracks. Adjust the filters before saving.',
        code: 'ZERO_TRACK_PLAYLIST',
        canSaveDraft: false,
        counts: preview.counts,
      });
    }
    const newList = [...playlists];
    newList[idx] = updated;
    saveConfig({ ...config, globalPlaylists: newList });
    res.json({ ok: true, playlist: updated });
    // Re-sync in background when rule/name fields are changed (not just enable toggle)
    const isFullEdit = req.body?.name !== undefined || req.body?.artistTiers !== undefined;
    if (isFullEdit && updated.enabled) {
      setImmediate(async () => {
        const syncIds = updBlendUsers.length
          ? updBlendUsers
          : getAllUserIds(db).filter((uid) => getUserPreferences(db, uid).userWizardCompleted);
        for (const userId of syncIds) {
          await playlistService?.syncGlobalPlaylist(userId, updated).catch(() => {});
        }
      });
    }
  });

  // DELETE /api/playlists/global/:id
  app.delete('/api/playlists/global/:id', requireAdmin, (req, res) => {
    const id = String(req.params.id || '');
    const config = loadConfig();
    const playlists = (config.globalPlaylists || []).filter((p) => p.id !== id);
    saveConfig({ ...config, globalPlaylists: playlists });
    pushLog({ level: 'info', app: 'playlist', action: 'global.delete', message: `Global playlist deleted: ${id}` });
    res.json({ ok: true });
  });

  // GET /api/playlists/global/preview — live track/artist count estimate
  app.get('/api/playlists/global/preview', requireAdmin, async (req, res, next) => {
    try {
    let rules;
    try { rules = JSON.parse(String(req.query?.rules || '{}')); } catch { return res.status(400).json({ error: 'Invalid rules JSON' }); }
    let trackFilters;
    try { trackFilters = req.query?.trackFilters ? JSON.parse(String(req.query.trackFilters)) : undefined; } catch { trackFilters = undefined; }
    const userId = String(req.query?.userId || '').trim() || null;
    const config = loadConfig();
    const smartSettings = config.smartPlaylist || DEFAULT_SMART_PLAYLIST_SETTINGS;
    const filterResult = trackFilters
      ? applyTrackFiltersWithReport(getMasterTracks(db), trackFilters, {
          duplicateLimit: Number(req.query?.dedupeReportLimit || 20),
        })
      : { tracks: getMasterTracks(db), duplicateCount: 0, duplicateMatches: [] };
    const filteredTracks = filterResult.tracks;
    const featureFilteredTracks = applyFeaturePresetFilters(filteredTracks, rules || {});
    const result = previewGlobalPlaylist(db, rules, userId, smartSettings, featureFilteredTracks);
    let sample={};
    try {if(Number(req.query?.sampleLimit)>0)sample=await samplePlaylistPreview(db,userId,{rules,trackFilters,limit:req.query.sampleLimit},config);}catch(err){return next(err);}
    res.json({
      ...sample,
      ok: true,
      featureTrackCount: featureFilteredTracks.length,
      dedupeDuplicateCount: filterResult.duplicateCount || 0,
      dedupeDuplicateMatches: filterResult.duplicateMatches || [],
      ...result,
    });
    } catch(err) { next(err); }
  });

  // GET /api/playlists/smart/preview — live artist/track count estimate using all category pcts
  app.get('/api/playlists/smart/preview', requireAdmin, (req, res) => {
    const qp = (name, def) => Math.max(0, Math.min(1, parseFloat(req.query?.[name]) || def));
    const capMultiplier    = qp('capMultiplier',    1.0);
    const favArtistCap     = qp('favArtistTrackPct', 1.0);
    const favGenreArtPct   = qp('favGenreArtistPct', 1.0);
    const favGenreTrackCap = qp('favGenreTrackPct',  1.0);
    const otherArtPct      = qp('otherArtistPct',    1.0);
    const otherTrackCap    = qp('otherTrackPct',     1.0);

    const userId = String(req.query?.userId || req.session?.user?.username || '').trim() || null;
    const masterTracks = getMasterTracks(db);
    if (!masterTracks.length) return res.json({ ok: true, artistCount: 0, trackCount: 0 });

    // Build artist map with genres
    const artistMap = new Map();
    for (const t of masterTracks) {
      const lower = t.artistName.toLowerCase();
      if (!artistMap.has(lower)) artistMap.set(lower, { count: 0, genres: new Set() });
      const entry = artistMap.get(lower);
      entry.count++;
      for (const g of (t.genres || [])) entry.genres.add(g.toLowerCase());
    }

    const computeForUser = (uid) => {
      const scoreRows = db.prepare('SELECT artist_name, ranking_score FROM artist_stats WHERE user_plex_id = ?').all(uid);
      const scoreMap  = new Map(scoreRows.map((r) => [r.artist_name.toLowerCase(), r.ranking_score]));
      const prefs = getUserPreferences(db, uid) || {};
      const likedArtists = new Set((prefs.likedArtists || []).map((a) => a.toLowerCase()));
      const likedGenres  = new Set((prefs.likedGenres  || []).map((g) => g.toLowerCase()));
      const noPrefs = !likedArtists.size && !likedGenres.size;

      // Bucket artists for artist-count filter
      const favGenreList = [], otherList = [];
      for (const [lower, { genres }] of artistMap) {
        if (likedArtists.has(lower)) continue;
        const inFavGenre = likedGenres.size > 0 && [...genres].some((g) => likedGenres.has(g));
        if (inFavGenre) favGenreList.push(lower); else otherList.push(lower);
      }
      const byScore = (a, b) => (scoreMap.get(b) ?? 0) - (scoreMap.get(a) ?? 0);
      const favGenreIncluded = new Set(favGenreList.sort(byScore).slice(0, Math.ceil(favGenreList.length * favGenreArtPct)));
      const otherIncluded    = new Set(otherList.sort(byScore).slice(0, Math.ceil(otherList.length * otherArtPct)));

      let artistCount = 0, trackCount = 0;
      for (const [lower, { count }] of artistMap) {
        let trackCap;
        if (likedArtists.has(lower))        trackCap = favArtistCap;
        else if (favGenreIncluded.has(lower)) trackCap = favGenreTrackCap;
        else if (otherIncluded.has(lower))    trackCap = otherTrackCap;
        else if (noPrefs)                     trackCap = otherTrackCap;
        else continue;

        const rawScore = scoreMap.get(lower);
        const scoreFactor = rawScore != null ? Math.max(0, rawScore / 10) : 1.0;
        if (scoreFactor <= 0) continue;
        const pct = scoreFactor * trackCap * capMultiplier;
        artistCount++;
        trackCount += Math.max(1, Math.ceil(count * pct));
      }
      return { artistCount, trackCount };
    };

    if (userId) {
      return res.json({ ok: true, ...computeForUser(userId) });
    }
    const userIds = getAllUserIds(db);
    if (!userIds.length) return res.json({ ok: true, artistCount: artistMap.size, trackCount: masterTracks.length });
    let totalArtists = 0, totalTracks = 0;
    for (const uid of userIds) {
      const r = computeForUser(uid);
      totalArtists += r.artistCount;
      totalTracks  += r.trackCount;
    }
    res.json({ ok: true, artistCount: Math.round(totalArtists / userIds.length), trackCount: Math.round(totalTracks / userIds.length) });
  });
}
