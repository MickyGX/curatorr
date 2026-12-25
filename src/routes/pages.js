import {favouritePlayback} from '../services/library-favourites-playback.js';
import {getLibraryFavourites,includeFavouriteArtists} from '../services/library-favourites.js';
import {getAlbumLibraryPage} from '../services/album-library.js';
import {getOverviewPlaylist} from '../services/overview-playlists.js';
import {discoverySection,legacyDiscoveryUrl} from '../services/discovery-navigation.js';
import { getDiscoveryRecommendations } from '../services/discovery-editorial.js';
import { getPlaylistInsights } from '../services/playlist-insights.js';
import { getLibraryPage, getLibraryTrack } from '../services/library-page.js';
import { getArtistLibraryPage } from '../services/artist-library.js';
import { buildHistoryJournal } from '../services/history-journal.js';
import { buildListeningEditorial } from '../services/listening-editorial.js';
import { buildReportPatterns } from '../services/report-patterns.js';
// Page routes — HTML views

import { ARTIST_RECOMMENDATION_MODEL_VERSION } from '../services/recommendations.js';
import { isListenbrainzFallbackEnabled } from '../services/listenbrainz-discovery.js';
import {
  getPlayStats,
  getTopArtists,
  getTopTracks,
  getRecentHistory,
  getLastPlaylistSync,
  getPlaylistJob,
  getPlayStatsByDay,
  getCompletedTrackKeys,
  getCurrentLidarrUsage,
  listLidarrArtistProgress,
  listLidarrRequests,
  getArtistsFromMaster,
  dedupeMasterArtistNames,
  getResolvedUserArtistFilters,
  getUserPreferences,
  listUserPersonalPlaylists,
  listUserGeneratedPlaylists,
  getPlaylistTracks,
  getMasterTracks,
  getMasterTrackCount,
  getMasterArtistCount,
  getAlbumPopularTrackRanks,
  getExcludedTrackKeys,
  getSkipTierArtists,
  getAllUserIds,
  classifyTier,
  listSuggestedAlbums,
  getArtistTagMap,
} from '../db.js';
import { paginateRolledHistory } from '../history-rollup.js';
import { buildStoredPlaylistArtworkUrl } from '../services/playlist-artwork.js';
import { getPlaylistBuilderOptions } from '../services/playlist-builder-options.js';
import { resolveLibraryAlbumMatch } from '../services/album-reconciliation.js';
import { IMPORTED_PLAYLIST_SOURCE_TYPES, isImportedPlaylistSourceType } from '../services/import-matching.js';
import * as jellyfinAdapter from '../services/media-servers/jellyfin.js';
import * as navidromeAdapter from '../services/media-servers/navidrome.js';
import * as embyAdapter from '../services/media-servers/emby.js';
import { mediaBrowserAuthHeaders } from '../services/media-servers/mediabrowser-auth.js';

// Returns the DB filter key for a user:
// - local admin accounts can inspect global activity
// - Plex-backed accounts, including admins, stay scoped to their Plex username
export function resolveUserFilter(user, role) {
  const source = String(user?.source || '').trim().toLowerCase();
  if (role === 'admin' && source === 'local') return '';
  return String(user.username || '').trim();
}

function resolveSuggestionUser(user, role) {
  const source = String(user?.source || '').trim().toLowerCase();
  if (role === 'admin' && source === 'local') return '';
  return String(user?.username || '').trim();
}

function stripArtistSuffix(title, artist) {
  if (!title || !artist) return title || '';
  const suffix = ' - ' + artist;
  return title.endsWith(suffix) ? title.slice(0, -suffix.length) : title;
}

function getDatePartsInTimeZone(value, timeZone = 'UTC') {
  const date = value instanceof Date ? value : new Date(value);
  if (Number.isNaN(date.getTime())) return null;
  try {
    const parts = new Intl.DateTimeFormat('en-CA', {
      timeZone,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
    }).formatToParts(date);
    const map = Object.fromEntries(parts.map((part) => [part.type, part.value]));
    if (!map.year || !map.month || !map.day) return null;
    return { year: map.year, month: map.month, day: map.day };
  } catch (_err) {
    return null;
  }
}

function formatDayKeyInTimeZone(value, timeZone = 'UTC') {
  const parts = getDatePartsInTimeZone(value, timeZone);
  if (!parts) return '';
  return `${parts.year}-${parts.month}-${parts.day}`;
}

function formatDayLabelInTimeZone(value, timeZone = 'UTC', locale = 'en-GB') {
  const date = value instanceof Date ? value : new Date(value);
  if (Number.isNaN(date.getTime())) return '';
  try {
    return new Intl.DateTimeFormat(locale, {
      timeZone,
      day: 'numeric',
      month: 'short',
    }).format(date);
  } catch (_err) {
    return date.toLocaleDateString(locale, { day: 'numeric', month: 'short' });
  }
}

function attachAlbumPopularity(items = [], popularityByKey = new Map(), keyField = 'rating_key') {
  return (Array.isArray(items) ? items : []).map((item) => {
    const popularity = popularityByKey.get(String(item?.[keyField] || '')) || null;
    return popularity
      ? { ...item, popularRank: popularity.rank, ratingCount: popularity.ratingCount }
      : { ...item, popularRank: null, ratingCount: Number(item?.ratingCount || item?.rating_count || 0) };
  });
}

function resolvePlaylistAudience(playlistType, playlistKey = '', personalPlaylistMap = new Map(), sourceType = '', audience = 'personal') {
  const type = String(playlistType || '').trim().toLowerCase();
  const source = String(sourceType || '').trim().toLowerCase();
  const aud = String(audience || 'personal').trim().toLowerCase();
  if (isImportedPlaylistSourceType(source) && aud === 'global') return 'global';
  if (isImportedPlaylistSourceType(source)) return 'imported';
  if (type === 'global') return 'global';
  if (['lastfm-station', 'listenbrainz-playlist'].includes(type)) return 'external';
  if (['legacy', 'curatorred', 'curatorr', 'curative', 'crescive', 'daily-mix'].includes(type)) return 'system';
  if (type === 'personal') {
    const personalId = String(playlistKey || '').replace(/^personal:/, '').trim();
    const personalDef = personalId ? personalPlaylistMap.get(personalId) : null;
    const blendUsers = Array.isArray(personalDef?.rules?.blendUsers) ? personalDef.rules.blendUsers.filter(Boolean) : [];
    return blendUsers.length ? 'blend' : 'personal';
  }
  return 'personal';
}

function getPlaylistAudienceSortRank(audience) {
  const kind = String(audience || '').trim().toLowerCase();
  if (kind === 'imported') return 1;
  if (kind === 'external') return 2;
  if (kind === 'blend') return 3;
  if (kind === 'global') return 4;
  if (kind === 'system') return 5;
  return 0;
}

function comparePlaylistCards(a, b) {
  const activeDelta = Number(Boolean(b?.active !== false)) - Number(Boolean(a?.active !== false));
  if (activeDelta) return activeDelta;
  const audienceDelta = getPlaylistAudienceSortRank(a?.playlistAudience) - getPlaylistAudienceSortRank(b?.playlistAudience);
  if (audienceDelta) return audienceDelta;
  const updatedDelta = Number(b?.curatorrUpdatedAt || 0) - Number(a?.curatorrUpdatedAt || 0);
  if (updatedDelta) return updatedDelta;
  return String(a?.playlistTitle || '').localeCompare(String(b?.playlistTitle || ''));
}

function normalizeIdentitySet(values = [], normalizeIdentityList) {
  return new Set(
    normalizeIdentityList(values)
      .map((value) => String(value || '').trim().toLowerCase())
      .filter(Boolean),
  );
}

const ROLE_RANK = { admin: 5, 'co-admin': 4, 'power-user': 3, user: 2, guest: 1, disabled: 0 };

function canUserSeeDiscoveryPipeline(config, userRole) {
  const disc = config?.discovery || {};
  const minRole = String(disc.similarArtistMinRole || 'power-user').trim().toLowerCase();
  if (minRole === 'disabled') return false;
  const userRank = ROLE_RANK[String(userRole || 'guest').trim().toLowerCase()] ?? 0;
  const minRank = ROLE_RANK[minRole] ?? 3;
  return userRank >= minRank;
}

function resolveConfiguredPlexRole(identifier, roleSets) {
  const key = String(identifier || '').trim().toLowerCase();
  if (!key) return 'user';
  if (roleSets.disabled.has(key)) return 'disabled';
  if (roleSets.admin.has(key)) return 'admin';
  if (roleSets.coAdmin.has(key)) return 'co-admin';
  if (roleSets.powerUser.has(key)) return 'power-user';
  if (roleSets.guest.has(key)) return 'guest';
  return 'user';
}

function buildPlexIdentityLookup(entries, normalizeIdentityList) {
  const lookup = new Map();
  (Array.isArray(entries) ? entries : []).forEach((entry) => {
    normalizeIdentityList([
      entry?.email,
      entry?.username,
      entry?.title,
      String(entry?.id || ''),
      String(entry?.uuid || ''),
    ]).forEach((value) => {
      const key = String(value || '').trim().toLowerCase();
      if (!key || lookup.has(key)) return;
      lookup.set(key, entry);
    });
  });
  return lookup;
}

function normalizeIdentityKeys(values = []) {
  return [...new Set(
    (Array.isArray(values) ? values : [values])
      .map((value) => String(value || '').trim().toLowerCase())
      .filter(Boolean),
  )];
}

function fetchGeneratedPlaylistsByIdentityKeys(db, identityKeys = []) {
  const keys = normalizeIdentityKeys(identityKeys);
  if (!keys.length) return [];
  const placeholders = keys.map(() => '?').join(',');
  return db.prepare(`
    SELECT playlist_key, playlist_type, source_type, active
    FROM user_generated_playlists
    WHERE active = 1 AND LOWER(user_plex_id) IN (${placeholders})
  `).all(...keys).map((row) => ({
    playlistKey: String(row.playlist_key || '').trim(),
    playlistType: String(row.playlist_type || '').trim(),
    sourceType: String(row.source_type || '').trim(),
    active: Boolean(row.active),
  }));
}

function fetchPersonalPlaylistsByIdentityKeys(db, identityKeys = []) {
  const keys = normalizeIdentityKeys(identityKeys);
  if (!keys.length) return [];
  const placeholders = keys.map(() => '?').join(',');
  return db.prepare(`
    SELECT id, rules
    FROM user_personal_playlists
    WHERE LOWER(user_plex_id) IN (${placeholders})
  `).all(...keys).map((row) => ({
    id: String(row.id || '').trim(),
    rules: (() => {
      try { return JSON.parse(String(row.rules || '{}')); } catch { return {}; }
    })(),
  }));
}

function fetchLidarrUsageByIdentityKeys(db, identityKeys = []) {
  const keys = normalizeIdentityKeys(identityKeys);
  if (!keys.length) return [];
  const placeholders = keys.map(() => '?').join(',');
  return db.prepare(`
    SELECT usage_key, COALESCE(SUM(amount), 0) AS total
    FROM lidarr_usage
    WHERE LOWER(user_plex_id) IN (${placeholders})
    GROUP BY usage_key
  `).all(...keys).map((row) => ({
    usageKey: String(row.usage_key || '').trim(),
    total: Number(row.total || 0),
  }));
}

export function summarizeAdminPlaylistCounts(generatedPlaylists = [], personalPlaylists = []) {
  const personalMap = new Map(
    (Array.isArray(personalPlaylists) ? personalPlaylists : [])
      .map((playlist) => [String(playlist?.id || '').trim(), playlist])
      .filter(([id]) => Boolean(id)),
  );
  const generatedByKey = new Map();
  (Array.isArray(generatedPlaylists) ? generatedPlaylists : []).forEach((playlist) => {
    if (!playlist || playlist.active === false) return;
    const playlistKey = String(playlist.playlistKey || '').trim();
    if (!playlistKey || generatedByKey.has(playlistKey)) return;
    generatedByKey.set(playlistKey, playlist);
  });

  let systemPlaylistCount = 0;
  let userPlaylistCount = 0;
  let otherPlaylistCount = 0;
  generatedByKey.forEach((playlist) => {
    const audience = resolvePlaylistAudience(
      playlist.playlistType,
      playlist.playlistKey,
      personalMap,
      playlist.sourceType,
    );
    if (audience === 'personal' || audience === 'blend') {
      userPlaylistCount += 1;
    } else if (audience === 'system') {
      systemPlaylistCount += 1;
    } else {
      otherPlaylistCount += 1;
    }
  });

  let draftPlaylistCount = 0;
  personalMap.forEach((_playlist, id) => {
    if (!generatedByKey.has(`personal:${id}`)) draftPlaylistCount += 1;
  });
  userPlaylistCount += draftPlaylistCount;

  return {
    playlistCount: systemPlaylistCount + otherPlaylistCount,
    systemPlaylistCount,
    userPlaylistCount,
    personalPlaylistCount: userPlaylistCount,
    otherPlaylistCount,
    draftPlaylistCount,
    playlistTotalCount: generatedByKey.size + draftPlaylistCount,
  };
}

export function summarizeAdminLidarrCounts(usageRows = []) {
  const totals = new Map();
  (Array.isArray(usageRows) ? usageRows : []).forEach((row) => {
    const usageKey = String(row?.usageKey || row?.usage_key || '').trim().toLowerCase();
    if (!usageKey) return;
    totals.set(usageKey, (totals.get(usageKey) || 0) + Number(row?.total || row?.amount || 0));
  });
  const tracksAdded = Number(totals.get('tracks') || 0);
  return {
    artistsAdded: Number(totals.get('artists') || 0),
    albumsAdded: Number(totals.get('albums') || 0),
    tracksAdded: tracksAdded > 0 ? tracksAdded : null,
  };
}

async function fetchLivePlexUsersWithHomeData({
  config,
  normalizeIdentityList,
  fetchPlexUser,
  fetchPlexHomeUsers,
  parsePlexUsers,
}) {
  const token = String(config?.plex?.token || '').trim();
  const machineId = String(config?.plex?.machineId || '').trim();
  if (!token || !fetchPlexUser || !parsePlexUsers) {
    return { liveUsers: [], homeUsers: [], ownerIdentitySet: new Set() };
  }

  const liveUsers = [];
  const homeUsers = [];
  const homeThumbByKey = new Map();
  let ownerIdentitySet = new Set();

  try {
    const [usersRes, ownerUser, fetchedHomeUsers] = await Promise.all([
      fetch('https://plex.tv/api/users', { headers: { Accept: 'application/xml', 'X-Plex-Token': token } }),
      fetchPlexUser(token).catch(() => null),
      fetchPlexHomeUsers ? fetchPlexHomeUsers(token).catch(() => []) : [],
    ]);

    (Array.isArray(fetchedHomeUsers) ? fetchedHomeUsers : []).forEach((homeUser) => {
      const normalizedUser = {
        id: String(homeUser?.id || '').trim(),
        uuid: String(homeUser?.uuid || '').trim(),
        username: String(homeUser?.username || '').trim(),
        email: String(homeUser?.email || '').trim(),
        title: String(homeUser?.title || homeUser?.username || homeUser?.email || homeUser?.id || 'User').trim() || 'User',
        thumb: String(homeUser?.thumb || '').trim(),
        admin: Boolean(homeUser?.admin),
      };
      homeUsers.push(normalizedUser);
      if (!normalizedUser.thumb) return;
      normalizeIdentityList([
        normalizedUser.title,
        normalizedUser.username,
        normalizedUser.email,
        normalizedUser.id,
        normalizedUser.uuid,
      ]).forEach((value) => {
        const key = String(value || '').trim().toLowerCase();
        if (!key || homeThumbByKey.has(key)) return;
        homeThumbByKey.set(key, normalizedUser.thumb);
      });
    });

    if (usersRes.ok) {
      const xmlText = await usersRes.text();
      const parsedUsers = parsePlexUsers(xmlText, { machineId }).map((entry) => {
        const thumb = String(entry?.thumb || '').trim();
        if (thumb) return entry;
        const ids = normalizeIdentityList([
          entry?.email,
          entry?.username,
          entry?.title,
          String(entry?.id || ''),
          String(entry?.uuid || ''),
        ]).map((value) => String(value || '').trim().toLowerCase());
        const matchedThumb = ids.map((id) => homeThumbByKey.get(id)).find(Boolean) || '';
        return matchedThumb ? { ...entry, thumb: matchedThumb } : entry;
      });
      liveUsers.push(...parsedUsers);
    }

    if (ownerUser) {
      ownerIdentitySet = new Set(
        normalizeIdentityList([
          ownerUser.email,
          ownerUser.username,
          ownerUser.title,
          String(ownerUser.id || ''),
          String(ownerUser.uuid || ''),
        ]).map((value) => String(value || '').trim().toLowerCase()),
      );
      const alreadyPresent = liveUsers.some((entry) => normalizeIdentityList([
        entry?.email,
        entry?.username,
        entry?.title,
        String(entry?.id || ''),
        String(entry?.uuid || ''),
      ]).some((value) => ownerIdentitySet.has(String(value || '').trim().toLowerCase())));
      if (!alreadyPresent) {
        liveUsers.unshift({
          id: String(ownerUser.id || ''),
          uuid: String(ownerUser.uuid || ''),
          username: ownerUser.username || '',
          email: ownerUser.email || '',
          title: ownerUser.title || ownerUser.username || ownerUser.email || '',
          thumb: String(ownerUser.thumb || '').trim(),
        });
      }
    }
  } catch (_err) {
    return { liveUsers: [], homeUsers: [], ownerIdentitySet: new Set() };
  }

  return { liveUsers, homeUsers, ownerIdentitySet };
}

async function buildAdminUsersPageData({
  db,
  config,
  resolveLocalUsers,
  normalizeIdentityList,
  loadAdmins,
  loadCoAdmins,
  loadPowerUsers,
  loadGuestUsers,
  loadDisabledUsers,
  fetchPlexUser,
  fetchPlexHomeUsers,
  parsePlexUsers,
  currentUser,
}) {
  const userLogins = config?.userLogins?.curatorr && typeof config.userLogins.curatorr === 'object'
    ? config.userLogins.curatorr
    : {};
  const plexLogins = config?.userLogins?.plex && typeof config.userLogins.plex === 'object'
    ? config.userLogins.plex
    : {};
  const normalizedLocalUsers = resolveLocalUsers(config);
  const localIdentitySet = normalizeIdentitySet(
    normalizedLocalUsers.flatMap((entry) => [entry?.username, entry?.email]),
    normalizeIdentityList,
  );
  const roleSets = {
    admin: normalizeIdentitySet(loadAdmins(), normalizeIdentityList),
    coAdmin: normalizeIdentitySet(loadCoAdmins(), normalizeIdentityList),
    powerUser: normalizeIdentitySet(loadPowerUsers(), normalizeIdentityList),
    guest: normalizeIdentitySet(loadGuestUsers(), normalizeIdentityList),
    disabled: normalizeIdentitySet(loadDisabledUsers(), normalizeIdentityList),
  };
  const ownerKey = [...roleSets.admin][0] || '';
  const hasRoleMatch = (set, ids = []) => ids.some((id) => set.has(id));
  const resolveLogin = (ids = []) => {
    for (const id of ids) {
      if (userLogins[id]) return userLogins[id];
    }
    for (const id of ids) {
      if (plexLogins[id]) return plexLogins[id];
    }
    return '';
  };
  const observedPlexUserIds = db.prepare(`
    SELECT DISTINCT user_plex_id FROM play_events WHERE TRIM(COALESCE(user_plex_id, '')) != ''
    UNION
    SELECT DISTINCT user_plex_id FROM artist_stats WHERE TRIM(COALESCE(user_plex_id, '')) != ''
    UNION
    SELECT DISTINCT user_plex_id FROM track_stats WHERE TRIM(COALESCE(user_plex_id, '')) != ''
    UNION
    SELECT DISTINCT user_plex_id FROM playlist_syncs WHERE TRIM(COALESCE(user_plex_id, '')) != ''
    UNION
    SELECT DISTINCT user_plex_id FROM user_generated_playlists WHERE TRIM(COALESCE(user_plex_id, '')) != ''
    UNION
    SELECT DISTINCT user_plex_id FROM user_personal_playlists WHERE TRIM(COALESCE(user_plex_id, '')) != ''
    UNION
    SELECT DISTINCT user_plex_id FROM lidarr_requests WHERE TRIM(COALESCE(user_plex_id, '')) != ''
  `).all().map((row) => String(row.user_plex_id || '').trim()).filter(Boolean);
  const plexLoginIds = Object.keys(plexLogins || {}).map((value) => String(value || '').trim()).filter(Boolean);
  const seenPlexIds = new Set();
  const fallbackPlexUserIds = [...observedPlexUserIds, ...plexLoginIds].filter((value) => {
    const key = String(value || '').trim().toLowerCase();
    if (!key || localIdentitySet.has(key) || seenPlexIds.has(key)) return false;
    seenPlexIds.add(key);
    return true;
  });
  const now = Date.now();
  const since7d = now - 7 * 24 * 60 * 60 * 1000;
  const since30d = now - 30 * 24 * 60 * 60 * 1000;
  const lastPlayStmt = db.prepare('SELECT MAX(started_at) AS last_play_at FROM play_events WHERE user_plex_id = ?');
  const resolveLidarrStats = (identityKeys) => summarizeAdminLidarrCounts(
    fetchLidarrUsageByIdentityKeys(db, identityKeys),
  );
  const livePlexUsers = [];
  const homeThumbByKey = new Map();
  const homeUserKeySet = new Set();
  const token = String(config?.plex?.token || '').trim();
  const machineId = String(config?.plex?.machineId || '').trim();
  if (token && fetchPlexUser && parsePlexUsers) {
    try {
      const [usersRes, ownerUser, homeUsers] = await Promise.all([
        fetch('https://plex.tv/api/users', { headers: { Accept: 'application/xml', 'X-Plex-Token': token } }),
        fetchPlexUser(token).catch(() => null),
        fetchPlexHomeUsers ? fetchPlexHomeUsers(token).catch(() => []) : [],
      ]);
      (Array.isArray(homeUsers) ? homeUsers : []).forEach((homeUser) => {
        const thumb = String(homeUser?.thumb || '').trim();
        normalizeIdentityList([
          homeUser?.title,
          homeUser?.username,
          homeUser?.email,
          String(homeUser?.id || ''),
          String(homeUser?.uuid || ''),
        ]).forEach((value) => {
          const key = String(value || '').trim().toLowerCase();
          if (!key) return;
          if (thumb && !homeThumbByKey.has(key)) homeThumbByKey.set(key, thumb);
          if (!homeUser?.admin) homeUserKeySet.add(key);
        });
      });
      if (usersRes.ok) {
        const xmlText = await usersRes.text();
        const users = parsePlexUsers(xmlText, { machineId }).map((user) => {
          const thumb = String(user?.thumb || '').trim();
          if (thumb) return user;
          const ids = normalizeIdentityList([
            user?.email,
            user?.username,
            user?.title,
            String(user?.id || ''),
            String(user?.uuid || ''),
          ]).map((value) => String(value || '').trim().toLowerCase());
          const matchedThumb = ids.map((id) => homeThumbByKey.get(id)).find(Boolean) || '';
          return matchedThumb ? { ...user, thumb: matchedThumb } : user;
        });
        users.forEach((user) => livePlexUsers.push(user));
      }
      if (ownerUser) {
        const ownerIds = new Set(
          normalizeIdentityList([ownerUser.email, ownerUser.username, ownerUser.title, String(ownerUser.id || ''), String(ownerUser.uuid || '')])
            .map((value) => value.toLowerCase()),
        );
        const alreadyPresent = livePlexUsers.some((user) => normalizeIdentityList([
          user?.email,
          user?.username,
          user?.title,
          String(user?.id || ''),
          String(user?.uuid || ''),
        ]).some((value) => ownerIds.has(String(value || '').toLowerCase())));
        if (!alreadyPresent) {
          livePlexUsers.unshift({
            id: String(ownerUser.id || ''),
            uuid: String(ownerUser.uuid || ''),
            username: ownerUser.username || '',
            email: ownerUser.email || '',
            title: ownerUser.title || ownerUser.username || ownerUser.email || '',
            thumb: String(ownerUser.thumb || ''),
            lastSeenAt: '',
          });
        }
      }
    } catch (_err) {
      // Fall back to observed IDs only when live Plex user lookup is unavailable.
    }
  }

  // ── Jellyfin / Emby: fetch live user list when no Plex token is configured ──
  const msType = String(config?.mediaServer?.type || 'plex').trim().toLowerCase();
  if (livePlexUsers.length === 0 && (msType === 'jellyfin' || msType === 'emby' || msType === 'navidrome')) {
    const msCfg = config?.[msType] || {};
    const msUrl  = String(msCfg?.url    || '').trim();
    const msKey  = String(msCfg?.apiKey || '').trim();
    if (msUrl && msKey) {
      try {
        const adapter = msType === 'navidrome' ? navidromeAdapter : (msType === 'emby' ? embyAdapter : jellyfinAdapter);
        const users = await adapter.getUsers(msUrl, msKey);
        for (const u of users) {
          livePlexUsers.push({
            id:          u.name,
            uuid:        u.id,
            username:    u.name,
            email:       '',
            title:       u.name,
            thumb:       '',
            lastSeenAt:  '',
          });
        }
      } catch (_err) {
        // Fall back to observed IDs.
      }
    }
  }

  // Build lookup: lowercased Plex identity → live Plex user object.
  // Iterate observed DB IDs (not live Plex users) so that the exact stored identifier
  // is used for all stat queries — the same approach as buildLocalAdminPreviewData.
  const liveUserByKey = buildPlexIdentityLookup(livePlexUsers, normalizeIdentityList);
  const seenLiveUserUuids = new Set();
  const livePlexRows = observedPlexUserIds.map((dbId) => {
    const user = liveUserByKey.get(dbId.toLowerCase());
    if (!user) return null;
    // Deduplicate: same Plex user may appear under multiple DB IDs (e.g. username + title)
    const dedupeKey = String(user?.uuid || user?.id || '').trim().toLowerCase() || dbId.toLowerCase();
    if (seenLiveUserUuids.has(dedupeKey)) return null;
    seenLiveUserUuids.add(dedupeKey);
    const ids = normalizeIdentityList([
      user?.email,
      user?.username,
      user?.title,
      String(user?.id || ''),
      String(user?.uuid || ''),
    ]).map((value) => value.toLowerCase());
    const playlistIdentityKeys = normalizeIdentityKeys([...ids, dbId]);
    // dbId is the exact value stored in the DB — use it for all stat queries (correct case/format)
    const stats7d = getPlayStats(db, dbId, since7d) || {};
    const stats30d = getPlayStats(db, dbId, since30d) || {};
    const statsAll = getPlayStats(db, dbId, 0) || {};
    const playlistCounts = summarizeAdminPlaylistCounts(
      fetchGeneratedPlaylistsByIdentityKeys(db, playlistIdentityKeys),
      fetchPersonalPlaylistsByIdentityKeys(db, playlistIdentityKeys),
    );
    const topArtist = getTopArtists(db, dbId, 1)[0]?.artist_name || '';
    const lastSync = getLastPlaylistSync(db, dbId);
    const lastPlayAt = Number(lastPlayStmt.get(dbId)?.last_play_at || 0);
    const lidarrStats = resolveLidarrStats(playlistIdentityKeys);
    const plays7d = Number(stats7d.total_plays || 0);
    const plays30d = Number(stats30d.total_plays || 0);
    const playsAll = Number(statsAll.total_plays || 0);
    const skips7d = Number(stats7d.total_skips || 0);
    const skips30d = Number(stats30d.total_skips || 0);
    const skipsAll = Number(statsAll.total_skips || 0);
    let role = 'user';
    if (ownerKey && ids.includes(ownerKey)) role = 'admin';
    else if (hasRoleMatch(roleSets.disabled, ids)) role = 'disabled';
    else if (hasRoleMatch(roleSets.admin, ids)) role = 'admin';
    else if (hasRoleMatch(roleSets.coAdmin, ids)) role = 'co-admin';
    else if (hasRoleMatch(roleSets.powerUser, ids)) role = 'power-user';
    else if (hasRoleMatch(roleSets.guest, ids)) role = 'guest';
    const displayName = String(user?.title || user?.username || user?.email || dbId).trim();
    return {
      id: dbId,
      name: displayName,
      avatarUrl: String(user?.thumb || '').trim(),
      avatarLabel: displayName.charAt(0).toUpperCase() || 'P',
      isHomeUser: ids.some((id) => homeUserKeySet.has(id)),
      role,
      plays7d,
      plays30d,
      playsAll,
      skips7d,
      skips30d,
      skipsAll,
      skipRate7d: plays7d > 0 ? skips7d / plays7d : 0,
      skipRate30d: plays30d > 0 ? skips30d / plays30d : 0,
      skipRateAll: playsAll > 0 ? skipsAll / playsAll : 0,
      uniqueArtists: Number(statsAll.unique_artists || 0),
      uniqueTracks: Number(statsAll.unique_tracks || 0),
      totalListenMs: Number(statsAll.total_listen_ms || 0),
      ...playlistCounts,
      lidarrArtistsAdded: lidarrStats.artistsAdded,
      lidarrAlbumsAdded: lidarrStats.albumsAdded,
      lidarrTracksAdded: lidarrStats.tracksAdded,
      topArtist,
      lastPlayAt,
      lastPlaylistSyncAt: Number(lastSync?.synced_at || 0),
      lastCuratorrLogin: resolveLogin(ids),
      lastPlexLogin: ids.find((id) => plexLogins[id]) ? plexLogins[ids.find((id) => plexLogins[id])] : '',
    };
  }).filter(Boolean);

  const livePlexKeySet = new Set(livePlexRows.map((entry) => String(entry.id || '').trim().toLowerCase()));
  const fallbackRows = livePlexRows.length ? [] : fallbackPlexUserIds
    .filter((userId) => !livePlexKeySet.has(String(userId || '').trim().toLowerCase()))
    .map((userId) => {
      const ids = normalizeIdentityList([userId]).map((value) => value.toLowerCase());
      const stats7d = getPlayStats(db, userId, since7d) || {};
      const stats30d = getPlayStats(db, userId, since30d) || {};
      const statsAll = getPlayStats(db, userId, 0) || {};
      const playlistCounts = summarizeAdminPlaylistCounts(
        fetchGeneratedPlaylistsByIdentityKeys(db, ids),
        fetchPersonalPlaylistsByIdentityKeys(db, ids),
      );
      const topArtist = getTopArtists(db, userId, 1)[0]?.artist_name || '';
      const lastSync = getLastPlaylistSync(db, userId);
      const lastPlayAt = Number(lastPlayStmt.get(userId)?.last_play_at || 0);
      const lidarrStats = resolveLidarrStats(ids);
      const plays7d = Number(stats7d.total_plays || 0);
      const plays30d = Number(stats30d.total_plays || 0);
      const playsAll = Number(statsAll.total_plays || 0);
      const skips7d = Number(stats7d.total_skips || 0);
      const skips30d = Number(stats30d.total_skips || 0);
      const skipsAll = Number(statsAll.total_skips || 0);
      return {
        id: userId,
        name: userId,
        avatarUrl: '',
        avatarLabel: userId.charAt(0).toUpperCase() || 'P',
        isHomeUser: false,
        role: resolveConfiguredPlexRole(userId, roleSets),
        plays7d,
        plays30d,
        playsAll,
        skips7d,
        skips30d,
        skipsAll,
        skipRate7d: plays7d > 0 ? skips7d / plays7d : 0,
        skipRate30d: plays30d > 0 ? skips30d / plays30d : 0,
        skipRateAll: playsAll > 0 ? skipsAll / playsAll : 0,
        uniqueArtists: Number(statsAll.unique_artists || 0),
        uniqueTracks: Number(statsAll.unique_tracks || 0),
        totalListenMs: Number(statsAll.total_listen_ms || 0),
        ...playlistCounts,
        lidarrArtistsAdded: lidarrStats.artistsAdded,
        lidarrAlbumsAdded: lidarrStats.albumsAdded,
        lidarrTracksAdded: lidarrStats.tracksAdded,
        topArtist,
        lastPlayAt,
        lastPlaylistSyncAt: Number(lastSync?.synced_at || 0),
        lastCuratorrLogin: resolveLogin(ids),
        lastPlexLogin: ids.find((id) => plexLogins[id]) ? plexLogins[ids.find((id) => plexLogins[id])] : '',
      };
    });

  const plexUsers = [...livePlexRows, ...fallbackRows].sort((a, b) => {
    if (b.plays30d !== a.plays30d) return b.plays30d - a.plays30d;
    if (b.playsAll !== a.playsAll) return b.playsAll - a.playsAll;
    if (b.lastPlayAt !== a.lastPlayAt) return b.lastPlayAt - a.lastPlayAt;
    return a.name.localeCompare(b.name, undefined, { sensitivity: 'base', numeric: true });
  });

  const currentUserKey = String(currentUser?.username || '').trim().toLowerCase();
  const localUsers = normalizedLocalUsers.map((entry) => {
    const loginKey = String(entry.email || entry.username || '').trim().toLowerCase();
    return {
      username: String(entry.username || '').trim(),
      email: String(entry.email || '').trim(),
      role: String(entry.role || 'user').trim().toLowerCase(),
      lastCuratorrLogin: String(userLogins[loginKey] || '').trim(),
      isSetupAdmin: Boolean(entry.isSetupAdmin || entry.setupAccount),
      isCurrentSessionUser: currentUserKey && currentUserKey === String(entry.username || '').trim().toLowerCase(),
    };
  });

  const summary = {
    plexUserCount: plexUsers.length,
    activePlexUsers7d: plexUsers.filter((entry) => entry.plays7d > 0).length,
    activePlexUsers30d: plexUsers.filter((entry) => entry.plays30d > 0).length,
    activePlexUsersAll: plexUsers.filter((entry) => entry.playsAll > 0).length,
    totalPlexPlays7d: plexUsers.reduce((sum, entry) => sum + entry.plays7d, 0),
    totalPlexPlays30d: plexUsers.reduce((sum, entry) => sum + entry.plays30d, 0),
    totalPlexPlaysAll: plexUsers.reduce((sum, entry) => sum + entry.playsAll, 0),
    totalPlaylists: plexUsers.reduce((sum, entry) => sum + Number(entry.playlistTotalCount || 0), 0),
    totalLidarrArtistsAdded: plexUsers.reduce((sum, entry) => sum + Number(entry.lidarrArtistsAdded || 0), 0),
    totalLidarrAlbumsAdded: plexUsers.reduce((sum, entry) => sum + Number(entry.lidarrAlbumsAdded || 0), 0),
    totalLidarrTracksAdded: plexUsers.some((entry) => entry.lidarrTracksAdded != null)
      ? plexUsers.reduce((sum, entry) => sum + Number(entry.lidarrTracksAdded || 0), 0)
      : null,
    localAccountCount: localUsers.length,
  };

  return { plexUsers, localUsers, summary };
}

async function buildLocalAdminPreviewData({
  req,
  db,
  getActualRole,
  getPreviewUserId,
  setPreviewUserId,
  resolveLocalUsers,
  normalizeIdentityList,
  fetchPlexUser,
  fetchPlexHomeUsers,
  parsePlexUsers,
  config,
}) {
  const currentUser = req.session?.user || {};
  const source = String(currentUser?.source || '').trim().toLowerCase();
  if (getActualRole(req) !== 'admin' || source !== 'local') return null;

  const localIdentitySet = new Set(
    resolveLocalUsers(config)
      .flatMap((entry) => [entry?.username, entry?.email])
      .map((value) => String(value || '').trim().toLowerCase())
      .filter(Boolean),
  );

  const observedRows = db.prepare(`
    SELECT user_plex_id, MAX(started_at) AS last_play_at
    FROM play_events
    WHERE TRIM(COALESCE(user_plex_id, '')) != ''
    GROUP BY user_plex_id
    ORDER BY last_play_at DESC, user_plex_id COLLATE NOCASE ASC
  `).all().map((row) => ({
    id: String(row.user_plex_id || '').trim(),
    lastPlayAt: Number(row.last_play_at || 0),
  })).filter((row) => {
    const id = String(row.id || '').trim();
    if (!id) return false;
    return !localIdentitySet.has(id.toLowerCase());
  });

  const msTypePreview = String(config?.mediaServer?.type || 'plex').trim().toLowerCase();
  const isNonPlexMs = msTypePreview === 'jellyfin' || msTypePreview === 'emby' || msTypePreview === 'navidrome';

  // ── Jellyfin / Emby: always use the media server's user list as the source of truth ──
  if (isNonPlexMs) {
    const msCfg = config?.[msTypePreview] || {};
    const msUrl = String(msCfg?.url || '').trim();
    const msKey = String(msCfg?.apiKey || '').trim();
    const msLabelPreview = msTypePreview === 'emby' ? 'Emby' : 'Jellyfin';
    let options = [];
    if (msUrl && msKey) {
      try {
        const adapter = msTypePreview === 'navidrome' ? navidromeAdapter : (msTypePreview === 'emby' ? embyAdapter : jellyfinAdapter);
        const msUsers = await adapter.getUsers(msUrl, msKey);
        // Build a map from lowercase name → DB-stored user_plex_id (preserves login-time casing)
        const dbUserRows = db.prepare('SELECT user_plex_id FROM user_preferences').all();
        const dbUserMap = new Map(dbUserRows.map((r) => [String(r.user_plex_id || '').toLowerCase(), r.user_plex_id]));
        // Build the observed-user set for last-play lookups
        const observedMap = new Map(observedRows.map((r) => [r.id.toLowerCase(), r.lastPlayAt]));
        options = msUsers.map((u) => {
          const lower = u.name.toLowerCase();
          // Use the DB-stored ID (login-time casing) if this user has logged in before, else Jellyfin name
          const id = dbUserMap.get(lower) || u.name;
          return {
            id,
            name:        u.name,
            avatarUrl:   '',
            avatarLabel: u.name.charAt(0).toUpperCase() || 'U',
            isOwner:     false,
            lastPlayAt:  observedMap.get(lower) || 0,
          };
        });
      } catch (_err) { /* fall through to empty */ }
    }
    if (!options.length) {
      setPreviewUserId(req, '');
      return {
        enabled: true,
        selectedUserId: '',
        selectedName: `No ${msLabelPreview} users found`,
        selectedAvatarUrl: '',
        selectedAvatarLabel: 'C',
        options: [],
      };
    }
    const selectedKey = String(getPreviewUserId(req) || '').trim().toLowerCase();
    const selectedOption = options.find((o) => o.id.toLowerCase() === selectedKey) || options[0];
    setPreviewUserId(req, selectedOption?.id || '');
    return {
      enabled: true,
      selectedUserId: String(selectedOption?.id || '').trim(),
      selectedName: String(selectedOption?.name || '').trim(),
      selectedAvatarUrl: '',
      selectedAvatarLabel: selectedOption?.avatarLabel || 'U',
      options,
      returnTo: req.originalUrl,
    };
  }

  // ── Plex: fall back to empty state when no observed users ─────────────────
  if (!observedRows.length) {
    setPreviewUserId(req, '');
    return {
      enabled: true,
      selectedUserId: '',
      selectedName: 'No observed Plex users',
      selectedAvatarUrl: '',
      selectedAvatarLabel: 'C',
      options: [],
    };
  }

  const livePlexData = await fetchLivePlexUsersWithHomeData({
    config,
    normalizeIdentityList,
    fetchPlexUser,
    fetchPlexHomeUsers,
    parsePlexUsers,
  });
  const liveUsers = livePlexData.liveUsers;
  const ownerIdentitySet = livePlexData.ownerIdentitySet;
  const liveUserByObservedKey = buildPlexIdentityLookup(liveUsers, normalizeIdentityList);

  // Deduplicate: if two observed user_plex_ids resolve to the same live Plex identity (e.g. one is
  // username and the other is email for the same account), keep only the first occurrence.
  // Also filter managed home users (no real Plex account) when the Plex API was reachable.
  const plexApiAvailable = liveUsers.length > 0;
  const seenPlexEntries = new Set();
  // Build a lookup so data lookups (playlists, preferences) use the canonical user_plex_id from
  // user_preferences rather than the raw play_events identifier (which may differ — e.g. numeric
  // Plex account ID in webhooks vs OAuth username stored at login).
  // We only match on username/email to avoid cross-user collisions with display names or numeric IDs.
  const prefRows = db.prepare('SELECT user_plex_id FROM user_preferences').all();
  const prefCanonicalById = new Map(prefRows.map((r) => {
    const id = String(r.user_plex_id || '').trim();
    return [id.toLowerCase(), id];
  }));
  const options = observedRows.reduce((acc, row) => {
    const entry = liveUserByObservedKey.get(String(row.id || '').trim().toLowerCase()) || null;
    // When Plex API was reachable, skip users with no real Plex identity (managed home accounts)
    if (plexApiAvailable && !entry) return acc;
    // Deduplicate by Plex numeric id or uuid — two rows that resolve to the same Plex user are merged
    const entryDedupeKey = entry ? String(entry?.uuid || entry?.id || '').trim() : null;
    if (entryDedupeKey && seenPlexEntries.has(entryDedupeKey)) return acc;
    if (entryDedupeKey) seenPlexEntries.add(entryDedupeKey);
    const ids = normalizeIdentityList([
      entry?.email,
      entry?.username,
      entry?.title,
      String(entry?.id || ''),
      String(entry?.uuid || ''),
      String(row.id || ''),
    ]).map((value) => String(value || '').trim().toLowerCase());
    const name = String(entry?.title || entry?.username || entry?.email || row.id).trim() || row.id;
    // Resolve canonical ID via OAuth identifiers (username/email) only — avoids collisions with
    // display names or numeric IDs. Used for playlists/preferences lookups; the raw play_events
    // id is kept as the option id for history lookups and dropdown validation.
    const authIds = normalizeIdentityList([entry?.username, entry?.email]).map((v) => v.toLowerCase());
    const canonicalId = authIds.reduce((found, lid) => found || prefCanonicalById.get(lid) || null, null) || row.id;
    acc.push({
      id: row.id,
      canonicalId,
      name,
      avatarUrl: String(entry?.thumb || '').trim(),
      avatarLabel: name.charAt(0).toUpperCase() || 'P',
      isOwner: ids.some((id) => ownerIdentitySet.has(id)),
      lastPlayAt: row.lastPlayAt,
    });
    return acc;
  }, []);

  const selectedKey = String(getPreviewUserId(req) || '').trim().toLowerCase();
  const selectedOption = options.find((option) => String(option.id || '').trim().toLowerCase() === selectedKey)
    || options.find((option) => option.isOwner)
    || options[0]
    || null;

  setPreviewUserId(req, selectedOption?.id || '');
  // Cache id→canonicalId map so /admin/preview-user can resolve canonical without a Plex API call.
  if (req.session) {
    req.session.previewUserMap = Object.fromEntries(options.map((o) => [o.id, o.canonicalId]));
    req.session.previewCanonicalId = String(selectedOption?.canonicalId || selectedOption?.id || '').trim() || null;
  }

  return {
    enabled: true,
    selectedUserId: String(selectedOption?.id || '').trim(),
    selectedCanonicalId: String(selectedOption?.canonicalId || selectedOption?.id || '').trim(),
    selectedName: String(selectedOption?.name || '').trim(),
    selectedAvatarUrl: String(selectedOption?.avatarUrl || '').trim(),
    selectedAvatarLabel: String(selectedOption?.avatarLabel || 'P').trim() || 'P',
    options,
    returnTo: req.originalUrl,
  };
}

export async function buildBlendableUsers(
  db,
  config,
  adminPreview,
  resolveLocalUsers,
  normalizeIdentityList,
  fetchPlexUser,
  fetchPlexHomeUsers,
  parsePlexUsers,
) {
  try {
    const normalizeBlendIdentity = (values = []) => {
      if (typeof normalizeIdentityList === 'function') return normalizeIdentityList(values);
      return values
        .map((value) => String(value || '').trim().toLowerCase())
        .filter(Boolean);
    };
    const isHiddenBlendIdentity = (...values) => normalizeBlendIdentity(values).includes('local');
    const localIdentitySet = new Set(
      (resolveLocalUsers ? resolveLocalUsers(config) : [])
        .flatMap((user) => [user?.username, user?.email])
        .map((value) => String(value || '').trim().toLowerCase())
        .filter(Boolean),
    );

    // When adminPreview is available, use its options as the canonical deduplicated user list
    // (already filtered for local accounts and managed Plex accounts), then cross-check artist_stats.
    const adminOptions = adminPreview?.options || [];
    if (adminOptions.length) {
      const statsIds = new Set(
        db.prepare('SELECT DISTINCT user_plex_id FROM artist_stats WHERE TRIM(COALESCE(user_plex_id, \'\')) != \'\'')
          .all().map((r) => String(r.user_plex_id || '').trim().toLowerCase()).filter(Boolean),
      );
      return adminOptions
        .filter((opt) => {
          const id = String(opt?.id || '').trim();
          return (
            id &&
            !localIdentitySet.has(id.toLowerCase()) &&
            !isHiddenBlendIdentity(id, opt?.name) &&
            statsIds.has(id.toLowerCase())
          );
        })
        .map((opt) => {
          const id = String(opt.id || '').trim();
          const name = String(opt?.name || id).trim() || id;
          return {
            id,
            name,
            avatarUrl: String(opt?.avatarUrl || '').trim(),
            avatarLabel: String(opt?.avatarLabel || name.charAt(0).toUpperCase() || 'P').trim() || 'P',
          };
        });
    }

    // Fallback when adminPreview is not available (non-admin or Plex-logged-in user)
    const userIds = db.prepare(
      'SELECT DISTINCT user_plex_id FROM artist_stats WHERE TRIM(COALESCE(user_plex_id, \'\')) != \'\' ORDER BY user_plex_id COLLATE NOCASE',
    ).all()
      .map((r) => String(r.user_plex_id || '').trim())
      .filter((id) => id && !localIdentitySet.has(id.toLowerCase()) && !isHiddenBlendIdentity(id));

    if (!userIds.length) return [];

    const msType = String(config?.mediaServer?.type || 'plex').trim().toLowerCase();
    if (msType !== 'plex') {
      return userIds.map((id) => ({
        id,
        name: id,
        avatarUrl: '',
        avatarLabel: id.charAt(0).toUpperCase() || 'P',
      }));
    }

    const { liveUsers, homeUsers } = await fetchLivePlexUsersWithHomeData({
      config,
      normalizeIdentityList,
      fetchPlexUser,
      fetchPlexHomeUsers,
      parsePlexUsers,
    });
    const liveUserByObservedKey = buildPlexIdentityLookup(liveUsers, normalizeIdentityList);
    const homeUserByObservedKey = buildPlexIdentityLookup(homeUsers, normalizeIdentityList);
    const seenEntries = new Set();

    return userIds.reduce((acc, id) => {
      const key = String(id || '').trim().toLowerCase();
      if (!key) return acc;
      const liveEntry = liveUserByObservedKey.get(key) || null;
      const homeEntry = homeUserByObservedKey.get(key) || null;
      const canonicalEntry = liveEntry || homeEntry || null;
      if (
        isHiddenBlendIdentity(
          id,
          canonicalEntry?.title,
          canonicalEntry?.username,
          canonicalEntry?.email,
        )
      ) return acc;
      const dedupeKey = canonicalEntry
        ? `${liveEntry ? 'plex' : 'home'}:${String(canonicalEntry.uuid || canonicalEntry.id || id).trim().toLowerCase()}`
        : `observed:${key}`;
      if (seenEntries.has(dedupeKey)) return acc;
      seenEntries.add(dedupeKey);
      const name = String(canonicalEntry?.title || canonicalEntry?.username || canonicalEntry?.email || id).trim() || id;
      acc.push({
        id,
        name,
        avatarUrl: String(canonicalEntry?.thumb || '').trim(),
        avatarLabel: name.charAt(0).toUpperCase() || 'P',
      });
      return acc;
    }, []);
  } catch { return []; }
}

function buildBlendArtistMap(db, userId) {
  return new Map(
    db.prepare('SELECT artist_name, ranking_score, play_count FROM artist_stats WHERE user_plex_id = ?').all(userId)
      .map((row) => [String(row.artist_name || '').trim().toLowerCase(), row]),
  );
}

function summarizeBlendArtistMaps(userArtistMaps, { skipRank, belterRank }) {
  const allArtistKeys = new Set(userArtistMaps.flatMap((map) => [...map.keys()]));
  const sharedArtistKeys = [...allArtistKeys].filter((key) => userArtistMaps.every((map) => map.has(key)));

  let compatibilityScore = null;
  let sharedBelters = 0;
  let agreedSkips = 0;

  if (sharedArtistKeys.length) {
    let totalSimilarity = 0;
    for (const key of sharedArtistKeys) {
      const scores = userArtistMaps.map((map) => Number(map.get(key)?.ranking_score || 0));
      const mean = scores.reduce((sum, score) => sum + score, 0) / scores.length;
      const avgDeviation = scores.reduce((sum, score) => sum + Math.abs(score - mean), 0) / scores.length;
      totalSimilarity += 1 - avgDeviation / 10;
      if (scores.every((score) => score >= belterRank)) sharedBelters++;
      if (scores.every((score) => score <= skipRank)) agreedSkips++;
    }
    compatibilityScore = Math.round((totalSimilarity / sharedArtistKeys.length) * 100);
  }

  return {
    rawCompatibilityScore: compatibilityScore,
    compatibilityScore: applyBlendConfidence(compatibilityScore, sharedArtistKeys.length),
    sharedArtists: sharedArtistKeys.length,
    totalArtists: allArtistKeys.size,
    sharedBelters,
    agreedSkips,
  };
}

function applyBlendConfidence(rawScore, sharedArtists) {
  if (rawScore === null || rawScore === undefined) return null;
  const confidence = Math.max(0, Math.min(1, Number(sharedArtists || 0) / 30));
  return Math.round(50 + (Number(rawScore || 0) - 50) * confidence);
}

function pickBlendShowcasePlaylist(playlists = []) {
  const ordered = [
    playlists.find((playlist) => String(playlist?.playlistType || '').trim() === 'curatorr' || String(playlist?.playlistKey || '').trim() === 'curatorr'),
    playlists.find((playlist) => String(playlist?.playlistType || '').trim() === 'curative' || String(playlist?.playlistKey || '').trim() === 'curative'),
    playlists.find((playlist) => String(playlist?.playlistType || '').trim() === 'crescive' || String(playlist?.playlistKey || '').trim() === 'crescive'),
    playlists.find((playlist) => String(playlist?.playlistType || '').trim() === 'daily-mix' || String(playlist?.playlistKey || '').trim() === 'daily-mix'),
    playlists[0] || null,
  ];
  return ordered.find(Boolean) || null;
}

async function attachPlaylistArtwork(cards, config, fetchPlexPlaylistsForToken, userToken = null) {
  const playlistCards = Array.isArray(cards) ? cards : [];
  if (!playlistCards.length) return playlistCards;

  const msType = String(config?.mediaServer?.type || 'plex').toLowerCase();
  if (msType === 'navidrome') return playlistCards;
  if (msType === 'jellyfin' || msType === 'emby') {
    const { url: msUrl, apiKey: msApiKey } = config[msType] || {};
    const playlistIds = playlistCards.map((playlist) => String(playlist?.plexPlaylistId || '')).filter(Boolean);
    const imageTagMap = {};
    if (msUrl && msApiKey && playlistIds.length) {
      try {
        const batchUrl = new URL('/Items', msUrl);
        batchUrl.searchParams.set('Ids', playlistIds.join(','));
        batchUrl.searchParams.set('Fields', 'ImageTags');
        const batchRes = await fetch(batchUrl.toString(), {
          headers: mediaBrowserAuthHeaders(msApiKey),
          signal: AbortSignal.timeout(6000),
        });
        if (batchRes.ok) {
          const batchJson = await batchRes.json();
          for (const item of batchJson?.Items || []) {
            const tag = item?.ImageTags?.Primary;
            if (item.Id && tag) imageTagMap[String(item.Id)] = String(tag);
          }
        }
      } catch {
        // Leave cards on fallback artwork if media-server metadata is unavailable.
      }
    }
    playlistCards.forEach((playlist) => {
      if (!playlist?.plexPlaylistId) return;
      playlist.artPath = String(playlist.plexPlaylistId);
      const tag = imageTagMap[String(playlist.plexPlaylistId || '')];
      if (tag) playlist.artTag = tag;
      if (!playlist.artUrl) {
        playlist.artUrl = `/api/ms/art?id=${encodeURIComponent(String(playlist.plexPlaylistId || ''))}${tag ? `&tag=${encodeURIComponent(tag)}` : ''}`;
      }
    });
    return playlistCards;
  }

  const { url: plexUrl, token: plexToken } = config.plex || {};
  const effectivePlexToken = userToken || plexToken;
  if (plexUrl && effectivePlexToken && fetchPlexPlaylistsForToken) {
    try {
      const plexPlaylists = await fetchPlexPlaylistsForToken(plexUrl, effectivePlexToken);
      const plexPlaylistMap = new Map(
        plexPlaylists.map((playlist) => [String(playlist.ratingKey || ''), playlist]),
      );
      playlistCards.forEach((playlist) => {
        const plexPlaylist = plexPlaylistMap.get(String(playlist?.plexPlaylistId || '')) || null;
        playlist.artPath = String(plexPlaylist?.composite || plexPlaylist?.thumb || plexPlaylist?.art || '');
        if (playlist.artPath && !playlist.artUrl) {
          playlist.artUrl = `/api/plex/art?path=${encodeURIComponent(playlist.artPath)}`;
        }
      });
    } catch {
      // Leave cards on fallback artwork if Plex metadata is unavailable.
    }
  }

  return playlistCards;
}

function finalizeBlendArtwork(cards, mediaServerType) {
  const msType = String(mediaServerType || 'plex').toLowerCase();
  for (const card of (Array.isArray(cards) ? cards : [])) {
    if (card?.artPath) {
      card.artUrl = msType === 'jellyfin' || msType === 'emby' || msType === 'navidrome'
        ? `/api/ms/art?id=${encodeURIComponent(card.artPath)}${card.artTag ? `&tag=${encodeURIComponent(card.artTag)}` : ''}`
        : `/api/plex/art?path=${encodeURIComponent(card.artPath)}`;
    } else if (card?.fallbackTrackRatingKey) {
      card.artUrl = `/api/music/thumb/track/${encodeURIComponent(String(card.fallbackTrackRatingKey || ''))}`;
    } else {
      card.artUrl = '';
    }
  }
  return cards;
}

async function buildBlendCarouselUsers(db, config, currentUserId, blendableUsers, fetchPlexPlaylistsForToken) {
  const currentId = String(currentUserId || '').trim();
  if (!currentId) return [];

  const smartSettings = config.smartPlaylist || {};
  const skipRank = Number(smartSettings.artistSkipRank ?? 2);
  const belterRank = Number(smartSettings.artistBelterRank ?? 8);
  const currentArtistMap = buildBlendArtistMap(db, currentId);

  const cards = (Array.isArray(blendableUsers) ? blendableUsers : [])
    .filter((user) => String(user?.id || '').trim() && String(user.id).trim().toLowerCase() !== currentId.toLowerCase())
    .map((user) => {
      const userId = String(user.id || '').trim();
      const candidateArtistMap = buildBlendArtistMap(db, userId);
      const summary = summarizeBlendArtistMaps([currentArtistMap, candidateArtistMap], { skipRank, belterRank });
      const showcasePlaylist = pickBlendShowcasePlaylist(
        listUserGeneratedPlaylists(db, userId, { activeOnly: true }),
      );
      const fallbackTrack = showcasePlaylist?.playlistKey
        ? getPlaylistTracks(db, userId, showcasePlaylist.playlistKey)[0] || null
        : null;
      return {
        id: userId,
        name: String(user?.name || userId).trim() || userId,
        avatarUrl: String(user?.avatarUrl || '').trim(),
        avatarLabel: String(user?.avatarLabel || userId.charAt(0).toUpperCase() || 'P').trim() || 'P',
        compatibilityScore: summary.compatibilityScore,
        rawCompatibilityScore: summary.rawCompatibilityScore,
        sharedArtists: summary.sharedArtists,
        totalArtists: summary.totalArtists,
        sharedBelters: summary.sharedBelters,
        agreedSkips: summary.agreedSkips,
        plexPlaylistId: String(showcasePlaylist?.plexPlaylistId || '').trim(),
        playlistTitle: String(showcasePlaylist?.playlistTitle || '').trim(),
        playlistType: String(showcasePlaylist?.playlistType || '').trim(),
        artPath: '',
        artTag: '',
        fallbackTrackRatingKey: String(fallbackTrack?.ratingKey || '').trim(),
      };
    });

  await attachPlaylistArtwork(cards, config, fetchPlexPlaylistsForToken);
  finalizeBlendArtwork(cards, String(config?.mediaServer?.type || 'plex'));

  cards.sort((a, b) => {
    const aScore = a.compatibilityScore === null ? -1 : Number(a.compatibilityScore || 0);
    const bScore = b.compatibilityScore === null ? -1 : Number(b.compatibilityScore || 0);
    if (bScore !== aScore) return bScore - aScore;
    if (Number(b.sharedArtists || 0) !== Number(a.sharedArtists || 0)) {
      return Number(b.sharedArtists || 0) - Number(a.sharedArtists || 0);
    }
    return String(a.id || '').localeCompare(String(b.id || ''));
  });

  return cards;
}

export function registerPages(app, ctx) {
  const {
    requireUser,
    requireAdmin,
    requireWizardComplete,
    requireUserWizardComplete,
    loadConfig,
    resolveLocalUsers,
    getActualRole,
    getEffectiveRole,
    getPreviewUserId,
    setPreviewUserId,
    isSetupAdminUser,
    canUserAccessLidarrAutomation,
    normalizeIdentityList,
    loadAdmins,
    loadCoAdmins,
    loadPowerUsers,
    loadGuestUsers,
    loadDisabledUsers,
    db,
    recommendationService,
    playlistService,
    lidarrService,
    fetchPlexPlaylistsForToken,
    spotifyService,
    tidalService,
    youtubeService,
    SERVER_TIME_ZONE,
    fetchPlexUser,
    fetchPlexHomeUsers,
    parsePlexUsers,
  } = ctx;

  // Root redirect
  app.get('/', (req, res) => {
    if (!req.session?.user) return res.redirect('/login');
    return res.redirect('/overview');
  });

  async function buildPageScope(req, config) {
    const adminPreview = await buildLocalAdminPreviewData({
      req,
      db,
      getActualRole,
      getPreviewUserId,
      setPreviewUserId,
      resolveLocalUsers,
      normalizeIdentityList,
      fetchPlexUser,
      fetchPlexHomeUsers,
      parsePlexUsers,
      config,
    });
    const previewUserId = String(adminPreview?.selectedUserId || '').trim();
    const previewCanonicalId = String(adminPreview?.selectedCanonicalId || previewUserId).trim();
    const user = req.session?.user || {};
    const role = getEffectiveRole(req);
    const source = String(user?.source || '').trim().toLowerCase();
    const isSetupLocalAdmin = !previewUserId && source === 'local' && typeof isSetupAdminUser === 'function' && isSetupAdminUser(config, user);
    // userPlexId: play_events identity — used for history/stats queries
    // personalUserId: OAuth canonical identity — used for playlists/preferences
    const scopedUserId = previewUserId || (isSetupLocalAdmin ? '' : String(user.username || '').trim());
    const scopedCanonicalId = previewCanonicalId || (isSetupLocalAdmin ? '' : scopedUserId);
    return {
      adminPreview,
      role,
      userPlexId: scopedUserId,
      suggestionUserId: scopedCanonicalId,
      personalUserId: scopedCanonicalId,
    };
  }

  function buildActivityHeatmap(userPlexId, since, now = Date.now()) {
    const heatmapRows = db.prepare(`
      SELECT
        date(started_at / 1000, 'unixepoch', 'localtime') AS day,
        COUNT(*) AS plays
      FROM play_events
      WHERE user_plex_id = ?
        AND started_at >= ?
        AND is_skip = 0
      GROUP BY day
      ORDER BY day ASC
    `).all(userPlexId, since);
    const heatmapMap = new Map(heatmapRows.map((row) => [row.day, row.plays]));
    const heatmapData = [];
    for (let i = 363; i >= 0; i--) {
      const d = new Date(now - i * 86400000);
      const key = formatDayKeyInTimeZone(d, SERVER_TIME_ZONE);
      heatmapData.push({ day: key, plays: heatmapMap.get(key) || 0 });
    }
    const heatmapStartDow = heatmapData.length
      ? (new Date(heatmapData[0].day + 'T12:00:00Z').getDay() + 6) % 7
      : 0;
    return { heatmapData, heatmapStartDow };
  }

  // ── Admin users ────────────────────────────────────────────────────────────

  app.get('/settings/users/overview', requireAdmin, requireWizardComplete, async (req,res) => {
    const config = loadConfig();
    const usersOverview = await buildAdminUsersPageData({
      db,
      config,
      resolveLocalUsers,
      normalizeIdentityList,
      loadAdmins,
      loadCoAdmins,
      loadPowerUsers,
      loadGuestUsers,
      loadDisabledUsers,
      fetchPlexUser: ctx.fetchPlexUser,
      fetchPlexHomeUsers: ctx.fetchPlexHomeUsers,
      parsePlexUsers: ctx.parsePlexUsers,
      currentUser: req.session?.user,
    });
    return res.render('partials/users-overview-b',{usersOverview,mediaServerType:String(config?.mediaServer?.type||'plex')});
  });

  app.get('/admin/users', requireAdmin, requireWizardComplete, async (req, res) => {
    if(res.locals.uiNext)return res.redirect('/settings?tab=users&section=overview');
    const config = loadConfig();
    const adminUsersData = await buildAdminUsersPageData({
      db,
      config,
      resolveLocalUsers,
      normalizeIdentityList,
      loadAdmins,
      loadCoAdmins,
      loadPowerUsers,
      loadGuestUsers,
      loadDisabledUsers,
      fetchPlexUser: ctx.fetchPlexUser,
      fetchPlexHomeUsers: ctx.fetchPlexHomeUsers,
      parsePlexUsers: ctx.parsePlexUsers,
      currentUser: req.session?.user,
    });
    res.render('admin-users', {
      title: 'Users — Curatorr',
      user: req.session.user,
      role: getEffectiveRole(req),
      actualRole: getActualRole(req),
      config: safeConfig(config),
      plexUsers: adminUsersData.plexUsers,
      localUsers: adminUsersData.localUsers,
      summary: adminUsersData.summary,
      extraCss: ['/styles-layout.css', '/styles-curatorr.css', '/styles-settings.css'],
    });
  });

  // ── Dashboard ─────────────────────────────────────────────────────────────

  app.get('/dashboard', requireUser, requireWizardComplete, requireUserWizardComplete, async (req, res) => {
    const config = loadConfig();
    const user = req.session.user;
    const { adminPreview, role, userPlexId, suggestionUserId, personalUserId } = await buildPageScope(req, config);

    const now = Date.now();
    const since7d = now - 7 * 24 * 60 * 60 * 1000;
    const since30d = now - 30 * 24 * 60 * 60 * 1000;

    const normalizeStats = (r) => ({
      plays: r?.total_plays || 0,
      skips: r?.total_skips || 0,
      skipRate: r?.total_plays ? (r.total_skips || 0) / r.total_plays : 0,
      uniqueArtists: r?.unique_artists || 0,
      uniqueTracks: r?.unique_tracks || 0,
      totalListenMs: r?.total_listen_ms || 0,
    });
    const stats7d  = normalizeStats(getPlayStats(db, userPlexId, since7d));
    const stats30d = normalizeStats(getPlayStats(db, userPlexId, since30d));
    const statsAll = normalizeStats(getPlayStats(db, userPlexId, 0));
    const byDayRaw = getPlayStatsByDay(db, userPlexId, 14);
    const byDayMap = Object.fromEntries(byDayRaw.map((r) => [r.day, r]));
    const byDay = Array.from({ length: 14 }, (_, i) => {
      const d = new Date(now - (13 - i) * 24 * 60 * 60 * 1000);
      const key = formatDayKeyInTimeZone(d, SERVER_TIME_ZONE);
      const label = formatDayLabelInTimeZone(d, SERVER_TIME_ZONE, 'en-GB');
      return byDayMap[key] ? { ...byDayMap[key], label } : { day: key, plays: 0, skips: 0, label };
    });
    const topArtists = getTopArtists(db, userPlexId, 5).map((artist) => ({
      ...artist,
      curatorrTier: deriveArtistTier(artist, config),
    }));
    const topTracksBase = getTopTracks(db, userPlexId, 5).map((track) => ({
      ...track,
      track_title: stripArtistSuffix(track.track_title, track.artist_name),
      curatorrTier: deriveTrackTier(track),
    }));
    const topTrackPopularity = getAlbumPopularTrackRanks(db, topTracksBase.map((track) => track.rating_key));
    const topTracks = attachAlbumPopularity(topTracksBase, topTrackPopularity);
    const { history: recentHistory } = paginateRolledHistory(
      (chunkLimit, chunkOffset) => getRecentHistory(db, userPlexId, chunkLimit, chunkOffset).map((event) => ({
        ...event,
        track_title: stripArtistSuffix(event.track_title, event.artist_name),
      })),
      { limit: 10, offset: 0 },
    );
    const recentHistoryPopularity = getAlbumPopularTrackRanks(db, recentHistory.map((event) => event.plex_rating_key));
    const decoratedRecentHistory = attachAlbumPopularity(recentHistory, recentHistoryPopularity, 'plex_rating_key').map((event) => ({
      ...event,
      curatorrTier: deriveHistoryTier(event, config),
    }));
    const generatedPlaylists = playlistService?.listGenerated(personalUserId, { activeOnly: true }) || [];
    const _dashLastSync = getLastPlaylistSync(db, suggestionUserId);
    let dashboardPlaylists = generatedPlaylists.map((playlist) => ({
      ...playlist,
      artPath: '',
      curatorrUpdatedAt: Number(playlist.lastBuiltAt || playlist.lastSyncedAt || playlist.updatedAt || playlist.createdAt || 0),
      tracksAdded: Number(_dashLastSync?.tracks_added || 0),
      tracksRemoved: Number(_dashLastSync?.tracks_removed || 0),
    }));
    const { url: plexUrl, token: plexToken } = config.plex || {};
    const dashboardUserToken = ctx.resolveUserPlexServerToken(config, personalUserId) || plexToken;
    if (dashboardPlaylists.length && plexUrl && dashboardUserToken && fetchPlexPlaylistsForToken) {
      try {
        const plexPlaylists = await fetchPlexPlaylistsForToken(plexUrl, dashboardUserToken);
        const plexPlaylistMap = new Map(
          plexPlaylists.map((playlist) => [String(playlist.ratingKey || ''), playlist]),
        );
        dashboardPlaylists = dashboardPlaylists.map((playlist) => {
          const plexPlaylist = plexPlaylistMap.get(String(playlist.plexPlaylistId || '')) || null;
          return {
            ...playlist,
            artPath: String(plexPlaylist?.composite || plexPlaylist?.thumb || plexPlaylist?.art || ''),
            plexUpdatedAt: Number(plexPlaylist?.updatedAt || 0),
          };
        });
      } catch (_err) {
        // Fall back to placeholder art; dashboard playlist metadata still renders.
      }
    }
    dashboardPlaylists.sort((a, b) => {
      const byUpdated = Number(b.curatorrUpdatedAt || 0) - Number(a.curatorrUpdatedAt || 0);
      if (byUpdated) return byUpdated;
      return String(a.playlistTitle || '').localeCompare(String(b.playlistTitle || ''));
    });
    const dashboardSuggestions = await loadSuggestionBundle(recommendationService, suggestionUserId, { artistLimit: 8 });
    const lidarrStatus = await buildLidarrStatusBundle(db, lidarrService, suggestionUserId, dashboardSuggestions.artists);
    const lidarrAutomationEligible = canUserAccessLidarrAutomation(loadConfig(), { ...req.session.user, role });
    const lidarrQuota = lidarrAutomationEligible && lidarrService
      ? lidarrService.getRoleQuota(role, getCurrentLidarrUsage(db, suggestionUserId).usage || {})
      : null;

    const masterTrackCount = getMasterTrackCount(db);
    const masterArtistCount = getMasterArtistCount(db);
    const lastPlaylistSync = getLastPlaylistSync(db, suggestionUserId);
    const excludedTrackCount = getExcludedTrackKeys(db, userPlexId).length;
    const skipTierArtistCount = getSkipTierArtists(db, userPlexId).length;
    const belterTrackCount = db.prepare("SELECT COUNT(*) AS n FROM track_stats WHERE user_plex_id = ? AND tier = 'belter'").get(userPlexId)?.n || 0;
    const heardTrackCount = db.prepare("SELECT COUNT(*) AS n FROM track_stats WHERE user_plex_id = ? AND tier != 'curatorr'").get(userPlexId)?.n || 0;

    res.render('dashboard', {
      title: 'Dashboard — Curatorr',
      user,
      role,
      actualRole: getActualRole(req),
      adminPreview,
      config: safeConfig(config),
      stats7d,
      stats30d,
      statsAll,
      byDay,
      topArtists,
      topTracks,
      recentHistory: decoratedRecentHistory,
      dashboardPlaylists,
      lidarrStatus,
      lidarrQuota,
      lidarrAutomationEligible,
      masterTrackCount,
      masterArtistCount,
      lastPlaylistSync,
      excludedTrackCount,
      skipTierArtistCount,
      belterTrackCount,
      heardTrackCount,
      extraCss: ['/styles-layout.css', '/styles-curatorr.css'],
    });
  });

  // ── Overview (Last.fm-style profile) ──────────────────────────────────────

  app.get('/overview', requireUser, requireWizardComplete, requireUserWizardComplete, async (req, res) => {
    const config = loadConfig();
    const user = req.session.user;
    const { adminPreview, role, userPlexId, personalUserId } = await buildPageScope(req, config);

    const now = Date.now();
    const since7d  = now - 7  * 24 * 60 * 60 * 1000;
    const since30d = now - 30 * 24 * 60 * 60 * 1000;
    const since52w = now - 364 * 24 * 60 * 60 * 1000;

    const normalizeStats = (r) => ({
      plays:         r?.total_plays    || 0,
      skips:         r?.total_skips    || 0,
      uniqueArtists: r?.unique_artists || 0,
      uniqueAlbums:  r?.unique_albums  || 0,
      uniqueTracks:  r?.unique_tracks  || 0,
      totalListenMs: r?.total_listen_ms || 0,
    });

    const statsAll  = normalizeStats(getPlayStats(db, userPlexId, 0));
    const stats7d   = normalizeStats(getPlayStats(db, userPlexId, since7d));
    const stats30d  = normalizeStats(getPlayStats(db, userPlexId, since30d));

    const firstPlayRow = db.prepare(
      'SELECT MIN(started_at) AS first_play FROM play_events WHERE user_plex_id = ?',
    ).get(userPlexId);
    const firstPlayAt = firstPlayRow?.first_play || null;

    const prefs = getUserPreferences(db, userPlexId);
    const lastfmUsername = prefs?.lastfmUsername || null;
    const generatedPlaylists = listUserGeneratedPlaylists(db, personalUserId, { activeOnly: true });
    const generatedPlaylistByKey = new Map(
      generatedPlaylists
        .map((playlist) => [String(playlist?.playlistKey || '').trim(), playlist])
        .filter(([playlistKey]) => playlistKey),
    );

    function queryTopArtists(since, limit = 12) {
      const sinceClause = since > 0 ? 'AND started_at >= ?' : '';
      const params = since > 0 ? [userPlexId, since, limit] : [userPlexId, limit];
      return db.prepare(`
        SELECT artist_name, COUNT(*) AS play_count
        FROM play_events
        WHERE user_plex_id = ?
          AND is_skip = 0
          AND LOWER(TRIM(artist_name)) != 'various artists'
          AND TRIM(artist_name) != ''
          ${sinceClause}
        GROUP BY LOWER(TRIM(artist_name))
        ORDER BY play_count DESC
        LIMIT ?
      `).all(...params);
    }

    function queryTopAlbums(since, limit = 12) {
      const sinceClause = since > 0 ? 'AND started_at >= ?' : '';
      const params = since > 0 ? [userPlexId, since, limit] : [userPlexId, limit];
      return db.prepare(`
        SELECT album_name, artist_name, COUNT(*) AS play_count,
               MAX(plex_rating_key) AS sample_rating_key
        FROM play_events
        WHERE user_plex_id = ?
          AND is_skip = 0
          AND LOWER(TRIM(artist_name)) != 'various artists'
          AND TRIM(artist_name) != ''
          AND TRIM(album_name) != ''
          ${sinceClause}
        GROUP BY LOWER(TRIM(album_name)), LOWER(TRIM(artist_name))
        ORDER BY play_count DESC
        LIMIT ?
      `).all(...params);
    }

    function queryTopTracks(since, limit = 10) {
      const sinceClause = since > 0 ? 'AND started_at >= ?' : '';
      const params = since > 0 ? [userPlexId, since, limit] : [userPlexId, limit];
      return db.prepare(`
        SELECT
          MAX(CASE WHEN TRIM(plex_rating_key) != '' THEN plex_rating_key ELSE '' END) AS plex_rating_key,
          MAX(track_title) AS track_title,
          MAX(artist_name) AS artist_name,
          MAX(album_name) AS album_name,
          COUNT(*) AS play_count,
          MAX(started_at) AS last_played_at,
          MAX(CASE WHEN TRIM(plex_rating_key) != '' THEN 1 ELSE 0 END) AS has_rating_key
        FROM play_events
        WHERE user_plex_id = ?
          AND is_skip = 0
          AND LOWER(TRIM(artist_name)) != 'various artists'
          AND TRIM(artist_name) != ''
          ${sinceClause}
        GROUP BY
          LOWER(TRIM(REPLACE(REPLACE(track_title, '’', ''''), '‘', ''''))),
          LOWER(TRIM(REPLACE(REPLACE(artist_name, '’', ''''), '‘', '''')))
        ORDER BY play_count DESC, has_rating_key DESC, last_played_at DESC
        LIMIT ?
      `).all(...params);
    }

    function queryTopPlaylists(since, limit = 10) {
      const sinceClause = since > 0 ? 'AND pe.started_at >= ?' : '';
      const params = since > 0 ? [personalUserId, userPlexId, since, limit] : [personalUserId, userPlexId, limit];
      const rows = db.prepare(`
        SELECT
          pt.playlist_key AS playlist_key,
          COUNT(DISTINCT pt.rating_key) AS played_track_count,
          COUNT(*) AS matched_play_count,
          MAX(pe.started_at) AS last_played_at,
          MAX(CASE WHEN TRIM(COALESCE(pe.plex_rating_key, '')) != '' THEN pe.plex_rating_key ELSE '' END) AS sample_rating_key
        FROM play_events pe
        -- CROSS JOIN pins the join order (SQLite never reorders it): start from this user's plays and look up their
        -- playlists via idx_playlist_tracks_user_rating, instead of walking every playlist track. Same rows.
        CROSS JOIN playlist_tracks pt
          ON pt.user_plex_id = ?
         AND pt.rating_key = pe.plex_rating_key
        WHERE pe.user_plex_id = ?
          AND pe.is_skip = 0
          AND TRIM(COALESCE(pe.plex_rating_key, '')) != ''
          ${sinceClause}
        GROUP BY pt.playlist_key
        ORDER BY played_track_count DESC, matched_play_count DESC, last_played_at DESC
        LIMIT ?
      `).all(...params);
      return rows
        .map((row) => {
          const playlistKey = String(row?.playlist_key || '').trim();
          const playlist = generatedPlaylistByKey.get(playlistKey) || null;
          if (!playlist) return null;
          return {
            playlist_key: playlistKey,
            playlistKey,
            playlist_title: String(playlist.playlistTitle || playlist.titleOverride || playlistKey || 'Playlist').trim() || 'Playlist',
            playlistTitle: String(playlist.playlistTitle || playlist.titleOverride || playlistKey || 'Playlist').trim() || 'Playlist',
            playlist_type: String(playlist.playlistType || '').trim(),
            playlistType: String(playlist.playlistType || '').trim(),
            plex_playlist_id: String(playlist.plexPlaylistId || '').trim(),
            plexPlaylistId: String(playlist.plexPlaylistId || '').trim(),
            played_track_count: Number(row?.played_track_count || 0),
            matched_play_count: Number(row?.matched_play_count || 0),
            last_played_at: Number(row?.last_played_at || 0),
            sample_rating_key: String(row?.sample_rating_key || '').trim(),
            artPath: '',
            artUrl: buildStoredPlaylistArtworkUrl(
              playlist.artworkMode === 'custom'
                ? playlist.customArtworkAsset
                : (playlist.artworkMode === 'preserve' ? playlist.preservedArtworkAsset : ''),
            ),
          };
        })
        .filter(Boolean);
    }

    function queryTierBreakdown(since) {
      const sinceClause = since > 0 ? 'AND pe.started_at >= ?' : '';
      const params = since > 0 ? [userPlexId, userPlexId, since] : [userPlexId, userPlexId];
      return db.prepare(`
        SELECT
          COALESCE(ts.tier, 'curatorr') AS tier,
          COUNT(*) AS total_plays
        FROM play_events pe
        LEFT JOIN track_stats ts
          ON ts.user_plex_id = ?
         AND ts.plex_rating_key = pe.plex_rating_key
        WHERE pe.user_plex_id = ?
          ${sinceClause}
        GROUP BY tier
        ORDER BY
          CASE tier
            WHEN 'belter'      THEN 1
            WHEN 'decent'      THEN 2
            WHEN 'half-decent' THEN 3
            WHEN 'curatorr'    THEN 4
            WHEN 'skip'        THEN 5
            ELSE 6
          END
      `).all(...params);
    }

    const topArtists7d   = queryTopArtists(since7d);
    const topArtists30d  = queryTopArtists(since30d);
    const topArtistsAll  = queryTopArtists(0);

    const topAlbums7d    = queryTopAlbums(since7d);
    const topAlbums30d   = queryTopAlbums(since30d);
    const topAlbumsAll   = queryTopAlbums(0);

    const topTracks7dBase  = queryTopTracks(since7d);
    const topTracks30dBase = queryTopTracks(since30d);
    const topTracksAllBase = queryTopTracks(0);

    const allTopTrackKeys = [
      ...topTracks7dBase, ...topTracks30dBase, ...topTracksAllBase,
    ].map((t) => t.plex_rating_key).filter(Boolean);
    const topTrackPopularity = getAlbumPopularTrackRanks(db, allTopTrackKeys);

    const topTracks7d  = attachAlbumPopularity(topTracks7dBase,  topTrackPopularity, 'plex_rating_key');
    const topTracks30d = attachAlbumPopularity(topTracks30dBase, topTrackPopularity, 'plex_rating_key');
    const topTracksAll = attachAlbumPopularity(topTracksAllBase, topTrackPopularity, 'plex_rating_key');

    const topPlaylists7d = queryTopPlaylists(since7d);
    const topPlaylists30d = queryTopPlaylists(since30d);
    const topPlaylistsAll = queryTopPlaylists(0);
    const topPlaylistCards = [...topPlaylists7d, ...topPlaylists30d, ...topPlaylistsAll];
    if (topPlaylistCards.length) {
      const userPlexToken = ctx.resolveUserPlexServerToken(config, personalUserId) || config?.plex?.token || '';
      await attachPlaylistArtwork(topPlaylistCards, config, fetchPlexPlaylistsForToken, userPlexToken);
    }

    const { history: recentHistoryBase } = paginateRolledHistory(
      (chunkLimit, chunkOffset) => getRecentHistory(db, userPlexId, chunkLimit, chunkOffset).map((event) => ({
        ...event,
        track_title: stripArtistSuffix(event.track_title, event.artist_name),
      })),
      { limit: 10, offset: 0 },
    );
    const recentPopularity = getAlbumPopularTrackRanks(db, recentHistoryBase.map((e) => e.plex_rating_key).filter(Boolean));
    const recentHistory = attachAlbumPopularity(recentHistoryBase, recentPopularity, 'plex_rating_key');

    const { heatmapData, heatmapStartDow } = buildActivityHeatmap(userPlexId, since52w, now);

    res.render('overview', {
      listeningEditorial: res.locals.uiNext ? buildListeningEditorial(db,userPlexId,now,{overview:true,playlistOwner:personalUserId}) : null,
      editorialPeriod: ['7d','30d','3m'].includes(req.query.period) ? req.query.period : '30d',
      title: 'Overview — Curatorr',
      user,
      role,
      actualRole: getActualRole(req),
      adminPreview,
      config: safeConfig(config),
      firstPlayAt,
      lastfmUsername,
      statsAll,
      stats7d,
      stats30d,
      topArtists7d,
      topArtists30d,
      topArtistsAll,
      topAlbums7d,
      topAlbums30d,
      topAlbumsAll,
      topTracks7d,
      topTracks30d,
      topTracksAll,
      topPlaylists7d,
      topPlaylists30d,
      topPlaylistsAll,
      recentHistory,
      heatmapData,
      heatmapStartDow,
      tierBreakdown7d: queryTierBreakdown(since7d),
      tierBreakdown30d: queryTierBreakdown(since30d),
      tierBreakdownAll: queryTierBreakdown(0),
      extraCss: ['/styles-layout.css', '/styles-curatorr.css'],
    });
  });

  // ── Listening Report ──────────────────────────────────────────────────────

  app.get('/report', requireUser, requireWizardComplete, requireUserWizardComplete, async (req, res) => {
    const config = loadConfig();
    const user = req.session.user;
    const { adminPreview, role, userPlexId } = await buildPageScope(req, config);

    const now = Date.now();
    const since7d  = now -   7 * 24 * 60 * 60 * 1000;
    const since14d = now -  14 * 24 * 60 * 60 * 1000;
    const since30d = now -  30 * 24 * 60 * 60 * 1000;
    const since60d = now -  60 * 24 * 60 * 60 * 1000;
    const since3m  = now -  91 * 24 * 60 * 60 * 1000;
    const since6m  = now - 182 * 24 * 60 * 60 * 1000;
    const since12m = now - 365 * 24 * 60 * 60 * 1000;
    const since24m = now - 730 * 24 * 60 * 60 * 1000;
    const since52w = now - 364 * 24 * 60 * 60 * 1000;

    const normalizeStats = (r) => ({
      plays:         r?.total_plays     || 0,
      skips:         r?.total_skips     || 0,
      uniqueArtists: r?.unique_artists  || 0,
      uniqueAlbums:  r?.unique_albums   || 0,
      uniqueTracks:  r?.unique_tracks   || 0,
      totalListenMs: r?.total_listen_ms || 0,
    });

    const statsAll = normalizeStats(getPlayStats(db, userPlexId, 0));
    const stats7d  = normalizeStats(getPlayStats(db, userPlexId, since7d));
    const stats30d = normalizeStats(getPlayStats(db, userPlexId, since30d));
    const stats3m  = normalizeStats(getPlayStats(db, userPlexId, since3m));
    const stats12m = normalizeStats(getPlayStats(db, userPlexId, since12m));

    const firstPlayRow = db.prepare(
      'SELECT MIN(started_at) AS first_play FROM play_events WHERE user_plex_id = ?',
    ).get(userPlexId);
    const firstPlayAt = firstPlayRow?.first_play || null;

    function queryTopArtists(since, limit = 12) {
      const sinceClause = since > 0 ? 'AND started_at >= ?' : '';
      const params = since > 0 ? [userPlexId, since, limit] : [userPlexId, limit];
      return db.prepare(`
        SELECT artist_name, COUNT(*) AS play_count
        FROM play_events
        WHERE user_plex_id = ?
          AND is_skip = 0
          AND LOWER(TRIM(artist_name)) != 'various artists'
          AND TRIM(artist_name) != ''
          ${sinceClause}
        GROUP BY LOWER(TRIM(artist_name))
        ORDER BY play_count DESC
        LIMIT ?
      `).all(...params);
    }

    function queryTopAlbums(since, limit = 12) {
      const sinceClause = since > 0 ? 'AND started_at >= ?' : '';
      const params = since > 0 ? [userPlexId, since, limit] : [userPlexId, limit];
      return db.prepare(`
        SELECT album_name, artist_name, COUNT(*) AS play_count,
               MAX(plex_rating_key) AS sample_rating_key
        FROM play_events
        WHERE user_plex_id = ?
          AND is_skip = 0
          AND LOWER(TRIM(artist_name)) != 'various artists'
          AND TRIM(artist_name) != ''
          AND TRIM(album_name) != ''
          ${sinceClause}
        GROUP BY LOWER(TRIM(album_name)), LOWER(TRIM(artist_name))
        ORDER BY play_count DESC
        LIMIT ?
      `).all(...params);
    }

    function queryTopTracks(since, limit = 10) {
      const sinceClause = since > 0 ? 'AND pe.started_at >= ?' : '';
      const params = since > 0 ? [userPlexId, userPlexId, since, limit] : [userPlexId, userPlexId, limit];
      return db.prepare(`
        SELECT
          MAX(CASE WHEN TRIM(pe.plex_rating_key) != '' THEN pe.plex_rating_key ELSE '' END) AS plex_rating_key,
          MAX(pe.track_title) AS track_title,
          MAX(pe.artist_name) AS artist_name,
          MAX(pe.album_name) AS album_name,
          COUNT(*) AS play_count,
          MAX(pe.started_at) AS last_played_at,
          MAX(CASE WHEN TRIM(pe.plex_rating_key) != '' THEN 1 ELSE 0 END) AS has_rating_key,
          MAX(COALESCE(ts.tier, 'curatorr')) AS tier
        FROM play_events pe
        LEFT JOIN track_stats ts
          ON ts.user_plex_id = ?
         AND ts.plex_rating_key = pe.plex_rating_key
        WHERE pe.user_plex_id = ?
          AND pe.is_skip = 0
          AND LOWER(TRIM(pe.artist_name)) != 'various artists'
          AND TRIM(pe.artist_name) != ''
          ${sinceClause}
        GROUP BY
          LOWER(TRIM(REPLACE(REPLACE(pe.track_title, '\u2019', ''''), '\u2018', ''''))),
          LOWER(TRIM(REPLACE(REPLACE(pe.artist_name, '\u2019', ''''), '\u2018', '''')))
        ORDER BY play_count DESC, has_rating_key DESC, last_played_at DESC
        LIMIT ?
      `).all(...params);
    }

    function queryDistinctDays(since, until = null) {
      const sinceClause = since > 0 ? 'AND started_at >= ?' : '';
      const untilClause = until !== null ? 'AND started_at < ?' : '';
      const params = [userPlexId];
      if (since > 0) params.push(since);
      if (until !== null) params.push(until);
      return db.prepare(`
        SELECT COUNT(DISTINCT date(started_at / 1000, 'unixepoch', 'localtime')) AS cnt
        FROM play_events
        WHERE user_plex_id = ?
          AND is_skip = 0
          ${sinceClause}
          ${untilClause}
      `).get(...params)?.cnt || 0;
    }

    function queryBestDay(since) {
      const sinceClause = since > 0 ? 'AND started_at >= ?' : '';
      const params = since > 0 ? [userPlexId, since] : [userPlexId];
      return db.prepare(`
        SELECT
          date(started_at / 1000, 'unixepoch', 'localtime') AS day,
          COUNT(*) AS plays
        FROM play_events
        WHERE user_plex_id = ?
          AND is_skip = 0
          ${sinceClause}
        GROUP BY day
        ORDER BY plays DESC, day DESC
        LIMIT 1
      `).get(...params) || { day: null, plays: 0 };
    }

    function queryStreak(since = 0) {
      const sinceClause = since > 0 ? 'AND started_at >= ?' : '';
      const params = since > 0 ? [userPlexId, since] : [userPlexId];
      const streakRows = db.prepare(`
        SELECT date(started_at / 1000, 'unixepoch', 'localtime') AS day
        FROM play_events
        WHERE user_plex_id = ?
          AND is_skip = 0
          ${sinceClause}
        GROUP BY day
        ORDER BY day DESC
      `).all(...params);
      if (!streakRows.length) return 0;
      const todayKey = formatDayKeyInTimeZone(now, SERVER_TIME_ZONE);
      const yesterdayKey = formatDayKeyInTimeZone(now - 86400000, SERVER_TIME_ZONE);
      if (streakRows[0].day !== todayKey && streakRows[0].day !== yesterdayKey) return 0;
      let streak = 1;
      let prevDay = new Date(streakRows[0].day + 'T12:00:00Z');
      for (let i = 1; i < streakRows.length; i++) {
        const currDay = new Date(streakRows[i].day + 'T12:00:00Z');
        if (Math.round((prevDay - currDay) / 86400000) !== 1) break;
        streak++;
        prevDay = currDay;
      }
      return streak;
    }

    function queryClockHours(since) {
      const sinceClause = since > 0 ? 'AND started_at >= ?' : '';
      const params = since > 0 ? [userPlexId, since] : [userPlexId];
      const rows = db.prepare(`
        SELECT
          CAST(strftime('%H', started_at / 1000, 'unixepoch', 'localtime') AS INTEGER) AS hour,
          COUNT(*) AS plays
        FROM play_events
        WHERE user_plex_id = ?
          AND is_skip = 0
          ${sinceClause}
        GROUP BY hour
        ORDER BY hour ASC
      `).all(...params);
      const hours = Array(24).fill(0);
      rows.forEach((r) => { hours[r.hour] = r.plays; });
      return hours;
    }

    const topArtists7d = queryTopArtists(since7d);
    const topArtists30d = queryTopArtists(since30d);
    const topArtists3m = queryTopArtists(since3m);
    const topArtists12m = queryTopArtists(since12m);
    const topArtistsAll = queryTopArtists(0);

    const topAlbums7d = queryTopAlbums(since7d);
    const topAlbums30d = queryTopAlbums(since30d);
    const topAlbums3m = queryTopAlbums(since3m);
    const topAlbums12m = queryTopAlbums(since12m);
    const topAlbumsAll = queryTopAlbums(0);

    const topTracks7dBase = queryTopTracks(since7d);
    const topTracks30dBase = queryTopTracks(since30d);
    const topTracks3mBase = queryTopTracks(since3m);
    const topTracks12mBase = queryTopTracks(since12m);
    const topTracksAllBase = queryTopTracks(0);
    const allTopTrackKeys = [
      ...topTracks7dBase,
      ...topTracks30dBase,
      ...topTracks3mBase,
      ...topTracks12mBase,
      ...topTracksAllBase,
    ].map((t) => t.plex_rating_key).filter(Boolean);
    const topTrackPopularity = getAlbumPopularTrackRanks(db, allTopTrackKeys);
    const topTracks7d = attachAlbumPopularity(topTracks7dBase, topTrackPopularity, 'plex_rating_key');
    const topTracks30d = attachAlbumPopularity(topTracks30dBase, topTrackPopularity, 'plex_rating_key');
    const topTracks3m = attachAlbumPopularity(topTracks3mBase, topTrackPopularity, 'plex_rating_key');
    const topTracks12m = attachAlbumPopularity(topTracks12mBase, topTrackPopularity, 'plex_rating_key');
    const topTracksAll = attachAlbumPopularity(topTracksAllBase, topTrackPopularity, 'plex_rating_key');

    const clockHours7d = queryClockHours(since7d);
    const clockHours30d = queryClockHours(since30d);
    const clockHours3m = queryClockHours(since3m);
    const clockHours12m = queryClockHours(since12m);
    const clockHoursAll = queryClockHours(0);

    // New discovery data: items heard for the first time in this period
    function queryNewData(since, until) {
      const untilC = until !== null ? 'AND pe.started_at < ?' : '';
      const p = (extra) => {
        const arr = [userPlexId, since];
        if (until !== null) arr.push(until);
        arr.push(userPlexId, since, ...extra);
        return arr;
      };

      const newArtists = db.prepare(`
        SELECT pe.artist_name, COUNT(*) AS play_count
        FROM play_events pe
        WHERE pe.user_plex_id = ? AND pe.is_skip = 0 AND pe.started_at >= ? ${untilC}
          AND TRIM(pe.artist_name) != '' AND LOWER(TRIM(pe.artist_name)) != 'various artists'
          AND LOWER(TRIM(pe.artist_name)) NOT IN (
            SELECT LOWER(TRIM(artist_name)) FROM play_events
            WHERE user_plex_id = ? AND is_skip = 0 AND started_at < ? AND TRIM(artist_name) != ''
          )
        GROUP BY LOWER(TRIM(pe.artist_name))
        ORDER BY play_count DESC LIMIT 200
      `).all(...p([]));

      const newAlbums = db.prepare(`
        SELECT pe.album_name, pe.artist_name,
               MAX(CASE WHEN TRIM(pe.plex_rating_key) != '' THEN pe.plex_rating_key ELSE '' END) AS sample_key,
               COUNT(*) AS play_count
        FROM play_events pe
        WHERE pe.user_plex_id = ? AND pe.is_skip = 0 AND pe.started_at >= ? ${untilC}
          AND TRIM(pe.album_name) != '' AND TRIM(pe.artist_name) != ''
          AND LOWER(TRIM(pe.album_name)) || '|||' || LOWER(TRIM(pe.artist_name)) NOT IN (
            SELECT LOWER(TRIM(album_name)) || '|||' || LOWER(TRIM(artist_name)) FROM play_events
            WHERE user_plex_id = ? AND is_skip = 0 AND started_at < ? AND TRIM(album_name) != ''
          )
        GROUP BY LOWER(TRIM(pe.album_name)), LOWER(TRIM(pe.artist_name))
        ORDER BY play_count DESC LIMIT 200
      `).all(...p([]));

      const newTracks = db.prepare(`
        SELECT
          MAX(CASE WHEN TRIM(pe.plex_rating_key) != '' THEN pe.plex_rating_key ELSE '' END) AS plex_rating_key,
          MAX(pe.track_title) AS track_title, MAX(pe.artist_name) AS artist_name,
          COUNT(*) AS play_count
        FROM play_events pe
        WHERE pe.user_plex_id = ? AND pe.is_skip = 0 AND pe.started_at >= ? ${untilC}
          AND TRIM(pe.track_title) != ''
          AND LOWER(TRIM(pe.track_title)) || '|||' || LOWER(TRIM(pe.artist_name)) NOT IN (
            SELECT LOWER(TRIM(track_title)) || '|||' || LOWER(TRIM(artist_name)) FROM play_events
            WHERE user_plex_id = ? AND is_skip = 0 AND started_at < ? AND TRIM(track_title) != ''
          )
        GROUP BY LOWER(TRIM(pe.track_title)), LOWER(TRIM(pe.artist_name))
        ORDER BY play_count DESC LIMIT 200
      `).all(...p([]));

      const pOuter = until !== null ? [userPlexId, since, until] : [userPlexId, since];
      const totalAlbums = db.prepare(`
        SELECT COUNT(DISTINCT LOWER(TRIM(pe.album_name)) || '|||' || LOWER(TRIM(pe.artist_name))) AS cnt
        FROM play_events pe
        WHERE pe.user_plex_id = ? AND pe.is_skip = 0 AND pe.started_at >= ? ${untilC}
          AND TRIM(pe.album_name) != ''
      `).get(...pOuter)?.cnt || 0;

      return {
        newArtistCount: newArtists.length, topNewArtist: newArtists[0] || null,
        newAlbumCount:  newAlbums.length,  topNewAlbum:  newAlbums[0]  || null,
        newTrackCount:  newTracks.length,  topNewTrack:  newTracks[0]  || null,
        totalAlbums,
      };
    }

    const newData7d  = queryNewData(since7d,  null);
    const newData30d = queryNewData(since30d, null);
    const newData3m  = queryNewData(since3m,  null);
    const newData12m = queryNewData(since12m, null);

    // Previous-period comparison stats (for % change in hero stat cards)
    function queryRangeStats(from, to) {
      return db.prepare(`
        SELECT
          COUNT(DISTINCT LOWER(TRIM(artist_name))) AS unique_artists,
          COUNT(DISTINCT LOWER(TRIM(album_name)))  AS unique_albums,
          COUNT(DISTINCT CASE WHEN TRIM(plex_rating_key) != '' THEN plex_rating_key
                              ELSE LOWER(TRIM(track_title)) END) AS unique_tracks
        FROM play_events
        WHERE user_plex_id = ? AND is_skip = 0 AND started_at >= ? AND started_at < ?
      `).get(userPlexId, from, to) || {};
    }
    function queryRangeSummary(from, to) {
      return db.prepare(`
        SELECT
          COUNT(*) AS plays,
          SUM(duration_ms) AS total_listen_ms,
          COUNT(DISTINCT date(started_at / 1000, 'unixepoch', 'localtime')) AS active_days
        FROM play_events
        WHERE user_plex_id = ?
          AND started_at >= ?
          AND started_at < ?
      `).get(userPlexId, from, to) || {};
    }
    const statsComp7d = queryRangeStats(since14d, since7d);
    const statsComp30d = queryRangeStats(since60d, since30d);
    const statsComp3m = queryRangeStats(since6m, since3m);
    const statsComp12m = queryRangeStats(since24m, since12m);
    const summaryComp7d = queryRangeSummary(since14d, since7d);
    const summaryComp30d = queryRangeSummary(since60d, since30d);
    const summaryComp3m = queryRangeSummary(since6m, since3m);
    const summaryComp12m = queryRangeSummary(since24m, since12m);

    const artistTagMap = getArtistTagMap(db);
    function queryTagStreamData(since, bucketCount = 5, tagLimit = 6) {
      const startMs = since > 0 ? since : (firstPlayAt || now);
      const effectiveStart = Math.min(startMs, now);
      const span = Math.max(1, now - effectiveStart);
      const buckets = Math.max(2, bucketCount);
      const bucketSize = Math.max(1, Math.ceil(span / buckets));
      const rows = db.prepare(`
        SELECT
          LOWER(TRIM(artist_name)) AS artist_key,
          CASE
            WHEN ? <= 1 THEN 0
            WHEN CAST((started_at - ?) / ? AS INTEGER) >= ? THEN ? - 1
            ELSE CAST((started_at - ?) / ? AS INTEGER)
          END AS bucket_idx,
          COUNT(*) AS play_count
        FROM play_events
        WHERE user_plex_id = ?
          AND is_skip = 0
          AND started_at >= ?
          AND TRIM(artist_name) != ''
          AND LOWER(TRIM(artist_name)) != 'various artists'
        GROUP BY artist_key, bucket_idx
        ORDER BY bucket_idx ASC
      `).all(
        buckets, effectiveStart, bucketSize, buckets, buckets, effectiveStart, bucketSize,
        userPlexId, effectiveStart,
      );

      const totalsByTag = new Map();
      const bucketMaps = Array.from({ length: buckets }, () => new Map());
      rows.forEach((row) => {
        const tags = artistTagMap.get(row.artist_key) || [];
        tags.forEach((tag) => {
          totalsByTag.set(tag, (totalsByTag.get(tag) || 0) + row.play_count);
          bucketMaps[row.bucket_idx].set(tag, (bucketMaps[row.bucket_idx].get(tag) || 0) + row.play_count);
        });
      });

      const topTags = [...totalsByTag.entries()]
        .sort((a, b) => b[1] - a[1])
        .slice(0, tagLimit);
      const palette = ['#c084fc', '#7c3aed', '#4338ca', '#4fd1c5', '#60a5fa', '#a855f7'];
      const labels = Array.from({ length: buckets }, (_, index) => formatDayLabelInTimeZone(
        Math.min(now, effectiveStart + index * bucketSize),
        SERVER_TIME_ZONE,
        'en-GB',
      ));

      return {
        labels,
        series: topTags.map(([tag], index) => ({
          tag,
          color: palette[index % palette.length],
          values: bucketMaps.map((bucketMap) => bucketMap.get(tag) || 0),
        })),
      };
    }

    function queryTierBreakdown(since) {
      const sinceClause = since > 0 ? 'AND pe.started_at >= ?' : '';
      const params = since > 0 ? [userPlexId, userPlexId, since] : [userPlexId, userPlexId];
      return db.prepare(`
        SELECT
          COALESCE(ts.tier, 'curatorr') AS tier,
          COUNT(*) AS total_plays
        FROM play_events pe
        LEFT JOIN track_stats ts
          ON ts.user_plex_id = ?
         AND ts.plex_rating_key = pe.plex_rating_key
        WHERE pe.user_plex_id = ?
          ${sinceClause}
        GROUP BY tier
        ORDER BY
          CASE tier
            WHEN 'belter'      THEN 1
            WHEN 'decent'      THEN 2
            WHEN 'half-decent' THEN 3
            WHEN 'curatorr'    THEN 4
            WHEN 'skip'        THEN 5
            ELSE 6
          END
      `).all(...params);
    }

    // Music by decade: join play_events → track_enrichment, group by decade
    function queryDecades(since) {
      const sinceClause = since > 0 ? 'AND pe.started_at >= ?' : '';
      const params = since > 0 ? [userPlexId, since] : [userPlexId];
      return db.prepare(`
        SELECT
          CASE
            WHEN te.track_year BETWEEN 1900 AND 2099
              THEN (CAST(te.track_year / 10 AS INTEGER) * 10) || 's'
            WHEN te.original_release_date GLOB '[0-9][0-9][0-9][0-9]*'
              AND CAST(substr(te.original_release_date, 1, 4) AS INTEGER) BETWEEN 1900 AND 2099
              THEN (CAST(CAST(substr(te.original_release_date, 1, 4) AS INTEGER) / 10 AS INTEGER) * 10) || 's'
            ELSE NULL
          END AS decade,
          COUNT(*) AS plays
        FROM play_events pe
        LEFT JOIN track_enrichment te ON te.rating_key = pe.plex_rating_key
        WHERE pe.user_plex_id = ?
          AND pe.is_skip = 0
          ${sinceClause}
        GROUP BY decade
        HAVING decade IS NOT NULL
        ORDER BY decade ASC
      `).all(...params);
    }

    function formatHourLabel(clockHours) {
      const max = Math.max(...clockHours, 0);
      if (max <= 0) return null;
      const h = clockHours.indexOf(max);
      const ampm = h < 12 ? 'am' : 'pm';
      const h12 = h === 0 ? 12 : (h > 12 ? h - 12 : h);
      return h12 + ampm;
    }

    function buildFingerprint(stats, clockHours, activeDays, windowDays, topArtistPlays) {
      const safeWindowDays = Math.max(1, Number(windowDays || 1));
      const consistency = Math.min(100, Math.round((activeDays / safeWindowDays) * 100));
      const variety = Math.min(100, Math.round(Math.sqrt(stats.uniqueArtists || 0) / Math.sqrt(Math.max(stats.plays, 1)) * 220));
      const loyalty = stats.plays > 0 ? Math.min(100, Math.round((topArtistPlays / stats.plays) * 300)) : 0;
      const nightTotal = [22, 23, 0, 1, 2, 3, 4, 5].reduce((sum, hour) => sum + (clockHours[hour] || 0), 0);
      const nightOwl = stats.plays > 0 ? Math.min(100, Math.round((nightTotal / stats.plays) * 350)) : 0;
      const avgPlaysPerDay = activeDays > 0 ? stats.plays / activeDays : 0;
      const intensity = Math.min(100, Math.round(Math.sqrt(avgPlaysPerDay) / Math.sqrt(60) * 100));
      return { consistency, variety, loyalty, nightOwl, intensity };
    }

    const activeDays7d = queryDistinctDays(since7d);
    const activeDays30d = queryDistinctDays(since30d);
    const activeDays3m = queryDistinctDays(since3m);
    const activeDays12m = queryDistinctDays(since12m);
    const activeDaysAll = queryDistinctDays(0);
    const allTimeWindowDays = Math.max(1, Math.ceil((now - (firstPlayAt || now)) / 86400000));

    const reportSummaryByPeriod = {
      '7d': {
        plays: stats7d.plays,
        listenMs: stats7d.totalListenMs,
        activeDays: activeDays7d,
        uniqueArtists: stats7d.uniqueArtists,
        uniqueAlbums: stats7d.uniqueAlbums,
        uniqueTracks: stats7d.uniqueTracks,
      },
      '30d': {
        plays: stats30d.plays,
        listenMs: stats30d.totalListenMs,
        activeDays: activeDays30d,
        uniqueArtists: stats30d.uniqueArtists,
        uniqueAlbums: stats30d.uniqueAlbums,
        uniqueTracks: stats30d.uniqueTracks,
      },
      '3m': {
        plays: stats3m.plays,
        listenMs: stats3m.totalListenMs,
        activeDays: activeDays3m,
        uniqueArtists: stats3m.uniqueArtists,
        uniqueAlbums: stats3m.uniqueAlbums,
        uniqueTracks: stats3m.uniqueTracks,
      },
      '12m': {
        plays: stats12m.plays,
        listenMs: stats12m.totalListenMs,
        activeDays: activeDays12m,
        uniqueArtists: stats12m.uniqueArtists,
        uniqueAlbums: stats12m.uniqueAlbums,
        uniqueTracks: stats12m.uniqueTracks,
      },
      'all': {
        plays: statsAll.plays,
        listenMs: statsAll.totalListenMs,
        activeDays: activeDaysAll,
        uniqueArtists: statsAll.uniqueArtists,
        uniqueAlbums: statsAll.uniqueAlbums,
        uniqueTracks: statsAll.uniqueTracks,
      },
    };

    const summaryComparisonByPeriod = {
      '7d': summaryComp7d,
      '30d': summaryComp30d,
      '3m': summaryComp3m,
      '12m': summaryComp12m,
      'all': null,
    };

    const quickFactsByPeriod = {
      '7d': {
        streak: queryStreak(since7d),
        bestDay: queryBestDay(since7d),
        skipRate: stats7d.plays > 0 ? Math.round((stats7d.skips / stats7d.plays) * 100) : 0,
        mostActiveHour: formatHourLabel(clockHours7d),
      },
      '30d': {
        streak: queryStreak(since30d),
        bestDay: queryBestDay(since30d),
        skipRate: stats30d.plays > 0 ? Math.round((stats30d.skips / stats30d.plays) * 100) : 0,
        mostActiveHour: formatHourLabel(clockHours30d),
      },
      '3m': {
        streak: queryStreak(since3m),
        bestDay: queryBestDay(since3m),
        skipRate: stats3m.plays > 0 ? Math.round((stats3m.skips / stats3m.plays) * 100) : 0,
        mostActiveHour: formatHourLabel(clockHours3m),
      },
      '12m': {
        streak: queryStreak(since12m),
        bestDay: queryBestDay(since12m),
        skipRate: stats12m.plays > 0 ? Math.round((stats12m.skips / stats12m.plays) * 100) : 0,
        mostActiveHour: formatHourLabel(clockHours12m),
      },
      'all': {
        streak: queryStreak(0),
        bestDay: queryBestDay(0),
        skipRate: statsAll.plays > 0 ? Math.round((statsAll.skips / statsAll.plays) * 100) : 0,
        mostActiveHour: formatHourLabel(clockHoursAll),
      },
    };

    const tagStreamByPeriod = {
      '7d': queryTagStreamData(since7d),
      '30d': queryTagStreamData(since30d),
      '3m': queryTagStreamData(since3m),
      '12m': queryTagStreamData(since12m),
      'all': queryTagStreamData(0),
    };

    const tierBreakdownByPeriod = {
      '7d': queryTierBreakdown(since7d),
      '30d': queryTierBreakdown(since30d),
      '3m': queryTierBreakdown(since3m),
      '12m': queryTierBreakdown(since12m),
      'all': queryTierBreakdown(0),
    };

    const fingerprintByPeriod = {
      '7d': buildFingerprint(stats7d, clockHours7d, activeDays7d, 7, topArtists7d[0]?.play_count || 0),
      '30d': buildFingerprint(stats30d, clockHours30d, activeDays30d, 30, topArtists30d[0]?.play_count || 0),
      '3m': buildFingerprint(stats3m, clockHours3m, activeDays3m, 91, topArtists3m[0]?.play_count || 0),
      '12m': buildFingerprint(stats12m, clockHours12m, activeDays12m, 365, topArtists12m[0]?.play_count || 0),
      'all': buildFingerprint(statsAll, clockHoursAll, activeDaysAll, allTimeWindowDays, topArtistsAll[0]?.play_count || 0),
    };

    const decadeData7d = queryDecades(since7d);
    const decadeData30d = queryDecades(since30d);
    const decadeData3m = queryDecades(since3m);
    const decadeData12m = queryDecades(since12m);
    const decadeDataAll = queryDecades(0);
    const { heatmapData, heatmapStartDow } = buildActivityHeatmap(userPlexId, since52w, now);

    res.render(res.locals.uiNext ? 'report-b' : 'listening-report', {
      editorialPeriod: ['7d','30d','90d'].includes(req.query.period) ? req.query.period : '30d',
      listeningEditorial: res.locals.uiNext ? buildListeningEditorial(db,userPlexId,now,{periodDefinitions:{'7d':7,'30d':30,'90d':90},alignDays:true,trackLists:true}) : null,
      reportPatterns: res.locals.uiNext ? buildReportPatterns(db,userPlexId,now,{periodDefinitions:{'7d':7,'30d':30,'90d':90},alignDays:true}) : null,
      title: 'Listening Report — Curatorr',
      user,
      role,
      actualRole: getActualRole(req),
      adminPreview,
      config: safeConfig(config),
      firstPlayAt,
      statsAll,
      stats7d,
      stats30d,
      stats3m,
      stats12m,
      topArtists7d,
      topArtists30d,
      topArtists3m,
      topArtists12m,
      topArtistsAll,
      topAlbums7d,
      topAlbums30d,
      topAlbums3m,
      topAlbums12m,
      topAlbumsAll,
      topTracks7d,
      topTracks30d,
      topTracks3m,
      topTracksAll,
      topTracks12m,
      clockHours7d,
      clockHours30d,
      clockHours3m,
      clockHours12m,
      clockHoursAll,
      newData7d,
      newData30d,
      newData3m,
      newData12m,
      statsComp7d,
      statsComp30d,
      statsComp3m,
      statsComp12m,
      reportSummaryByPeriod,
      summaryComparisonByPeriod,
      quickFactsByPeriod,
      tagStreamByPeriod,
      tierBreakdownByPeriod,
      decadeData7d,
      decadeData30d,
      decadeData3m,
      decadeData12m,
      decadeDataAll,
      fingerprintByPeriod,
      heatmapData,
      heatmapStartDow,
      extraCss: ['/styles-layout.css', '/styles-curatorr.css'],
    });
  });

  // ── History ───────────────────────────────────────────────────────────────

  app.get('/api/music/playlists/insights', requireUser, requireWizardComplete, requireUserWizardComplete, async (req, res) => {
    const config = loadConfig();
    const { personalUserId, userPlexId } = await buildPageScope(req, config);
    const key = String(req.query.playlistKey || '').slice(0,256);
    const insights = getPlaylistInsights(db, personalUserId, key, userPlexId);
    if (!insights) return res.status(404).json({error:'Playlist not found for this account.'});
    res.json({ok:true,insights});
  });

  app.get('/listening-room', requireUser, requireWizardComplete, requireUserWizardComplete, async (req, res) => {
    const config = loadConfig();
    const { adminPreview, role, userPlexId } = await buildPageScope(req, config);
    const roomTracks = userPlexId ? getRecentHistory(db, userPlexId, 12, 0) : [];
    res.render('listening-room', { user: req.session.user, role, actualRole: getActualRole(req), adminPreview, config: safeConfig(config), roomSourceType: config.mediaServer?.type || 'plex', roomTracks });
  });

  app.get('/history', requireUser, requireWizardComplete, requireUserWizardComplete, async (req, res) => {
    const config = loadConfig();
    const user = req.session.user;
    const { adminPreview, role, userPlexId } = await buildPageScope(req, config);
    if(res.locals.uiNext) return res.render('history-b',{
      title:'Play History — Curatorr',user,role,actualRole:getActualRole(req),adminPreview,config:safeConfig(config),
      historyJournal:buildHistoryJournal(db,userPlexId,req.query)
    });
    const offset = Math.max(0, Number(req.query?.offset || 0));
    const limit = 100;
    const { history, hasMore } = paginateRolledHistory(
      (chunkLimit, chunkOffset) => getRecentHistory(db, userPlexId, chunkLimit, chunkOffset).map((event) => ({
        ...event,
        track_title: stripArtistSuffix(event.track_title, event.artist_name),
      })),
      { limit, offset },
    );
    const historyPopularity = getAlbumPopularTrackRanks(db, history.map((event) => event.plex_rating_key));
    const decoratedHistory = attachAlbumPopularity(history, historyPopularity, 'plex_rating_key').map((event) => ({
      ...event,
      curatorrTier: deriveHistoryTier(event, config),
    }));

    res.render('history', {
      historyJournal: res.locals.uiNext ? buildHistoryJournal(db,userPlexId,req.query) : null,
      title: 'Play History — Curatorr',
      user,
      role,
      actualRole: getActualRole(req),
      adminPreview,
      config: safeConfig(config),
      history: decoratedHistory,
      hasMore,
      offset,
      limit,
      extraCss: ['/styles-layout.css', '/styles-curatorr.css'],
    });
  });

  // ── Artists ───────────────────────────────────────────────────────────────

  app.get('/api/music/playlists/overview-card',requireUser,requireWizardComplete,requireUserWizardComplete,async(req,res)=>{
    const {personalUserId,userPlexId}=await buildPageScope(req,loadConfig());
    const card=getOverviewPlaylist(db,personalUserId,String(req.query.playlistKey||'').slice(0,256),userPlexId,req.query.page);
    if(!card)return res.status(404).json({error:'Playlist not found for this account.'});
    res.set('Cache-Control','no-store');return res.json({ok:true,...card});
  });

  app.get('/library/track-card/:key',requireUser,requireWizardComplete,requireUserWizardComplete,async(req,res)=>{
    if(!res.locals.uiNext)return res.sendStatus(404);
    const config=loadConfig(),user=req.session.user,{adminPreview,userPlexId}=await buildPageScope(req,config);
    const row=getLibraryTrack(db,userPlexId,req.params.key);if(!row)return res.status(404).send('This track is no longer in your stored library.');
    const t={...row,track_title:stripArtistSuffix(row.track_title,row.artist_name),curatorrTier:deriveTrackTier(row)};
    res.set('Cache-Control','no-store');return res.render('partials/track-detail-card',{t,name:adminPreview?.selectedName||user.username});
  });

  app.get('/library/favourites-playback',requireUser,requireWizardComplete,requireUserWizardComplete,async(req,res)=>{
    res.set('Cache-Control','no-store');
    try{const config=loadConfig(),{adminPreview,userPlexId}=await buildPageScope(req,config);
      if(adminPreview?.selectedUserId||getPreviewUserId?.(req))return res.status(403).json({error:'Sign in as your own Plex listener to play favourites.'});
      const tab=['tracks','artists','albums'].includes(req.query.tab)?req.query.tab:'tracks';
      const favourites=await getLibraryFavourites(config,req.session,{tracks:'track',artists:'artist',albums:'album'}[tab]);
      return res.json(favouritePlayback(db,userPlexId,tab,req.query,favourites,a=>deriveArtistTier(a,config)));
    }catch(error){return res.status(502).json({error:error.message||'Your favourites could not be loaded. Your queue is unchanged.'});}
  });

  app.get('/library', requireUser, requireWizardComplete, requireUserWizardComplete, async (req, res) => {
    const tab = ['artists','albums'].includes(req.query.tab) ? req.query.tab : 'tracks';
    if (!res.locals.uiNext) {
      const params = new URLSearchParams(req.query); params.delete('tab');
      return res.redirect('/' + (tab==='albums'?'tracks':tab) + (params.size ? '?' + params : ''));
    }
    const config = loadConfig(), user = req.session.user;
    const {adminPreview, role, userPlexId} = await buildPageScope(req, config);
    const favouritesOnly=tab==='tracks'?req.query.scope==='favourites':req.query.filter==='favourites';
    let favourites=[],favouritesError='';
    if(favouritesOnly){res.set('Cache-Control','no-store');try{if(adminPreview?.selectedUserId||getPreviewUserId?.(req))throw Error('Sign in as your own Plex listener to see favourites.');favourites=await getLibraryFavourites(config,req.session,{tracks:'track',artists:'artist',albums:'album'}[tab]);}catch(error){favouritesError=error.message||'Plex favourites could not be loaded. Please try again.';}}
    const libraryPage = tab === 'tracks' ? getLibraryPage(db, userPlexId, req.query, favourites) : null;
    if (libraryPage) libraryPage.rows = libraryPage.rows.map(track => ({...track, track_title:stripArtistSuffix(track.track_title,track.artist_name),curatorrTier:deriveTrackTier(track)}));
    // Artists represents the selected listener's stored artist profiles, not the full media catalogue.
    let artists=tab==='artists'&&userPlexId?getTopArtists(db,userPlexId,-1):[];
    if(tab==='artists'&&favouritesOnly)artists=includeFavouriteArtists(db,artists,favourites);
    const artistPage = tab === 'artists' ? getArtistLibraryPage(artists.map(artist=>({...artist,curatorrTier:deriveArtistTier(artist,config)})), req.query) : null;
    return res.render('tracks-b',{title:'Library — Curatorr',user,role,actualRole:getActualRole(req),adminPreview,config:safeConfig(config),libraryPage,artistPage,albumPage:tab==='albums'?getAlbumLibraryPage(db,userPlexId,req.query,favourites):null,favouritesError,libraryTab:tab});
  });

  app.get('/artists', requireUser, requireWizardComplete, requireUserWizardComplete, async (req, res) => {
    if (res.locals.uiNext) { const params = new URLSearchParams(req.query); params.set('tab','artists'); return res.redirect('/library?' + params); }
    const config = loadConfig();
    const user = req.session.user;
    const { adminPreview, role, userPlexId, suggestionUserId } = await buildPageScope(req, config);
    const artists = getTopArtists(db, userPlexId, 500).map((artist) => ({
      ...artist,
      curatorrTier: deriveArtistTier(artist, config),
    }));
    let suggestions = await loadSuggestionBundle(recommendationService, suggestionUserId, { artistLimit: 16 });
    if (recommendationService && suggestionUserId) {
      try {
        const rebuilt = await recommendationService.rebuildSuggestionsForUser(suggestionUserId, { artistLimit: 16 });
        suggestions = rebuilt?.cached || suggestions;
      } catch (_err) {
        // Fall back to cached suggestions if the automatic rebuild fails.
      }
    }
    const lidarrStatus = await buildLidarrStatusBundle(db, lidarrService, suggestionUserId, suggestions.artists);
    const lidarrAutomationEligible = canUserAccessLidarrAutomation(loadConfig(), { ...req.session.user, role });
    const lidarrQuota = lidarrAutomationEligible && lidarrService
      ? lidarrService.getRoleQuota(role, getCurrentLidarrUsage(db, suggestionUserId).usage || {})
      : null;

    res.render('artists', {
      title: 'Artists — Curatorr',
      user,
      role,
      actualRole: getActualRole(req),
      adminPreview,
      config: safeConfig(config),
      artists,
      suggestedArtists: lidarrStatus.actionableSuggestions,
      lidarrStatus,
      lidarrAutomationEligible,
      lidarrQuota,
      extraCss: ['/styles-layout.css', '/styles-curatorr.css'],
    });
  });

  // ── Discover ─────────────────────────────────────────────────────────────

  app.get('/discover', requireUser, requireWizardComplete, requireUserWizardComplete, async (req, res) => {
    const discoveryTab=discoverySection(req.query);
    if(res.locals.uiNext&&req.query.tools==='1')return res.redirect(legacyDiscoveryUrl('search',req.query));
    if(res.locals.uiNext&&['missing','requests'].includes(discoveryTab))return renderMissingPage(discoveryTab==='missing'?'tracks':'requests','Discovery — Curatorr')(req,res);
    const config = loadConfig();
    const user = req.session.user;
    const { adminPreview, role, userPlexId, suggestionUserId } = await buildPageScope(req, config);
    const lidarrAutomationEligible = canUserAccessLidarrAutomation(loadConfig(), { ...req.session.user, role });
    const lidarrQuota = lidarrService?.isConfigured() && lidarrAutomationEligible
      ? lidarrService.getRoleQuota(role, getCurrentLidarrUsage(db, userPlexId).usage || {})
      : null;
    if(res.locals.uiNext && discoveryTab==='for-you') {
      const hasSource=Boolean(String(config.discovery?.lastfmApiKey||'').trim()) || isListenbrainzFallbackEnabled(config);
      return res.render('discover-b',{
        title:'Discover — Curatorr',user,role,actualRole:getActualRole(req),adminPreview,config:safeConfig(config),discoveryTab,
        recentAddedAlbums:buildDiscoverRecentAlbumCarousels(db,suggestionUserId,{addedLimit:24,requestedLimit:0}).recentAdded,
        listeningEditorial:buildListeningEditorial(db,userPlexId,Date.now(),{discovery:true}),
        discoveryRecommendations:getDiscoveryRecommendations(db,suggestionUserId,{limit:24,includeSimilar:hasSource&&canUserSeeDiscoveryPipeline(config,role)})
      });
    }
    const discoverSuggestions = await loadSuggestionBundle(recommendationService, suggestionUserId, { artistLimit: 24 });
    const lidarrStatus = buildLidarrStatusBundle(db, lidarrService, suggestionUserId, discoverSuggestions.artists);
    const recentAlbumCarousels = buildDiscoverRecentAlbumCarousels(db, suggestionUserId, { addedLimit: 16, requestedLimit: 0 });
    const disc = config.discovery || {};
    // Last.fm, or ListenBrainz when there's no usable Last.fm key and the fallback is on.
    const hasDiscoverySource = Boolean(String(disc.lastfmApiKey || '').trim()) || isListenbrainzFallbackEnabled(config);
    const discoveryConfig = {
      enabled: hasDiscoverySource,
      showTrendingArtists: hasDiscoverySource ? (disc.showTrendingArtists ?? true) : false,
      showTrendingTracks:  hasDiscoverySource ? (disc.showTrendingTracks  ?? true) : false,
      showSimilarArtists:  hasDiscoverySource ? (disc.showSimilarArtists  ?? true) : false,
    };
    const discoveryPipelineEligible = hasDiscoverySource && canUserSeeDiscoveryPipeline(config, role);
    const suggestedArtists = discoveryPipelineEligible
      ? lidarrStatus.actionableSuggestions
      : lidarrStatus.actionableSuggestions.filter((a) => a.source !== 'lastfm-similar');

    res.render(res.locals.uiNext?'discover-b':'discover', {
      discoveryTab, discoveryQuery:typeof req.query.q==='string'?req.query.q.slice(0,200):'',
      listeningEditorial: res.locals.uiNext ? buildListeningEditorial(db,userPlexId,Date.now(),{discovery:true}) : null,
      title: 'Discover — Curatorr',
      user,
      role,
      actualRole: getActualRole(req),
      adminPreview,
      config: safeConfig(config),
      lidarrAutomationEligible,
      lidarrQuota,
      suggestedArtists,
      lidarrStatus,
      recentAddedAlbums: recentAlbumCarousels.recentAdded,
      recentRequestedAlbums: recentAlbumCarousels.recentRequested,
      discoveryConfig,
      extraCss: ['/styles-layout.css', '/styles-curatorr.css'],
    });
  });

  // ── Tracks ────────────────────────────────────────────────────────────────

  app.get('/tracks', requireUser, requireWizardComplete, requireUserWizardComplete, async (req, res) => {
    if (res.locals.uiNext) { const params = new URLSearchParams(req.query); params.set('tab','tracks'); return res.redirect('/library?' + params); }
    const config = loadConfig();
    const user = req.session.user;
    const { adminPreview, role, userPlexId, suggestionUserId } = await buildPageScope(req, config);
    const libraryPage = null;
    const trackRows = (libraryPage ? libraryPage.rows : getTopTracks(db, userPlexId, 500)).map((track) => ({
      ...track,
      track_title: stripArtistSuffix(track.track_title, track.artist_name),
      curatorrTier: deriveTrackTier(track),
    }));
    const trackPopularity = getAlbumPopularTrackRanks(db, trackRows.map((track) => track.rating_key));
    const tracks = attachAlbumPopularity(trackRows, trackPopularity);
    const smartSettings = config.smartPlaylist || {};
    const completionThresholdMs = (Number(smartSettings.completionThresholdSeconds) || 20) * 1000;
    const completedKeys = getCompletedTrackKeys(db, userPlexId, completionThresholdMs);
    const suggestions = await loadSuggestionBundle(recommendationService, suggestionUserId, {
      trackLimit: 10,
      albumLimit: 10,
    });

    res.render('tracks', {
      libraryPage,
      title: 'Tracks — Curatorr',
      user,
      role,
      actualRole: getActualRole(req),
      adminPreview,
      config: safeConfig(config),
      tracks,
      completedKeys: [...completedKeys],
      suggestedTracks: suggestions.tracks,
      suggestedAlbums: suggestions.albums,
      extraCss: ['/styles-layout.css', '/styles-curatorr.css'],
    });
  });

  // ── Playlists ─────────────────────────────────────────────────────────────

  app.get('/playlists', requireUser, requireWizardComplete, requireUserWizardComplete, async (req, res) => {
    if (req.query.tab === 'blend') {
      if (res.locals.uiNext) return renderBlendPage(req,res);
      const params = new URLSearchParams(req.query);params.delete('tab');return res.redirect('/blend'+(params.size?'?'+params:''));
    }
    const config = loadConfig();
    const user = req.session.user;
    const { adminPreview, role, personalUserId: userPlexId } = await buildPageScope(req, config);
    const userPrefs = userPlexId ? getUserPreferences(db, userPlexId) : null;
    const lidarrAutomationEligible = canUserAccessLidarrAutomation(loadConfig(), { ...req.session.user, role });
    const lidarrConfigured = Boolean(lidarrService?.isConfigured?.());
    const lastSync = getLastPlaylistSync(db, userPlexId);
    const userPersonalPlaylists = (() => { try { return listUserPersonalPlaylists(db, userPlexId); } catch { return []; } })();
    const personalPlaylistMap = new Map(userPersonalPlaylists.map((playlist) => [String(playlist?.id || '').trim(), playlist]));
    const generatedPlaylists = playlistService?.listGenerated(userPlexId, { activeOnly: false }) || [];
    const generatedPlaylistKeys = new Set(generatedPlaylists.map((playlist) => String(playlist?.playlistKey || '').trim()).filter(Boolean));
    const canonicalPlaylists = playlistService?.getCanonicalPlaylist(userPlexId) || { legacy: null, generated: [], curatorred: null };
    const generatedCards = generatedPlaylists
      .map((playlist) => ({
        playlistKind: 'generated',
        playlistKey: String(playlist.playlistKey || ''),
        playlistType: String(playlist.playlistType || ''),
        plexPlaylistId: String(playlist.plexPlaylistId || ''),
        playlistTitle: String(playlist.playlistTitle || playlist.playlistKey || 'Playlist'),
        artworkMode: String(playlist.artworkMode || 'auto'),
        customArtworkAsset: String(playlist.customArtworkAsset || ''),
        preservedArtworkAsset: String(playlist.preservedArtworkAsset || ''),
        sourceType: String(playlist.sourceType || ''),
        sourceRef: String(playlist.sourceRef || ''),
        sourceTitle: String(playlist.sourceTitle || ''),
        sourceOwner: String(playlist.sourceOwner || ''),
        importedSyncPeriod: String(playlist.importedSyncPeriod || 'disabled'),
        trackCount: Number(playlist.trackCount || 0),
        missingCount: Number(playlist.missingCount || 0),
        curatorrUpdatedAt: Number(playlist.lastBuiltAt || playlist.lastSyncedAt || playlist.updatedAt || playlist.createdAt || 0),
        curatorrCreatedAt: Number(playlist.createdAt || 0),
        state: playlist.active === false ? 'disabled' : (playlist.plexPlaylistId ? 'synced' : 'pending'),
        active: playlist.active !== false,
        backupOnly: Boolean(playlist.backupOnly),
        combined: String(playlist.playlistType || '') === 'personal'
          && Boolean(personalPlaylistMap.get(String(playlist.playlistKey || '').replace(/^personal:/, ''))?.rules?.combined),
        description: String(playlist.playlistType || 'generated'),
        playlistAudience: resolvePlaylistAudience(playlist.playlistType, playlist.playlistKey, personalPlaylistMap, playlist.sourceType, playlist.audience),
        artPath: '',
        artUrl: buildStoredPlaylistArtworkUrl(playlist.artworkMode === 'custom'
          ? playlist.customArtworkAsset
          : (playlist.artworkMode === 'preserve' ? playlist.preservedArtworkAsset : '')),
        tracksAdded: Number(lastSync?.tracks_added || 0),
        tracksRemoved: Number(lastSync?.tracks_removed || 0),
      }))
      .sort(comparePlaylistCards);
    const draftCards = userPersonalPlaylists
      .filter((playlist) => {
        const playlistId = String(playlist?.id || '').trim();
        return playlistId && !generatedPlaylistKeys.has(`personal:${playlistId}`);
      })
      .map((playlist) => ({
        playlistKind: 'draft',
        playlistKey: `personal:${String(playlist.id || '').trim()}`,
        playlistType: 'personal',
        plexPlaylistId: '',
        playlistTitle: String(playlist.name || 'Playlist'),
        sourceType: '',
        sourceTitle: '',
        sourceOwner: '',
        trackCount: 0,
        missingCount: 0,
        curatorrUpdatedAt: Number(playlist.updatedAt || playlist.createdAt || 0),
        curatorrCreatedAt: Number(playlist.createdAt || 0),
        state: 'draft',
        active: true,
        description: 'personal draft',
        playlistAudience: resolvePlaylistAudience('personal', `personal:${String(playlist.id || '').trim()}`, personalPlaylistMap),
        artPath: '',
        tracksAdded: 0,
        tracksRemoved: 0,
      }))
      .sort(comparePlaylistCards);
    const playlistCards = [];
    if (canonicalPlaylists.legacy) {
      playlistCards.push({
        playlistKind: 'legacy',
        playlistKey: '',
        playlistType: 'legacy',
        plexPlaylistId: String(canonicalPlaylists.legacy.playlist_id || ''),
        playlistTitle: String(canonicalPlaylists.legacy.playlist_title || 'Curatorred Playlist'),
        trackCount: Number(lastSync?.track_count || 0),
        curatorrUpdatedAt: Number(lastSync?.synced_at || 0),
        state: canonicalPlaylists.legacy.playlist_id ? 'synced' : 'pending',
        active: true,
        description: 'Current Curatorr playlist',
        playlistAudience: 'system',
        artPath: '',
        tracksAdded: Number(lastSync?.tracks_added || 0),
        tracksRemoved: Number(lastSync?.tracks_removed || 0),
      });
    }
    playlistCards.push(...generatedCards);
    playlistCards.push(...draftCards);
    playlistCards.sort(comparePlaylistCards);
    const userPlexToken = ctx.resolveUserPlexServerToken(config, userPlexId);
    // Option lists come from a cache rebuilt off the request path (issue #196); fetch them
    // alongside the artwork lookup rather than after it.
    const [builderOptions] = await Promise.all([
      getPlaylistBuilderOptions(db),
      attachPlaylistArtwork(playlistCards, config, fetchPlexPlaylistsForToken, userPlexToken),
    ]);

    if (res.locals.uiNext) {
      const covers = db.prepare("SELECT COALESCE(NULLIF(p.artist_name,''),m.artist_name) artist,COALESCE(NULLIF(p.album_name,''),m.album_name) album FROM playlist_tracks p LEFT JOIN master_tracks m ON m.rating_key=p.rating_key WHERE p.user_plex_id=? AND p.playlist_key=? ORDER BY p.source_position LIMIT 100");
      for (const card of playlistCards) {
        const rows = covers.all(userPlexId, card.playlistKey || '');
        card.nextCovers = [...new Map(rows.filter(row=>row.artist && row.album).map(row=>[row.artist+'\0'+row.album,row])).values()].slice(0,4);
      }
    }
    res.render('playlists', {
      title: 'Playlists — Curatorr',
      user,
      role,
      actualRole: getActualRole(req),
      adminPreview,
      config: safeConfig(config),
      lastSync,
      playlistCards,
      plexMachineId: String(config.plex?.machineId || ''),
      ...builderOptions,
      allUserIds:    (() => { try { return getAllUserIds(db);        } catch { return []; } })(),
      currentUserId: userPlexId,
      lastfmUsername: String(userPrefs?.lastfmUsername || ''),
      listenbrainzUsername: String(userPrefs?.listenbrainzUsername || ''),
      spotifyUserId: String(userPrefs?.spotifyUserId || ''),
      spotifyConnected: Boolean(userPrefs?.spotifyRefreshToken || userPrefs?.spotifyAccessToken),
      spotifyConfigured: Boolean(spotifyService?.isConfigured?.()),
      youtubeConfigured: Boolean(youtubeService?.isConfigured?.()),
      spotifyDisplayName: String(userPrefs?.spotifyDisplayName || ''),
      tidalConnected: Boolean(userPrefs?.tidalRefreshToken || userPrefs?.tidalAccessToken),
      tidalConfigured: Boolean(tidalService?.isConfigured?.()),
      importedSourceTypes: IMPORTED_PLAYLIST_SOURCE_TYPES,
      lidarrAutomationEligible,
      lidarrConfigured,
      blendableUsers: await buildBlendableUsers(
        db,
        config,
        adminPreview,
        resolveLocalUsers,
        normalizeIdentityList,
        fetchPlexUser,
        fetchPlexHomeUsers,
        parsePlexUsers,
      ),
      userPersonalPlaylists,
      extraCss: ['/styles-layout.css', '/styles-curatorr.css'],
    });
  });

  // ── Blend ─────────────────────────────────────────────────────────────────

  // ── Missing tracks ────────────────────────────────────────────────────────
  // Every imported playlist's missing tracks with their Lidarr status. The page loads its data
  // from /api/music/missing-tracks.
  // Lidarr Requests shares the view; pageMode picks which table it shows.
  const renderMissingPage = (pageMode, title) => async (req, res) => {
    if(res.locals.uiNext&&req.path!=='/discover')return res.redirect(legacyDiscoveryUrl(pageMode==='requests'?'requests':'missing',req.query));
    const config = loadConfig();
    const { adminPreview, role } = await buildPageScope(req, config);
    res.render(res.locals.uiNext?'discover-b':'missing-tracks', {
      discoveryTab:pageMode==='requests'?'requests':'missing',
      title,
      pageMode,
      user: req.session.user,
      role,
      actualRole: getActualRole(req),
      adminPreview,
      config: safeConfig(config),
      lidarrAutomationEligible: Boolean(canUserAccessLidarrAutomation(config, { ...req.session.user, role })),
      lidarrConfigured: Boolean(lidarrService?.isConfigured?.()),
      extraCss: ['/styles-layout.css', '/styles-curatorr.css'],
    });
  };
  app.get('/missing-tracks', requireUser, requireWizardComplete, requireUserWizardComplete, renderMissingPage('tracks', 'Missing Tracks — Curatorr'));
  app.get('/lidarr-requests', requireUser, requireWizardComplete, requireUserWizardComplete, renderMissingPage('requests', 'Lidarr Requests — Curatorr'));

  async function renderBlendPage(req, res) {
    const config = loadConfig();
    const { adminPreview, role, userPlexId } = await buildPageScope(req, config);
    const blendableUsers = await buildBlendableUsers(
      db,
      config,
      adminPreview,
      resolveLocalUsers,
      normalizeIdentityList,
      fetchPlexUser,
      fetchPlexHomeUsers,
      parsePlexUsers,
    );
    const blendCarouselUsers = await buildBlendCarouselUsers(
      db,
      config,
      userPlexId,
      blendableUsers,
      fetchPlexPlaylistsForToken,
    );
    const currentBlendUser = blendableUsers.find((entry) => String(entry?.id || '').trim().toLowerCase() === String(userPlexId || '').trim().toLowerCase()) || null;
    res.render(res.locals.uiNext?'blend-b':'blend', {
      title: res.locals.uiNext?'Playlists · Blend — Curatorr':'Blend — Curatorr',
      user: req.session.user,
      role,
      actualRole: getActualRole(req),
      adminPreview,
      config: safeConfig(config),
      blendableUsers,
      blendCarouselUsers,
      currentUserId: userPlexId,
      currentUserName: String(currentBlendUser?.name || userPlexId).trim() || userPlexId,
      currentUserAvatarUrl: String(currentBlendUser?.avatarUrl || req.session?.user?.thumb || '').trim(),
      currentUserAvatarLabel: String(currentBlendUser?.avatarLabel || userPlexId).trim().charAt(0).toUpperCase() || 'P',
      mediaServerType: String(config?.mediaServer?.type || 'plex').toLowerCase(),
      extraCss: ['/styles-layout.css', '/styles-curatorr.css'],
    });
  }
  app.get('/blend', requireUser, requireWizardComplete, requireUserWizardComplete, (req,res) => {
    if(res.locals.uiNext){const params=new URLSearchParams(req.query);params.set('tab','blend');return res.redirect('/playlists?'+params);}
    return renderBlendPage(req,res);
  });

  // ── User settings ─────────────────────────────────────────────────────────

  app.get('/user-settings', requireUser, (req, res) => {
    const config = loadConfig();
    const userPlexId = String(req.session?.user?.username || '').trim();
    const { mustIncludeArtists, neverIncludeArtists } = getResolvedUserArtistFilters(db, config, userPlexId);
    const filterArtists = dedupeMasterArtistNames([
      ...getArtistsFromMaster(db),
      ...mustIncludeArtists,
      ...neverIncludeArtists,
    ]).map((artistName) => ({
      name: artistName,
      thumb: `/api/music/thumb/artist/${encodeURIComponent(artistName)}?v=user-settings-artist-thumb-1`,
    }));
    const userPrefs = userPlexId ? getUserPreferences(db, userPlexId) : null;
    const userPreset = userPrefs?.smartConfig?.preset || null;
    const lastfmUsername = userPrefs?.lastfmUsername || '';
    const lastfmEnabledStations = userPrefs?.lastfmEnabledStations || [];
    const lastfmStationSorts = userPrefs?.lastfmStationSorts || {};
    const lastfmStationFinalOrderings = userPrefs?.lastfmStationFinalOrderings || {};
    const lastfmBackfillCursor = userPrefs?.lastfmBackfillCursor ?? 0;
    const listenbrainzUsername = userPrefs?.listenbrainzUsername || '';
    const listenbrainzToken = userPrefs?.listenbrainzToken || '';
    const listenbrainzEnabledPlaylists = userPrefs?.listenbrainzEnabledPlaylists || [];
    const listenbrainzPlaylistSorts = userPrefs?.listenbrainzPlaylistSorts || {};
    const listenbrainzPlaylistFinalOrderings = userPrefs?.listenbrainzPlaylistFinalOrderings || {};
    const spotifyUserId = userPrefs?.spotifyUserId || '';
    const spotifyDisplayName = userPrefs?.spotifyDisplayName || '';
    const spotifyConnected = Boolean(userPrefs?.spotifyRefreshToken || userPrefs?.spotifyAccessToken);
    const tidalConnected = Boolean(userPrefs?.tidalRefreshToken || userPrefs?.tidalAccessToken);
    res.render('user-settings', {
      title: 'My Settings — Curatorr',
      user: req.session.user,
      role: getEffectiveRole(req),
      actualRole: getActualRole(req),
      config: safeConfig(config),
      filterArtists,
      mustIncludeArtists,
      neverIncludeArtists,
      userPreset,
      lastfmUsername,
      lastfmEnabledStations,
      lastfmStationSorts,
      lastfmStationFinalOrderings,
      lastfmBackfillCursor,
      listenbrainzUsername,
      listenbrainzToken,
      listenbrainzEnabledPlaylists,
      listenbrainzPlaylistSorts,
      listenbrainzPlaylistFinalOrderings,
      spotifyUserId,
      spotifyDisplayName,
      spotifyConnected,
      tidalConfigured: Boolean(tidalService?.isConfigured?.()),
      tidalConnected,
      tidalDisplayName: userPrefs?.tidalDisplayName || '',
      tidalCountryCode: userPrefs?.tidalCountryCode || '',
      plexPasswordLogin: (() => {
        const sessionUser = req.session?.user || {};
        const plexId = String(sessionUser.plexId || '').trim();
        if (String(sessionUser.source || '').toLowerCase() !== 'plex' || !plexId) return null;
        const entry = ctx.resolvePlexPasswordLogins?.(loadConfig())?.[plexId] || null;
        return {
          isSet: Boolean(entry?.passwordHash),
          updatedAt: Number(entry?.updatedAt || 0),
          signedInWithPassword: sessionUser.authMethod === 'password',
          username: String(sessionUser.username || ''),
          email: String(sessionUser.email || ''),
        };
      })(),
      error: String(req.query?.error || '').trim() || null,
      success: String(req.query?.success || '').trim() || null,
      extraCss: ['/styles-layout.css', '/styles-settings.css'],
    });
  });
}

function safeConfig(config) {
  return {
    general: config.general || {},
    plex: { url: config.plex?.url || '', tokenSet: Boolean(config.plex?.token), libraries: config.plex?.libraries || [] },
    tautulli: { url: config.tautulli?.url || '', configured: Boolean(config.tautulli?.url) },
    lidarr: { url: config.lidarr?.url || '', configured: Boolean(config.lidarr?.url) },
    theme: config.theme || {},
    smartPlaylist: config.smartPlaylist || {},
    filters: config.filters || {},
    wizard: config.wizard || {},
  };
}

function normalizeTierKey(value) {
  const key = String(value || '').trim().toLowerCase();
  if (key === 'half decent') return 'half-decent';
  return key;
}

function buildTierBadge(key = 'decent') {
  const normalized = normalizeTierKey(key);
  if (normalized === 'skip') return { key: 'skip', label: 'Skip', tone: 'skip' };
  if (normalized === 'half-decent') return { key: 'half-decent', label: 'Half Decent', tone: 'half-decent' };
  if (normalized === 'belter') return { key: 'belter', label: 'Belter', tone: 'belter' };
  if (normalized === 'decent') return { key: 'decent', label: 'Decent', tone: 'decent' };
  if (normalized === 'curatorr') return { key: 'curatorr', label: 'Curatorr', tone: 'curatorr' };
  return { key: 'decent', label: 'Decent', tone: 'decent' };
}

function deriveArtistTier(artist, config = {}) {
  if (!artist || typeof artist !== 'object') return buildTierBadge('decent');
  if (artist.excluded) return buildTierBadge('skip');
  const smartSettings = config?.smartPlaylist || {};
  const skipThreshold = Number(smartSettings.artistSkipRank ?? 2);
  const belterThreshold = Number(smartSettings.artistBelterRank ?? 8);
  const score = Number(artist.ranking_score);
  if (Number.isFinite(score)) {
    if (score <= skipThreshold) return buildTierBadge('skip');
    if (score < 5) return buildTierBadge('half-decent');
    if (score >= belterThreshold) return buildTierBadge('belter');
    return buildTierBadge('decent');
  }
  if (Number(artist.total_skips || 0) > 0) return buildTierBadge('half-decent');
  if (Number(artist.total_plays || 0) > 0) return buildTierBadge('decent');
  return buildTierBadge('curatorr');
}

function deriveTrackTier(track) {
  if (!track || typeof track !== 'object') return null;
  if (track.excluded) return buildTierBadge('skip');
  const tier = normalizeTierKey(track.tier);
  // Only use explicitly set tiers (not the DB default 'curatorr')
  if (['skip', 'half-decent', 'decent', 'belter'].includes(tier)) {
    return buildTierBadge(tier);
  }
  // Derive from observed behaviour
  if (Number(track.total_skips || 0) > 0) return buildTierBadge('half-decent');
  if (Number(track.total_plays || 0) > 0) return buildTierBadge('decent');
  return null; // never played — show nothing
}

export function deriveHistoryTier(event, config = {}) {
  if (!event || typeof event !== 'object') return buildTierBadge('decent');
  const listenedMs = Number(event.duration_ms || 0);
  const trackDurationMs = Number(event.track_duration_ms || 0);
  const smartSettings = config?.smartPlaylist || {};
  const skipThresholdMs = (Number(smartSettings.skipThresholdSeconds) || 30) * 1000;
  if (trackDurationMs > 0) {
    return buildTierBadge(classifyTier(listenedMs, trackDurationMs, smartSettings));
  }
  if (listenedMs > 0 && listenedMs < skipThresholdMs) {
    return buildTierBadge('skip');
  }
  return deriveTrackTier({
    excluded: Boolean(event.current_excluded),
    force_included: Boolean(event.current_force_included),
    tier: event.current_tier,
  });
}

async function loadSuggestionBundle(recommendationService, userPlexId, options = {}) {
  if (!recommendationService || !userPlexId) return { artists: [], albums: [], tracks: [] };
  let cached = { artists: [], albums: [], tracks: [] };
  try {
    cached = recommendationService.listCachedSuggestions(userPlexId, options) || cached;
  } catch (_err) {
    cached = { artists: [], albums: [], tracks: [] };
  }
  // Rebuild if cache is empty or any recommendation artist is from a stale/old model.
  const artistCacheNeedsRefresh = !Array.isArray(cached.artists)
    || cached.artists.length === 0
    || cached.artists.some((artist) => {
      const src = String(artist?.source || '');
      if (src !== 'library-affinity' && src !== 'lastfm-similar') return false;
      return String(artist?.reason?.modelVersion || '').trim() !== ARTIST_RECOMMENDATION_MODEL_VERSION;
    });
  const count = (cached.artists?.length || 0) + (cached.albums?.length || 0) + (cached.tracks?.length || 0);
  if (count > 0 && !artistCacheNeedsRefresh) return cached;
  try {
    const rebuilt = await recommendationService.rebuildSuggestionsForUser(userPlexId, options);
    cached = rebuilt?.cached || cached;
  } catch (err) {
    return cached;
  }
  return cached;
}

function normalizeName(value) {
  return String(value || '').trim().toLowerCase();
}

function normalizeLidarrSourceKind(value) {
  return String(value || '').trim().toLowerCase() === 'automatic' ? 'automatic' : '';
}

function formatLidarrSourceLabel(value) {
  return normalizeLidarrSourceKind(value) === 'automatic' ? 'Automatic' : (String(value || '').trim() ? 'Manual' : '');
}

function resolveLidarrSourceLabel(suggestion, statusKey = '') {
  const reason = suggestion?.reason && typeof suggestion.reason === 'object' ? suggestion.reason : {};
  const starterAlbum = reason?.starterAlbum && typeof reason.starterAlbum === 'object' ? reason.starterAlbum : null;
  const latestAlbum = reason?.latestAlbum && typeof reason.latestAlbum === 'object' ? reason.latestAlbum : null;
  const normalizedStatusKey = String(statusKey || '').trim().toLowerCase();
  if (normalizedStatusKey === 'suggested' || normalizedStatusKey === 'already_in_lidarr') return '';
  if (normalizedStatusKey === 'queued_for_lidarr' || normalizedStatusKey === 'adding_to_lidarr') {
    return formatLidarrSourceLabel(reason?.requestSourceKind || reason?.queuedSourceKind || '');
  }
  return formatLidarrSourceLabel(
    latestAlbum?.sourceKind
    || starterAlbum?.sourceKind
    || reason?.artistAddedSourceKind
    || reason?.requestSourceKind
    || ''
  );
}

function resolveLidarrSourceFromRequest(request) {
  if (!request || typeof request !== 'object') return '';
  const detail = request.detail && typeof request.detail === 'object' ? request.detail : {};
  return formatLidarrSourceLabel(detail.albumSource || detail.requestSource || request.sourceKind || '');
}

function appendLidarrSourceDetail(detail, sourceLabel) {
  const normalizedDetail = String(detail || '').trim();
  const normalizedSource = String(sourceLabel || '').trim();
  if (!normalizedSource) return normalizedDetail;
  return normalizedDetail ? `${normalizedDetail} · ${normalizedSource}` : normalizedSource;
}

function isProgressReviewable(progress, statusKey = '') {
  if (!progress || typeof progress !== 'object') return false;
  const currentStage = String(progress.currentStage || '').trim().toLowerCase();
  const normalizedStatusKey = String(statusKey || '').trim().toLowerCase();
  if (!currentStage || currentStage === 'catalog_complete') return false;
  if (normalizedStatusKey === 'in_library') return false;
  return true;
}

function deriveLidarrStateLabel(suggestion, progress) {
  const suggestionStatus = String(suggestion?.status || '').trim().toLowerCase();
  const currentStage = String(progress?.currentStage || '').trim().toLowerCase();
  const lastManualSearchStatus = String(progress?.lastManualSearchStatus || '').trim().toLowerCase();
  const reason = suggestion?.reason && typeof suggestion.reason === 'object' ? suggestion.reason : {};
  const albumWarning = reason?.albumWarning && typeof reason.albumWarning === 'object' ? reason.albumWarning : null;
  const starterAlbum = reason?.starterAlbum && typeof reason.starterAlbum === 'object' ? reason.starterAlbum : null;
  const latestAlbum = reason?.latestAlbum && typeof reason.latestAlbum === 'object' ? reason.latestAlbum : null;
  const albumLabel = latestAlbum?.albumTitle || starterAlbum?.albumTitle || '';

  // ── Four user-facing states ───────────────────────────────────────────────
  // in_library: stage shows acquisition complete
  const IN_LIBRARY_STAGES = new Set(['album_acquired', 'catalog_complete']);
  if (IN_LIBRARY_STAGES.has(currentStage)) {
    return { key: 'in_library', label: 'In your library', tone: 'ok', detail: albumLabel };
  }

  // stuck: quota blocked, or search exhausted with no result
  const STUCK_STAGES = new Set(['manual_search_no_results', 'no_files_found', 'manual_search_failed']);
  if (suggestionStatus === 'quota_blocked' || albumWarning?.type === 'album_quota') {
    return { key: 'stuck', label: 'Stuck', tone: 'warn', detail: albumWarning?.message || 'Quota reached — will retry when quota resets.' };
  }
  if (STUCK_STAGES.has(currentStage) || lastManualSearchStatus === 'failed') {
    return { key: 'stuck', label: 'Stuck', tone: 'warn', detail: `${albumLabel ? albumLabel + ' · ' : ''}No files found. Check Lidarr.` };
  }

  // in_progress: handed off to Lidarr and being processed
  const IN_PROGRESS_STAGES = new Set([
    'queued', 'added', 'starter_album_added', 'starter_album_linked',
    'awaiting_belter', 'catalog_expanded', 'search_retry_queued',
    'monitor_repaired_search_queued', 'manual_grab_queued', 'monitor_repaired',
  ]);
  if (
    suggestionStatus === 'queued_for_lidarr'
    || suggestionStatus === 'added_to_lidarr'
    || IN_PROGRESS_STAGES.has(currentStage)
  ) {
    return { key: 'in_progress', label: 'In progress', tone: 'half-decent', detail: albumLabel };
  }

  // suggested: recommended, no action taken yet
  return { key: 'suggested', label: 'Suggested', tone: 'curatorr', detail: '' };
}

function buildLidarrStatusBundle(db, lidarrService, userPlexId, suggestedArtists = []) {
  const suggestions = Array.isArray(suggestedArtists) ? suggestedArtists : [];
  const dismissedArtistKeys = new Set(
    suggestions
      .filter((artist) => String(artist?.status || '').trim().toLowerCase() === 'dismissed')
      .map((artist) => normalizeName(artist?.artistName || ''))
      .filter(Boolean),
  );
  const progressItems = listLidarrArtistProgress(db, userPlexId, { limit: 12 });
  const progressMap = new Map(progressItems.map((item) => [normalizeName(item.artistName), item]));

  // Source-kind labels only — local DB read, no Lidarr API calls on page load.
  // The background service keeps lidarr_artist_progress up to date; live API
  // calls were removed because they blocked every page render with up to 3
  // sequential/parallel Lidarr round-trips (listArtists + getCommand + getAlbum).
  const requestHistory = listLidarrRequests(db, userPlexId, { statuses: ['queued', 'processing', 'completed', 'failed'], limit: 250 });
  const requestMap = new Map();
  requestHistory.forEach((request) => {
    const key = normalizeName(request.artistName);
    if (!key || requestMap.has(key)) return;
    requestMap.set(key, request);
  });

  const enrichedSuggestions = suggestions
    .filter((artist) => !dismissedArtistKeys.has(normalizeName(artist?.artistName || '')))
    .map((artist) => {
    const key = normalizeName(artist.artistName);
    const progress = progressMap.get(key) || null;
    const reason = artist?.reason && typeof artist.reason === 'object' ? artist.reason : {};
    // isInLidarr from local DB only — lidarrArtistId is set by the background
    // service once the artist is confirmed in Lidarr.
    const isInLidarr = Boolean(artist?.lidarrArtistId)
      || Boolean(progress?.lidarrArtistId)
      || Boolean(reason?.lidarrExisting);
    let derived = deriveLidarrStateLabel(artist, progress);
    if (isInLidarr && derived.key === 'suggested') {
      derived = { key: 'in_progress', label: 'In progress', tone: 'half-decent', detail: '' };
    }
    const sourceLabel = resolveLidarrSourceLabel(artist, derived.key) || resolveLidarrSourceFromRequest(requestMap.get(key));
    return {
      ...artist,
      isInLidarr,
      lidarrProgress: progress,
      reviewable: isProgressReviewable(progress, derived.key),
      lidarrStatusKey: derived.key,
      lidarrStatusLabel: derived.label,
      lidarrStatusTone: derived.tone,
      lidarrStatusDetail: appendLidarrSourceDetail(derived.detail, sourceLabel),
      lidarrStatusSourceLabel: sourceLabel,
    };
  });

  const IN_LIBRARY_GRACE_MS = 14 * 24 * 60 * 60 * 1000; // 14 days
  const now = Date.now();
  const actionableSuggestions = enrichedSuggestions.filter((artist) => {
    if (artist.lidarrStatusKey !== 'in_library') return true;
    // Keep in pipeline during grace period so the user can see acquisition completed.
    // After 14 days, drop it — no longer needs attention.
    const settledAt = Number(artist.lidarrProgress?.updatedAt || artist.lidarrProgress?.lastAlbumAddedAt || 0);
    return settledAt > 0 && (now - settledAt) < IN_LIBRARY_GRACE_MS;
  }).sort((a, b) => {
    const aScore = Number(a?.totalScore || 0);
    const bScore = Number(b?.totalScore || 0);
    return bScore - aScore
      || String(a?.artistName || '').localeCompare(String(b?.artistName || ''));
  });
  const activityMap = new Map();

  enrichedSuggestions.forEach((artist) => {
    if (!artist.isInLidarr && artist.lidarrStatusKey === 'suggested') return;
    const key = normalizeName(artist.artistName);
    if (!key) return;
    activityMap.set(key, {
      artistName: artist.artistName,
      label: artist.lidarrStatusLabel,
      tone: artist.lidarrStatusTone,
      detail: artist.lidarrStatusDetail,
      reviewable: Boolean(artist.reviewable),
      updatedAt: artist.lidarrProgress?.updatedAt || artist.reason?.manualActionAt || artist.lastEvaluatedAt || 0,
    });
  });

  progressItems.forEach((progress) => {
    const key = normalizeName(progress.artistName);
    if (!key || dismissedArtistKeys.has(key) || activityMap.has(key)) return;
    const derived = deriveLidarrStateLabel(null, progress);
    activityMap.set(key, {
      artistName: progress.artistName,
      label: derived.label,
      tone: derived.tone,
      detail: derived.detail,
      reviewable: isProgressReviewable(progress, derived.key),
      updatedAt: progress.updatedAt || 0,
    });
  });

  const items = [...activityMap.values()]
    .sort((a, b) => Number(b.updatedAt || 0) - Number(a.updatedAt || 0) || a.artistName.localeCompare(b.artistName))
    .slice(0, 8);

  const counts = items.reduce((acc, item) => {
    acc[item.label] = Number(acc[item.label] || 0) + 1;
    return acc;
  }, {});

  return {
    actionableSuggestions,
    allSuggestions: enrichedSuggestions,
    items,
    counts,
  };
}

function formatDiscoverAlbumStamp(timestamp) {
  const value = Number(timestamp || 0);
  if (!value) return '';
  try {
    return new Date(value).toISOString().slice(0, 10);
  } catch (_err) {
    return '';
  }
}

function normalizeDiscoverAlbumKey(artistName = '', albumTitle = '') {
  return `${normalizeName(artistName)}::${normalizeName(albumTitle)}`;
}

function resolveDiscoverAlbumImageUrl(album = {}) {
  const directUrl = String(
    album?.selectedAlbumImageUrl
    || album?.preferredAlbumImageUrl
    || album?.albumImageUrl
    || album?.imageUrl
    || ''
  ).trim();
  if (directUrl) return directUrl;
  const imagePath = String(album?.imagePath || '').trim();
  if (imagePath) return `/api/music/lidarr/image?path=${encodeURIComponent(imagePath)}`;
  const foreignAlbumId = String(
    album?.foreignAlbumId
    || album?.selectedForeignAlbumId
    || album?.releaseGroupMbid
    || ''
  ).trim();
  if (foreignAlbumId) return `/api/music/cover/release-group/${encodeURIComponent(foreignAlbumId)}`;
  return '';
}

function buildDiscoverRecentAlbumCarousels(db, userPlexId, { addedLimit = 16, requestedLimit = 0 } = {}) {
  const suggestedAlbumState = new Map(
    listSuggestedAlbums(db, userPlexId, { limit: 1000 }).map((album) => ([
      normalizeDiscoverAlbumKey(album.artistName, album.albumTitle),
      album,
    ])),
  );

  const requests = listLidarrRequests(db, userPlexId, {
    statuses: ['queued', 'processing', 'completed', 'failed'],
    limit: 250,
  })
    .slice()
    .sort((a, b) => Number(b.updatedAt || b.createdAt || 0) - Number(a.updatedAt || a.createdAt || 0));

  const items = requests.map((request) => {
    const detail = request?.detail && typeof request.detail === 'object' ? request.detail : {};
    const artistName = String(request?.artistName || '').trim();
    const albumTitle = String(
      request?.albumTitle
      || detail.selectedAlbumTitle
      || detail.starterAlbumTitle
      || detail.latestAlbumTitle
      || detail.preferredAlbumTitle
      || ''
    ).trim();
    if (!artistName || !albumTitle) return null;

    const suggestion = suggestedAlbumState.get(normalizeDiscoverAlbumKey(artistName, albumTitle)) || null;
    const albumMatch = resolveLibraryAlbumMatch(db, {
      artistName,
      albumTitle,
      alternateTitles: [
        detail.selectedAlbumTitle,
        detail.starterAlbumTitle,
        detail.latestAlbumTitle,
        detail.preferredAlbumTitle,
      ],
    });
    const inLibrary = detail.manualAvailabilityOverride === true || albumMatch.inLibrary === true;
    const requestStatus = String(request?.status || '').trim().toLowerCase();
    const monitoringConfirmed = detail.monitoredConfirmed === true || detail.alreadyMonitored === true;
    const statusKey = inLibrary
      ? 'available'
      : ((requestStatus === 'queued' || requestStatus === 'processing' || (requestStatus === 'completed' && (monitoringConfirmed || Number(request?.lidarrAlbumId || 0) > 0)))
        ? 'pending'
        : 'missing');
    const excluded = String(suggestion?.status || '').trim().toLowerCase() === 'dismissed';
    const sourceLabel = formatLidarrSourceLabel(detail.albumSource || detail.requestSource || request?.sourceKind || '');
    const stamp = formatDiscoverAlbumStamp(request?.updatedAt || request?.processedAt || request?.createdAt || 0);
    const metaParts = [artistName];
    metaParts.push((requestStatus === 'completed' && statusKey === 'available') ? `Added ${stamp || 'recently'}` : `Requested ${stamp || 'recently'}`);
    if (sourceLabel) metaParts.push(sourceLabel);

    return {
      key: `${request.id}:${normalizeDiscoverAlbumKey(artistName, albumTitle)}`,
      artistName,
      foreignArtistId: String(request?.foreignArtistId || '').trim(),
      albumTitle,
      albumId: Number(request?.lidarrAlbumId || detail.albumId || detail.lidarrAlbumId || 0) || 0,
      foreignAlbumId: String(detail.foreignAlbumId || detail.selectedForeignAlbumId || '').trim(),
      albumType: String(detail.albumType || suggestion?.albumType || '').trim(),
      releaseDate: String(detail.releaseDate || suggestion?.releaseDate || '').trim(),
      source: String(detail.source || detail.albumSource || '').trim(),
      image: resolveDiscoverAlbumImageUrl({
        selectedAlbumImageUrl: detail.selectedAlbumImageUrl,
        preferredAlbumImageUrl: detail.preferredAlbumImageUrl,
        albumImageUrl: detail.albumImageUrl,
        imageUrl: detail.imageUrl,
        imagePath: detail.imagePath,
        foreignAlbumId: detail.foreignAlbumId || detail.selectedForeignAlbumId,
      }),
      excluded,
      statusKey,
      requestable: statusKey === 'missing' && !excluded,
      statusLabel: statusKey === 'available' ? 'In library' : (statusKey === 'pending' ? 'Monitored in Lidarr' : 'Not in library'),
      meta: metaParts.join(' · '),
      createdAt: Number(request?.createdAt || 0),
      updatedAt: Number(request?.updatedAt || request?.createdAt || 0),
    };
  }).filter(Boolean);

  const unresolvedRequested = [];
  const seenRequested = new Set();
  for (const item of items) {
    if (!item || item.statusKey === 'available') continue;
    const key = normalizeDiscoverAlbumKey(item.artistName, item.albumTitle);
    if (seenRequested.has(key)) continue;
    seenRequested.add(key);
    unresolvedRequested.push(item);
  }
  const normalizedRequestedLimit = Number(requestedLimit);
  const recentRequested = Number.isFinite(normalizedRequestedLimit) && normalizedRequestedLimit > 0
    ? unresolvedRequested.slice(0, Math.max(1, Math.floor(normalizedRequestedLimit)))
    : unresolvedRequested;

  const seenAdded = new Set();
  const recentAdded = items
    .filter((item) => item.statusKey === 'available')
    .filter((item) => {
      const key = normalizeDiscoverAlbumKey(item.artistName, item.albumTitle);
      if (seenAdded.has(key)) return false;
      seenAdded.add(key);
      return true;
    })
    .slice(0, Math.max(1, Number(addedLimit) || 16));

  return { recentAdded, recentRequested };
}
