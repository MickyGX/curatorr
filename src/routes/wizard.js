// Setup wizards.
// Server wizard (admin, once): account → plex → libraries → tautulli → lidarr → done
// User wizard (every user on first login): genres-like → artists-like → genres-ignore → artists-ignore → create playlist

import {
  getUserPreferences, saveUserPreferences,
  getUserPlaylist, saveUserPlaylist,
  getPlaylistJob, savePlaylistJob, recordPlaylistSync,
  refreshMasterTracks, pruneStaleMasterTracks, remapPlaylistTracks, updateMasterTrackTagMetadata, getMasterTracks, getMasterTrackCount,
  getGenresFromMaster, getArtistsFromMaster, dedupeMasterArtistNames, getResolvedUserArtistFilters,
  listUserGeneratedPlaylists, saveUserGeneratedPlaylist,
  clearPlaylistState,
  PRESET_VALUES,
} from '../db.js';

// Plex path has 6 steps (includes Tautulli); Jellyfin/Emby have 5 (Tautulli skipped).
const SERVER_STEPS_PLEX = 6;
const SERVER_STEPS_OTHER = 5;
const USER_STEPS = 6;

function resolveServerSteps(config) {
  return String(config?.mediaServer?.type || 'plex').toLowerCase() === 'plex'
    ? SERVER_STEPS_PLEX
    : SERVER_STEPS_OTHER;
}

// Internal step numbers are always 1-6. For non-Plex servers, step 4 (Tautulli)
// is auto-skipped, so step 5 displays as "4" and step 6 displays as "5".
function resolveDisplayStep(config, internalStep) {
  if (String(config?.mediaServer?.type || 'plex').toLowerCase() === 'plex') return internalStep;
  return internalStep <= 3 ? internalStep : internalStep - 1;
}
const activePlaylistJobs = new Set();

function buildWizardArtistOptions(artists = []) {
  return (Array.isArray(artists) ? artists : []).map((artistName) => ({
    name: artistName,
    thumb: `/api/music/thumb/artist/${encodeURIComponent(artistName)}?v=wizard-artist-thumb-1`,
  }));
}

function resolveSavedArtistPrefs(req, db, loadConfig) {
  const userId = String(req.session?.user?.username || '').trim();
  const saved = userId ? getUserPreferences(db, userId) : {};
  const config = typeof loadConfig === 'function' ? loadConfig() : {};
  const { mustIncludeArtists: likedArtists, neverIncludeArtists: ignoredArtists } = getResolvedUserArtistFilters(db, config, userId);
  return {
    likedArtists,
    ignoredArtists,
    saved,
  };
}

function resolveWizardState(req, db, loadConfig) {
  const sessionState = req.session?.userWizard && typeof req.session.userWizard === 'object'
    ? req.session.userWizard
    : {};
  const { likedArtists, ignoredArtists, saved } = resolveSavedArtistPrefs(req, db, loadConfig);
  const mergeArtists = (sessionArtists, savedArtists) => {
    const merged = [
      ...(Array.isArray(savedArtists) ? savedArtists : []),
      ...(Array.isArray(sessionArtists) ? sessionArtists : []),
    ];
    return dedupeMasterArtistNames(merged);
  };
  return {
    likedGenres: Array.isArray(sessionState.likedGenres) ? sessionState.likedGenres : (saved.likedGenres || []),
    likedArtists: mergeArtists(sessionState.likedArtists, likedArtists),
    ignoredGenres: Array.isArray(sessionState.ignoredGenres) ? sessionState.ignoredGenres : (saved.ignoredGenres || []),
    ignoredArtists: mergeArtists(sessionState.ignoredArtists, ignoredArtists),
  };
}

function storeWizardState(req, db, loadConfig, patch = {}) {
  const nextState = { ...resolveWizardState(req, db, loadConfig), ...patch };
  req.session.userWizard = nextState;
  return nextState;
}

function getWizardFilterArtistSet(req, db, loadConfig) {
  const prefs = resolveSavedArtistPrefs(req, db, loadConfig);
  const mustInclude = Array.isArray(prefs?.likedArtists) ? prefs.likedArtists : [];
  const neverInclude = Array.isArray(prefs?.ignoredArtists) ? prefs.ignoredArtists : [];
  return new Set(
    dedupeMasterArtistNames([...mustInclude, ...neverInclude]).map((artist) => String(artist || '').trim().toLowerCase())
  );
}

function filterWizardArtists(req, db, loadConfig, artists = [], wizardState = {}) {
  const blocked = getWizardFilterArtistSet(req, db, loadConfig);
  (wizardState.likedArtists || []).forEach((artist) => blocked.add(String(artist || '').trim().toLowerCase()));
  (wizardState.ignoredArtists || []).forEach((artist) => blocked.add(String(artist || '').trim().toLowerCase()));
  return dedupeMasterArtistNames(artists).filter((artist) => !blocked.has(String(artist || '').trim().toLowerCase()));
}

async function resolveWizardMachineId(ctx, url, token, machineId = '') {
  const { buildAppApiUrl, buildPlexAuthHeaders, saveConfig, loadConfig } = ctx;
  let resolvedMachineId = String(machineId || '').trim();
  if (resolvedMachineId) return resolvedMachineId;
  const idUrl = buildAppApiUrl(url, '');
  const response = await fetch(idUrl.toString(), {
    headers: buildPlexAuthHeaders(token, { Accept: 'application/json' }),
  });
  if (!response.ok) return '';
  const json = await response.json();
  resolvedMachineId = json?.MediaContainer?.machineIdentifier || '';
  if (resolvedMachineId) {
    const latest = loadConfig();
    saveConfig({ ...latest, plex: { ...latest.plex, machineId: resolvedMachineId } });
  }
  return resolvedMachineId;
}

async function bootstrapPlexWizardSetup(ctx, req) {
  const {
    db,
    loadConfig,
    saveConfig,
    resolveUserPlexServerToken,
    fetchPlexMusicLibraries,
    pushLog,
    safeMessage,
  } = ctx;
  const config = loadConfig();
  const msType = String(config?.mediaServer?.type || 'plex').toLowerCase();
  if (msType !== 'plex') return false;

  const plexCfg = config?.plex || {};
  const plexUrl = String(plexCfg.url || plexCfg.localUrl || plexCfg.remoteUrl || '').trim();
  if (!plexUrl) return false;

  const sessionUser = req.session?.user || null;
  const sessionToken = String(req.session?.plexServerToken || '').trim();
  const plexToken = String(
    resolveUserPlexServerToken(config, sessionUser || '', sessionToken)
    || plexCfg.token
    || sessionToken
  ).trim();
  if (!plexToken) return false;

  let nextPlex = { ...plexCfg };
  let changed = false;

  if (String(sessionUser?.role || '').trim().toLowerCase() === 'admin' && plexToken !== String(nextPlex.token || '').trim()) {
    nextPlex.token = plexToken;
    changed = true;
  }

  const machineId = await resolveWizardMachineId(ctx, plexUrl, plexToken, nextPlex.machineId || '');
  if (machineId && machineId !== String(nextPlex.machineId || '').trim()) {
    nextPlex.machineId = machineId;
    changed = true;
  }

  const hasAvailableLibraries = Array.isArray(nextPlex.availableLibraries) && nextPlex.availableLibraries.length > 0;
  const hasSelectedLibraries = Array.isArray(nextPlex.libraries) && nextPlex.libraries.length > 0;

  if (!hasAvailableLibraries || !hasSelectedLibraries) {
    try {
      const libraries = await fetchPlexMusicLibraries(plexUrl, plexToken);
      if (libraries.length) {
        nextPlex.availableLibraries = libraries;
        changed = true;

        if (!hasSelectedLibraries) {
          nextPlex.libraries = libraries.map((lib) => String(lib.key || '')).filter(Boolean);
          changed = true;
          pushLog({
            level: 'info',
            app: 'wizard',
            action: 'plex.libraries.auto-selected',
            message: 'Auto-selected ' + nextPlex.libraries.length + ' Plex music librar' + (nextPlex.libraries.length === 1 ? 'y' : 'ies') + ' after first Plex login.',
          });
        }
      }
    } catch (err) {
      pushLog({
        level: 'warn',
        app: 'wizard',
        action: 'plex.libraries.bootstrap.error',
        message: 'Could not finish Plex library setup from the user wizard: ' + safeMessage(err),
      });
    }
  }

  if (changed) saveConfig({ ...config, plex: nextPlex });

  if (Array.isArray(nextPlex.libraries) && nextPlex.libraries.length > 0 && getMasterTrackCount(db) === 0) {
    await refreshMasterTrackCache(ctx).catch(() => {});
  }

  return changed;
}
async function buildWizardPlaylistPayload(ctx, userId, ignoredArtists = [], likedArtists = []) {
  const { db, pushLog } = ctx;
  let masterTracks = getMasterTracks(db);
  if (!masterTracks.length) {
    pushLog({ level: 'info', app: 'wizard', action: 'master.cache.wait', message: 'Master cache empty — building now before creating playlist' });
    await refreshMasterTrackCache(ctx);
    masterTracks = getMasterTracks(db);
  }

  pushLog({ level: 'info', app: 'wizard', action: 'playlist.build', message: `Building playlist from ${masterTracks.length} cached tracks` });

  const ignoredArtistSet = new Set((ignoredArtists || []).map((a) => String(a).toLowerCase()));
  const likedArtistSet = new Set((likedArtists || []).map((a) => String(a).toLowerCase()));
  const excludedArtistNames = new Set();

  const included = masterTracks.filter((track) => {
    const artist = String(track.artistName || '').toLowerCase();
    if (likedArtistSet.has(artist)) return true;
    if (ignoredArtistSet.has(artist)) {
      excludedArtistNames.add(String(track.artistName || ''));
      return false;
    }
    return true;
  });

  const ratingKeys = included.map((track) => track.ratingKey);
  pushLog({ level: 'info', app: 'wizard', action: 'playlist.tracks', message: `${ratingKeys.length} tracks included after exclusions` });

  return {
    ratingKeys,
    trackCount: ratingKeys.length,
    excludedArtists: [...excludedArtistNames].filter(Boolean).length,
    excludedTracks: Math.max(0, masterTracks.length - ratingKeys.length),
    playlistTitle: `${userId}'s Curatorred Playlist`,
  };
}

async function runWizardPlaylistJob(ctx, { user, sessionPlexToken = '', trigger = 'wizard' }) {
  const { db, loadConfig, pushLog, safeMessage, playlistService } = ctx;
  const userId = String(user?.username || '').trim();
  if (!userId || activePlaylistJobs.has(userId)) return;

  activePlaylistJobs.add(userId);
  try {
    const config = loadConfig();
    const { url, libraries: selectedKeys = [] } = config.plex || {};
    if (!url || !selectedKeys.length) {
      savePlaylistJob(db, userId, { status: 'failed', trigger, message: 'Plex is not configured for playlist creation.', errorMessage: 'Plex is not configured.', completedAt: Date.now() });
      return;
    }

    // ── Step 1: Crescive (smaller — build first) ───────────────────────────
    savePlaylistJob(db, userId, { status: 'building', trigger, message: 'Creating Crescive playlist…', startedAt: Date.now(), completedAt: null, errorMessage: '' });
    clearPlaylistState(db, userId, 'crescive');
    await playlistService.syncCrescive(userId);

    // ── Step 2: Curative (larger — replaces old curatorred playlist) ───────
    savePlaylistJob(db, userId, { status: 'building', trigger, message: 'Creating Curative playlist…', completedAt: null, errorMessage: '' });

    // If an existing curatorred playlist is in user_generated_playlists, reuse its Plex ID
    const existingCuratorred = listUserGeneratedPlaylists(db, userId, { activeOnly: false })
      .find((e) => e.playlistType === 'curatorred' || e.playlistKey === 'curatorred');
    if (existingCuratorred?.plexPlaylistId) {
      // Migrate: rename in Plex and convert record to curative
      try {
        const { url: plexUrl, token } = config.plex || {};
        const renameUrl = new URL(`${plexUrl.replace(/\/$/, '')}/playlists/${existingCuratorred.plexPlaylistId}`);
        renameUrl.searchParams.set('title', `${userId}'s Curative Playlist`);
        await fetch(renameUrl.toString(), {
          method: 'PUT',
          headers: buildPlexAuthHeaders(token, { Accept: 'application/json' }),
        });
      } catch { /* non-fatal — rename is cosmetic */ }
      saveUserGeneratedPlaylist(db, userId, {
        ...existingCuratorred,
        playlistType: 'curative',
        playlistKey: 'curative',
        playlistTitle: `${userId}'s Curative Playlist`,
        active: true,
        updatedAt: Date.now(),
      });
    }

    clearPlaylistState(db, userId, 'curative');
    await playlistService.syncCurative(userId);

    if (config.smartPlaylist?.enableCuratorr !== false) {
      savePlaylistJob(db, userId, { status: 'building', trigger, message: 'Creating Curatorr playlist…', completedAt: null, errorMessage: '' });
      await playlistService.syncCuratorr(userId);
    }

    const curativeRow = listUserGeneratedPlaylists(db, userId).find((e) => e.playlistKey === 'curative');
    savePlaylistJob(db, userId, {
      status: 'completed', trigger,
      message: config.smartPlaylist?.enableCuratorr !== false
        ? 'Curatorr, Crescive, and Curative playlists created.'
        : 'Crescive and Curative playlists created.',
      playlistId: curativeRow?.plexPlaylistId || '',
      playlistTitle: curativeRow?.playlistTitle || `${userId}'s Curative Playlist`,
      trackCount: curativeRow?.trackCount || 0,
      startedAt: getPlaylistJob(db, userId)?.started_at || Date.now(),
      completedAt: Date.now(),
      errorMessage: '',
    });
    pushLog({
      level: 'info',
      app: 'wizard',
      action: 'user.playlist.synced',
      message: config.smartPlaylist?.enableCuratorr !== false
        ? `Curatorr + Crescive + Curative playlists created for ${userId}`
        : `Crescive + Curative playlists created for ${userId}`,
    });
  } catch (err) {
    savePlaylistJob(db, userId, { status: 'failed', trigger, message: 'Playlist creation failed.', errorMessage: safeMessage(err), completedAt: Date.now() });
    pushLog({ level: 'error', app: 'wizard', action: 'user.playlist.error', message: safeMessage(err) });
  } finally {
    activePlaylistJobs.delete(userId);
  }
}

function queueWizardPlaylistJob(ctx, options) {
  setTimeout(() => {
    runWizardPlaylistJob(ctx, options).catch(() => {});
  }, 10);
}

// ── Master track cache refresh ────────────────────────────────────────────────
// Fetches all tracks from the configured media server and stores them in the
// master_tracks table. Delegates to the per-server adapter for data fetching.
// Returns count of tracks cached.

export async function refreshMasterTrackCache(ctx) {
  const { db, loadConfig, pushLog, safeMessage } = ctx;
  const config = loadConfig();

  const { getConfiguredAdapter, getConfiguredUrl, getConfiguredCredential, getConfiguredLibraryKeys } = await import('../services/media-servers/index.js');
  const adapter = getConfiguredAdapter(config);
  const url = getConfiguredUrl(config);
  const credential = getConfiguredCredential(config);
  const selectedKeys = getConfiguredLibraryKeys(config);

  if (!url || !credential || !selectedKeys.length) {
    throw new Error('Master track cache refresh requires a configured media server and selected music libraries.');
  }

  try {
    const refreshStartedAt = Date.now();
    let trackCount = 0;
    let moodCount = 0;
    const tracks = await adapter.getLibraryTracks(url, credential, selectedKeys, {
      onTracks: async (batch) => {
        refreshMasterTracks(db, batch);
        trackCount += batch.length;
        moodCount += batch.filter((t) => Array.isArray(t.moods) && t.moods.length > 0).length;
      },
      onTagMetadata: async (batch) => {
        updateMasterTrackTagMetadata(db, batch);
        moodCount += batch.filter((t) => Array.isArray(t.moods) && t.moods.length > 0).length;
      },
    });
    if (Array.isArray(tracks) && tracks.length) {
      refreshMasterTracks(db, tracks);
      trackCount = tracks.length;
      moodCount = tracks.filter((t) => Array.isArray(t.moods) && t.moods.length > 0).length;
    }
    const remaps = [];
    const staleCount = pruneStaleMasterTracks(db, selectedKeys, refreshStartedAt, {
      onPlaylistRemap: (result) => remaps.push(result),
    });
    // Rows orphaned by a library switch (for example a new server install) re-point to the
    // same recordings once their new library has loaded.
    remaps.push(remapPlaylistTracks(db));
    const remapped = remaps.reduce((sum, result) => sum + result.remapped, 0);
    const movedToMissing = remaps.reduce((sum, result) => sum + result.missing, 0);
    pushLog({ level: 'info', app: 'wizard', action: 'master.refresh', message: `Master track cache refreshed: ${trackCount} tracks, ${moodCount} with moods${staleCount ? `, ${staleCount} stale removed` : ''}${remapped ? `, ${remapped} playlist tracks re-matched` : ''}${movedToMissing ? `, ${movedToMissing} playlist tracks now missing` : ''}` });
    resyncRemappedCustomPlaylists(ctx, remaps.flatMap((result) => result.changed));
    return trackCount;
  } catch (err) {
    pushLog({ level: 'error', app: 'wizard', action: 'master.refresh.error', message: safeMessage(err) });
    throw err;
  }
}

function resyncRemappedCustomPlaylists(ctx, changed) {
  const { db, playlistService, pushLog, safeMessage } = ctx;
  if (!playlistService?.syncCustomPlaylist) return;
  const seen = new Set();
  const targets = (changed || []).filter((entry) => {
    const id = `${entry.userPlexId}\u0000${entry.playlistKey}`;
    if (entry.playlistType !== 'custom' || seen.has(id)) return false;
    seen.add(id);
    return true;
  });
  if (!targets.length) return;
  setImmediate(async () => {
    for (const { userPlexId, playlistKey } of targets) {
      const playlist = listUserGeneratedPlaylists(db, userPlexId, { activeOnly: true })
        .find((entry) => entry.playlistKey === playlistKey);
      if (!playlist) continue;
      await playlistService.syncCustomPlaylist(userPlexId, playlist).catch((err) => {
        pushLog({ level: 'warn', app: 'playlist', action: 'remap.sync.error', message: `Could not re-sync ${playlistKey} for ${userPlexId}: ${safeMessage(err)}` });
      });
    }
  });
}

// ── Tautulli webhook auto-configurator ────────────────────────────────────────
// Creates (or detects existing) Curatorr webhook notifier in Tautulli.
// Idempotent — will not create a duplicate if our webhook URL already exists.

const TAUTULLI_WEBHOOK_BODY = JSON.stringify({
  action: '{action}',
  session_key: '{session_key}',
  user: '{username}',
  user_id: '{user_id}',
  media_type: '{media_type}',
  rating_key: '{rating_key}',
  title: '{title}',
  parent_title: '{parent_title}',
  grandparent_title: '{grandparent_title}',
  original_title: '{original_title}',
  library_name: '{library_name}',
  section_id: '{section_id}',
  duration: '{duration}',
  progress_percent: '{progress_percent}',
  view_offset: '{view_offset}',
}, null, 2);

async function configureTautulliWebhook(tautulliUrl, apiKey, ctx, { req = null } = {}) {
  const { loadConfig, pushLog } = ctx;
  const config = loadConfig();
  if (!tautulliUrl || !apiKey) return { ok: false, reason: 'missing config' };
  // Same resolution Settings uses to display the URL, so a missing Curatorr URL
  // falls back to the host the admin is browsing from rather than localhost.
  const resolved = buildReachableWebhookUrl(ctx, config, req, 'webhook/tautulli', 'Tautulli');
  if (!resolved.ok) return { ok: false, reason: resolved.reason };
  const webhookUrl = resolved.url;
  const ownSecret = String(ctx.getWebhookSharedSecret?.(config) || '').trim();
  // Only a notifier that is clearly this instance's old registration is
  // replaced: one pointing at localhost, or one carrying this instance's key.
  // Another Curatorr sharing the same Tautulli keeps its notifier.
  const isStaleOwnHook = (hook) => {
    if (!normalizeWebhookPathname(hook).endsWith('/webhook/tautulli')) return false;
    const parsed = parseBaseUrl(hook);
    if (!parsed) return false;
    return isLoopbackHostname(parsed.hostname) || Boolean(ownSecret && parsed.searchParams.get('key') === ownSecret);
  };
  const api = `${tautulliUrl.replace(/\/$/, '')}/api/v2`;
  const triggers = ['on_play', 'on_stop', 'on_pause', 'on_resume', 'on_watched'];
  const fetchTautulliJson = async (params) => {
    const body = new URLSearchParams({
      apikey: apiKey,
      ...params,
    });
    const response = await fetch(api, {
      method: 'POST',
      headers: { Accept: 'application/json' },
      body,
    });
    if (!response.ok) throw new Error(`Tautulli returned HTTP ${response.status}`);
    return response.json();
  };

  // Check for existing notifier pointing to our URL
  const listJson = await fetchTautulliJson({ cmd: 'get_notifiers' });
  const notifiers = listJson?.response?.data || [];
  let reusableNotifierId = null;
  let staleNotifierId = null;

  for (const n of notifiers) {
    if (n.agent_name !== 'webhook') continue;
    // Fetch full config to check the URL
    const cfgJson = await fetchTautulliJson({
      cmd: 'get_notifier_config',
      notifier_id: String(n.id || ''),
    });
    const hook = cfgJson?.response?.data?.config?.hook || '';
    const friendlyName = String(n.friendly_name || '').trim();
    if (hook === webhookUrl) {
      pushLog({ level: 'info', app: 'wizard', action: 'tautulli.webhook.exists', message: `Tautulli webhook already configured (notifier ${n.id})` });
      return { ok: true, notifierId: n.id, created: false, alreadyConfigured: true };
    }
    // This instance's old registration is updated in place instead of adding
    // a duplicate.
    if (hook && staleNotifierId == null && isStaleOwnHook(hook)) staleNotifierId = n.id;
    if (!hook && reusableNotifierId == null && (!friendlyName || friendlyName === 'Curatorr')) reusableNotifierId = n.id;
  }
  if (staleNotifierId != null) reusableNotifierId = staleNotifierId;

  let notifierId = reusableNotifierId;
  if (!notifierId) {
    const addJson = await fetchTautulliJson({
      cmd: 'add_notifier_config',
      agent_id: '25',
    });
    if (addJson?.response?.result !== 'success') {
      throw new Error(addJson?.response?.message || 'Failed to add notifier');
    }
    notifierId = addJson?.response?.data?.notifier_id || null;
    if (!notifierId) {
      const refreshedListJson = await fetchTautulliJson({ cmd: 'get_notifiers' });
      const webhookNotifiers = (refreshedListJson?.response?.data || [])
        .filter((n) => n.agent_name === 'webhook')
        .sort((a, b) => Number(b.id || 0) - Number(a.id || 0));
      notifierId = webhookNotifiers[0]?.id || null;
    }
    if (!notifierId) throw new Error('Failed to determine Tautulli notifier id.');
  }

  const params = new URLSearchParams({
    apikey: apiKey,
    cmd: 'set_notifier_config',
    notifier_id: String(notifierId),
    agent_id: '25',
    friendly_name: 'Curatorr',
    webhook_hook: webhookUrl,
    webhook_method: 'POST',
  });
  for (const t of triggers) params.set(t, '1');
  for (const t of triggers) {
    params.set(`${t}_subject`, '');
    params.set(`${t}_body`, TAUTULLI_WEBHOOK_BODY);
  }

  const saveRes = await fetch(api, {
    method: 'POST',
    headers: { Accept: 'application/json' },
    body: params,
  });
  if (!saveRes.ok) throw new Error(`Tautulli returned HTTP ${saveRes.status}`);
  const saveJson = await saveRes.json();
  if (saveJson?.response?.result !== 'success') {
    throw new Error(saveJson?.response?.message || 'Failed to save notifier');
  }

  pushLog({
    level: 'info',
    app: 'wizard',
    action: reusableNotifierId ? 'tautulli.webhook.updated' : 'tautulli.webhook.created',
    message: `Tautulli webhook notifier ${reusableNotifierId ? 'updated' : 'created'} (id=${notifierId}) → ${webhookUrl}`,
  });
  return { ok: true, notifierId, created: !reusableNotifierId };
}

function isLoopbackHostname(hostname) {
  const value = String(hostname || '').trim().toLowerCase().replace(/^\[|\]$/g, '');
  return (
    value === 'localhost'
    || value === '::1'
    || value === '0.0.0.0'
    || value.startsWith('127.')
    || value === '::ffff:127.0.0.1'
  );
}

function parseBaseUrl(url) {
  try { return new URL(String(url || '')); } catch (_) { return null; }
}

function isLoopbackBaseUrl(url) {
  const parsed = parseBaseUrl(url);
  return Boolean(parsed && isLoopbackHostname(parsed.hostname));
}

function buildReachableWebhookUrl(ctx, config, req, webhookPath, serviceLabel = 'Plex') {
  const {
    buildAppApiUrl,
    buildConfiguredWebhookUrl,
    getWebhookSharedSecret,
    normalizeBaseUrl,
    resolvePublicBaseUrl,
  } = ctx;
  const configuredBase = normalizeBaseUrl(
    String(
      config?.tautulli?.curatorrUrl
      || config?.general?.remoteUrl
      || config?.general?.localUrl
        || ''
      ).trim()
  );
  if (configuredBase && !isLoopbackBaseUrl(configuredBase)) {
    return { ok: true, url: buildConfiguredWebhookUrl(config, webhookPath), derivedFromRequest: false };
  }
  const requestBase = normalizeBaseUrl(resolvePublicBaseUrl(req));
  if (!requestBase) return { ok: false, reason: 'Curatorr base URL is not configured.' };
  const parsed = parseBaseUrl(requestBase);
  if (!parsed || isLoopbackHostname(parsed.hostname)) {
    return {
      ok: false,
      reason: configuredBase
        ? `Curatorr local or remote URL points to localhost/127.0.0.1. Set a reachable LAN or remote URL before registering the ${serviceLabel} webhook.`
        : `Set a Curatorr local or remote URL, or open Curatorr via a reachable LAN address before registering the ${serviceLabel} webhook.`,
    };
  }
  const url = buildAppApiUrl(requestBase, webhookPath);
  const secret = String(getWebhookSharedSecret(config) || '').trim();
  if (secret) url.searchParams.set('key', secret);
  return { ok: true, url: url.toString(), derivedFromRequest: true };
}

function normalizePlexWebhookUrls(payload) {
  const items = Array.isArray(payload) ? payload : (Array.isArray(payload?.urls) ? payload.urls : []);
  return [...new Set(items.map((entry) => {
    if (typeof entry === 'string') return entry.trim();
    return String(entry?.url || '').trim();
  }).filter(Boolean))];
}

function normalizeWebhookPathname(url) {
  try {
    const pathname = String(new URL(String(url || '')).pathname || '').trim();
    if (!pathname) return '';
    return pathname.replace(/\/+$/, '') || '/';
  } catch (_err) {
    return '';
  }
}

function isManagedCuratorrPlexWebhookUrl(candidateUrl, targetUrl) {
  const candidatePath = normalizeWebhookPathname(candidateUrl);
  const targetPath = normalizeWebhookPathname(targetUrl);
  if (!candidatePath || !targetPath) return false;
  return candidatePath === targetPath
    || (candidatePath.endsWith('/webhook/plex') && targetPath.endsWith('/webhook/plex'));
}

async function enablePlexServerWebhooks(plexUrl, plexToken, ctx) {
  const { buildAppApiUrl, buildPlexAuthHeaders } = ctx;
  const prefsUrl = buildAppApiUrl(plexUrl, ':/prefs');
  prefsUrl.searchParams.set('WebHooksEnabled', '1');
  const response = await fetch(prefsUrl.toString(), {
    method: 'PUT',
    headers: buildPlexAuthHeaders(plexToken, { Accept: 'application/json' }),
  });
  if (!response.ok) throw new Error(`Plex returned HTTP ${response.status} while enabling webhooks`);
}

async function configurePlexWebhook(plexUrl, plexToken, ctx, req) {
  const { plexHeaders, buildPlexAuthHeaders, loadConfig, pushLog } = ctx;
  const config = loadConfig();
  const resolved = buildReachableWebhookUrl(ctx, config, req, 'webhook/plex');
  if (!plexUrl || !plexToken) return { ok: false, reason: 'missing config' };
  if (!resolved.ok) return resolved;

  const accountUrl = 'https://plex.tv/api/v2/user/webhooks';
  const headers = {
    ...plexHeaders(),
    ...buildPlexAuthHeaders(plexToken, {
      Accept: 'application/json',
      'Content-Type': 'application/json',
    }),
  };

  const listResponse = await fetch(accountUrl, { headers });
  if (!listResponse.ok) throw new Error(`Plex account API returned HTTP ${listResponse.status}`);
  const existingUrls = normalizePlexWebhookUrls(await listResponse.json());
  const hasWebhook = existingUrls.includes(resolved.url);
  const staleUrls = existingUrls.filter((url) => url !== resolved.url && isManagedCuratorrPlexWebhookUrl(url, resolved.url));
  const nextUrls = existingUrls.filter((url) => !staleUrls.includes(url));
  if (!nextUrls.includes(resolved.url)) nextUrls.push(resolved.url);

  if (staleUrls.length || !hasWebhook) {
    const saveResponse = await fetch(accountUrl, {
      method: 'POST',
      headers,
      body: JSON.stringify({ urls: nextUrls }),
    });
    if (!saveResponse.ok) throw new Error(`Plex account API returned HTTP ${saveResponse.status}`);
    await saveResponse.json();
  }

  await enablePlexServerWebhooks(plexUrl, plexToken, ctx);

  pushLog({
    level: 'info',
    app: 'wizard',
    action: staleUrls.length
      ? 'plex.webhook.pruned'
      : (hasWebhook ? 'plex.webhook.exists' : 'plex.webhook.created'),
    message: staleUrls.length
      ? `Plex webhook updated → ${resolved.url} (removed ${staleUrls.length} stale Curatorr webhook URL${staleUrls.length === 1 ? '' : 's'})`
      : `Plex webhook ${hasWebhook ? 'already configured' : 'registered'} → ${resolved.url}`,
  });
  return { ok: true, created: !hasWebhook, pruned: staleUrls.length, webhookUrl: resolved.url };
}

export function registerWizard(app, ctx) {
  const {
    requireAdmin,
    loadConfig, saveConfig,
    resolveLocalUsers, serializeLocalUsers,
    hashPassword, validateLocalPasswordStrength, setSessionUser,
    isSetupAdminUser,
    getActualRole,
    resolveUserPlexServerToken,
    fetchPlexMusicLibraries,
    buildAppApiUrl,
    buildPlexAuthHeaders,
    normalizeBaseUrl, safeMessage, pushLog,
    DEFAULT_SMART_PLAYLIST_SETTINGS,
    db,
  } = ctx;

  function consumeServerWizardNotice(req) {
    const notice = req.session?.serverWizardNotice || null;
    if (req.session) delete req.session.serverWizardNotice;
    return notice && typeof notice === 'object' ? notice : null;
  }

  function isSetupLocalAdminRequest(req) {
    const source = String(req.session?.user?.source || '').trim().toLowerCase();
    return source === 'local' && typeof isSetupAdminUser === 'function' && isSetupAdminUser(loadConfig(), req.session?.user);
  }

  // ── Server wizard access guard ────────────────────────────────────────────
  // The server wizard steps write admin accounts, media server credentials and
  // integration keys. Once setup is finished they are closed entirely; before
  // that, only the first step (creating the admin account) is open, and only
  // while no local account exists. Every later step needs the admin's session.
  // The personal wizard (/wizard/user*) does its own checks.

  app.use('/wizard', (req, res, next) => {
    if (req.path === '/user' || req.path.startsWith('/user/')) return next();
    const config = loadConfig();
    const isGet = req.method === 'GET' || req.method === 'HEAD';
    const isApiLike = !isGet && String(req.headers?.accept || '').includes('application/json')
      && !String(req.headers?.accept || '').includes('text/html');

    if (config.wizard?.completed) {
      if (isGet) return next(); // GET /wizard redirects to /overview itself
      if (isApiLike) return res.status(403).json({ error: 'Setup is already complete.' });
      return res.redirect(303, '/overview');
    }

    const hasLocalAccount = resolveLocalUsers(config).length > 0;
    if (!hasLocalAccount) {
      if (isGet || req.path === '/account') return next();
      return res.redirect(303, '/wizard');
    }

    if (!req.session?.user) {
      return res.redirect(303, `/login?next=${encodeURIComponent('/wizard')}`);
    }
    const role = typeof getActualRole === 'function'
      ? getActualRole(req)
      : String(req.session.user.role || '').trim().toLowerCase();
    if (role !== 'admin') {
      if (isApiLike) return res.status(403).json({ error: 'Admin access required.' });
      return res.status(403).send('Admin access required.');
    }
    if (req.path === '/account') return res.redirect(303, '/wizard');
    return next();
  });

  // ── Server wizard entry ───────────────────────────────────────────────────

  app.get('/wizard', (req, res) => {
    const config = loadConfig();
    if (config.wizard?.completed) return res.redirect('/overview');
    const hasAdminAccount = resolveLocalUsers(config).length > 0;
    const minimumStep = hasAdminAccount ? 2 : 1;
    const maximumStep = resolveServerSteps(config);
    const requestedStep = Math.round(Number(req.query?.step || minimumStep));
    const step = Number.isFinite(requestedStep)
      ? Math.max(minimumStep, Math.min(maximumStep, requestedStep))
      : minimumStep;
    const notice = consumeServerWizardNotice(req);
    return renderServerWizard(
      res,
      config,
      step,
      notice?.type === 'error' ? notice.message : null,
      notice?.type === 'info' ? notice.message : null,
    );
  });

  // ── Server Step 1: Create admin account ───────────────────────────────────

  app.post('/wizard/account', async (req, res) => {
    const config = loadConfig();
    const username = String(req.body?.username || '').trim();
    const email = String(req.body?.email || '').trim();
    const password = String(req.body?.password || '');
    const confirm = String(req.body?.confirmPassword || '');

    if (!username) return renderServerWizard(res, config, 1, 'Username is required.');
    if (!email || !email.includes('@')) return renderServerWizard(res, config, 1, 'A valid email is required.');
    const pwError = validateLocalPasswordStrength(password);
    if (pwError) return renderServerWizard(res, config, 1, pwError);
    if (password !== confirm) return renderServerWizard(res, config, 1, 'Passwords do not match.');

    const users = resolveLocalUsers(config);
    if (users.find((u) => u.username.toLowerCase() === username.toLowerCase())) {
      return renderServerWizard(res, config, 1, 'Username already taken.');
    }

    const crypto = await import('crypto');
    const salt = crypto.randomBytes(16).toString('hex');
    const passwordHash = hashPassword(password, salt);
    const newUser = {
      username, email, role: 'admin', passwordHash, salt,
      avatar: '', createdBy: 'setup', setupAccount: true,
      systemCreated: true, createdAt: new Date().toISOString(),
    };

    const updated = { ...config, users: serializeLocalUsers([...users, newUser]) };
    saveConfig(updated);
    setSessionUser(req, newUser, 'local');
    pushLog({ level: 'info', app: 'wizard', action: 'account.created', message: `Admin account created: ${username}` });
    return renderServerWizard(res, updated, 2, null);
  });

  // ── Server Step 2: Connect media server ──────────────────────────────────
  // Handles all three server types. The form POSTs here for new installs;
  // /wizard/plex is kept as a legacy alias for existing Plex-only installs.

  app.post('/wizard/media-server', async (req, res) => {
    const config = loadConfig();
    const { getAdapter } = await import('../services/media-servers/index.js');
    const type = String(req.body?.mediaServerType || 'plex').toLowerCase();
    if (!['plex', 'jellyfin', 'emby', 'navidrome'].includes(type)) {
      return renderServerWizard(res, config, 2, 'Select a media server type.');
    }

    // Persist media server type immediately so renderServerWizard can compute totalSteps
    const configWithType = { ...config, mediaServer: { ...config.mediaServer, type } };

    if (type === 'plex') {
      const url = normalizeBaseUrl(String(req.body?.plexUrl || '').trim());
      const token = String(req.body?.plexToken || '').trim() || String(config.plex?.token || '').trim();
      if (!url) return renderServerWizard(res, configWithType, 2, 'Plex server URL is required.');

      if (!token) {
        return renderServerWizard(res, configWithType, 2, 'Enter a Plex token or use Fetch from Plex to sign in and save it automatically.');
      }

      let libraries = [];
      try {
        libraries = await fetchPlexMusicLibraries(url, token);
      } catch (err) {
        return renderServerWizard(res, configWithType, 2, `Could not connect to Plex: ${safeMessage(err)}`);
      }
      if (!libraries.length) {
        return renderServerWizard(res, configWithType, 2, 'No music libraries found. Add a music library in Plex first.');
      }

      let machineId = '';
      try {
        const idUrl = buildAppApiUrl(url, '');
        const r = await fetch(idUrl.toString(), { headers: buildPlexAuthHeaders(token, { Accept: 'application/json' }) });
        if (r.ok) machineId = (await r.json())?.MediaContainer?.machineIdentifier || '';
      } catch (_) { /* non-fatal */ }

      const updated = { ...configWithType, plex: { ...config.plex, url, token, machineId, availableLibraries: libraries } };
      saveConfig(updated);
      pushLog({ level: 'info', app: 'wizard', action: 'plex.connected', message: `Plex connected: ${url}` });

      configurePlexWebhook(url, token, ctx, req)
        .then((result) => {
          if (!result?.ok) pushLog({ level: 'warn', app: 'wizard', action: 'plex.webhook.auto-register', message: `Plex webhook auto-registration skipped: ${result?.reason || 'unknown'}` });
        })
        .catch((err) => pushLog({ level: 'warn', app: 'wizard', action: 'plex.webhook.auto-register', message: `Plex webhook auto-registration failed: ${safeMessage(err)}` }));

      return renderServerWizard(res, updated, 3, null);
    }

    // Jellyfin or Emby ──────────────────────────────────────────────────────
    const url = normalizeBaseUrl(String(req.body?.serverUrl || '').trim());
    const username = String(req.body?.serverUsername || '').trim();
    const password = String(req.body?.serverPassword || '');
    if (!url) return renderServerWizard(res, configWithType, 2, 'Server URL is required.');
    if (!username || !password) return renderServerWizard(res, configWithType, 2, 'Username and password are required.');

    const adapter = getAdapter(type);
    let authResult;
    try {
      authResult = await adapter.authenticate(url, username, password);
    } catch (err) {
      return renderServerWizard(res, configWithType, 2, `Could not authenticate with ${type === 'navidrome' ? 'Navidrome' : (type === 'jellyfin' ? 'Jellyfin' : 'Emby')}: ${safeMessage(err)}`);
    }

    if (type === 'navidrome' && !authResult.isAdmin) return renderServerWizard(res, configWithType, 2, 'A Navidrome administrator account is required for setup.');
    const { token: sessionToken, userId } = authResult;

    // Exchange the short-lived session token for a permanent admin API key.
    // This ensures admin endpoints (e.g. /Plugins) keep working after the session expires.
    let apiKey = sessionToken;
    try {
      const permanentKey = await adapter.createApiKey(url, sessionToken);
      if (permanentKey) apiKey = permanentKey;
    } catch { /* non-fatal — fall back to session token */ }

    let serverInfo = { serverName: '', serverId: '' };
    try { serverInfo = await adapter.verifyConnection(url, apiKey); } catch (_) { /* non-fatal */ }

    let libraries = [];
    try {
      libraries = await adapter.getLibraries(url, apiKey);
    } catch (err) {
      return renderServerWizard(res, configWithType, 2, `Could not fetch libraries from ${type === 'navidrome' ? 'Navidrome' : (type === 'jellyfin' ? 'Jellyfin' : 'Emby')}: ${safeMessage(err)}`);
    }
    if (!libraries.length) {
      return renderServerWizard(res, configWithType, 2, 'No music libraries found. Add a music library first.');
    }

    const serverCfg = { url, apiKey, apiKeySet: true, userId, serverName: serverInfo.serverName, serverId: serverInfo.serverId, availableLibraries: libraries };
    const updated = { ...configWithType, [type]: serverCfg };
    saveConfig(updated);
    pushLog({ level: 'info', app: 'wizard', action: `${type}.connected`, message: `${type} connected: ${url}` });

    // Auto-register webhook (non-blocking — failure is soft, manual fallback shown in UI)
    const { buildConfiguredWebhookUrl } = ctx;
    const webhookUrl = buildConfiguredWebhookUrl(updated, `webhook/${type}`);
    if (webhookUrl) {
      adapter.registerWebhook(url, apiKey, webhookUrl)
        .then((result) => {
          pushLog({ level: result.ok ? 'info' : 'warn', app: 'wizard', action: `${type}.webhook.auto-register`, message: result.ok ? `${type} webhook registered → ${webhookUrl}` : `${type} webhook auto-registration failed (manual): ${result.reason}` });
        })
        .catch((err) => pushLog({ level: 'warn', app: 'wizard', action: `${type}.webhook.auto-register`, message: `${type} webhook auto-registration failed: ${safeMessage(err)}` }));
    }

    return renderServerWizard(res, updated, 3, null);
  });

  app.post('/wizard/plex/fetch-token', (req, res) => {
    const config = loadConfig();
    const url = normalizeBaseUrl(String(req.body?.plexUrl || '').trim());
    if (!url) return renderServerWizard(res, { ...config, mediaServer: { ...config.mediaServer, type: 'plex' } }, 2, 'Plex server URL is required.');

    const currentUrl = normalizeBaseUrl(String(config?.plex?.url || '').trim());
    const urlChanged = url !== currentUrl;
    const updated = {
      ...config,
      mediaServer: { ...config.mediaServer, type: 'plex' },
      plex: {
        ...config.plex,
        url,
        ...(urlChanged ? {
          token: '',
          machineId: '',
          libraries: [],
          availableLibraries: [],
        } : {}),
      },
    };
    saveConfig(updated);
    pushLog({ level: 'info', app: 'wizard', action: 'plex.token-fetch.start', message: `Starting Plex owner login to fetch a server token for ${url}` });
    return res.redirect(`/auth/plex?purpose=wizard-server-token&next=${encodeURIComponent('/wizard?step=3')}`);
  });

  // Note: /wizard/plex is removed — wizard.ejs Step 2 now POSTs to /wizard/media-server.

  // ── Server Step 3: Select libraries ───────────────────────────────────────

  app.post('/wizard/libraries', (req, res) => {
    const config = loadConfig();
    const type = String(config?.mediaServer?.type || 'plex').toLowerCase();
    const selected = parseCheckboxArray(req.body?.libraries);
    if (!selected.length) return renderServerWizard(res, config, 3, 'Select at least one music library.');

    const serverCfg = config[type] || config.plex || {};
    const validKeys = new Set((serverCfg.availableLibraries || []).map((l) => l.key));
    const valid = selected.filter((k) => validKeys.has(String(k)));
    if (!valid.length) return renderServerWizard(res, config, 3, 'Invalid library selection.');

    // For non-Plex, auto-skip Tautulli step (step 4) and go directly to Lidarr (step 5)
    const nextStep = type === 'plex' ? 4 : 5;
    const updated = { ...config, [type]: { ...serverCfg, libraries: valid } };
    saveConfig(updated);
    if (type === 'plex') {
      const plexUrl = normalizeBaseUrl(String(updated?.plex?.url || '').trim());
      const plexToken = String(updated?.plex?.token || '').trim();
      if (plexUrl && plexToken) {
        configurePlexWebhook(plexUrl, plexToken, ctx, req)
          .then((result) => {
            if (!result?.ok) pushLog({ level: 'warn', app: 'wizard', action: 'plex.webhook.auto-register', message: `Plex webhook auto-registration skipped: ${result?.reason || 'unknown'}` });
          })
          .catch((err) => pushLog({ level: 'warn', app: 'wizard', action: 'plex.webhook.auto-register', message: `Plex webhook auto-registration failed: ${safeMessage(err)}` }));
      }
    }
    return renderServerWizard(res, updated, nextStep, null);
  });

  // ── Server Step 4: Tautulli (optional) ───────────────────────────────────

  app.post('/wizard/tautulli', async (req, res) => {
    const config = loadConfig();
    if (req.body?.skip === '1') {
      saveConfig({ ...config, tautulli: { url: '', apiKey: '' } });
      return renderServerWizard(res, loadConfig(), 5, null);
    }

    const url = normalizeBaseUrl(String(req.body?.tautulliUrl || '').trim());
    const apiKey = String(req.body?.tautulliApiKey || '').trim();
    const curatorrUrl = normalizeBaseUrl(String(req.body?.curatorrUrl || '').trim());
    if (!url || !apiKey) return renderServerWizard(res, config, 4, 'URL and API key required (or click Skip).');

    try {
      const u = new URL(`${url}/api/v2`);
      u.searchParams.set('apikey', apiKey);
      u.searchParams.set('cmd', 'get_server_info');
      const r = await fetch(u.toString(), { headers: { Accept: 'application/json' } });
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      const json = await r.json();
      if (json?.response?.result !== 'success') throw new Error(json?.response?.message || 'Bad response');
    } catch (err) {
      return renderServerWizard(res, config, 4, `Could not connect to Tautulli: ${safeMessage(err)}`);
    }

    const tautulliCfg = { url, apiKey };
    if (curatorrUrl) tautulliCfg.curatorrUrl = curatorrUrl;
    const updated = { ...config, tautulli: tautulliCfg };
    saveConfig(updated);
    pushLog({ level: 'info', app: 'wizard', action: 'tautulli.connected', message: `Tautulli connected: ${url}` });

    // Auto-configure Tautulli webhook if curatorrUrl provided (non-blocking — failure is soft)
    if (curatorrUrl) configureTautulliWebhook(url, apiKey, ctx, { req }).catch(() => {});

    return renderServerWizard(res, updated, 5, null);
  });

  // ── Server Step 5: Lidarr → build master cache → complete ────────────────

  app.post('/wizard/lidarr', async (req, res) => {
    const config = loadConfig();

    if (req.body?.skip !== '1') {
      const url = normalizeBaseUrl(String(req.body?.lidarrUrl || '').trim());
      const apiKey = String(req.body?.lidarrApiKey || '').trim();
      if (!url || !apiKey) return renderServerWizard(res, config, 5, 'URL and API key required (or click Skip).');

      try {
        const r = await fetch(new URL(`${url}/api/v1/system/status`).toString(), {
          headers: { Accept: 'application/json', 'X-Api-Key': apiKey },
        });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
      } catch (err) {
        return renderServerWizard(res, config, 5, `Could not connect to Lidarr: ${safeMessage(err)}`);
      }

      saveConfig({ ...loadConfig(), lidarr: { url, apiKey } });
      pushLog({ level: 'info', app: 'wizard', action: 'lidarr.connected', message: `Lidarr connected: ${url}` });
    } else {
      saveConfig({ ...config, lidarr: { url: '', apiKey: '' } });
    }

    // Mark server wizard complete
    saveConfig({ ...loadConfig(), wizard: { completed: true, completedAt: new Date().toISOString() } });

    // Start the normal scheduler now that setup is complete. Without this,
    // fresh installs do not schedule jobs until the app is restarted.
    ctx.jobService?.startAll({
      runImmediately: false,
    });

    // Build master track cache (background — non-blocking response)
    if (ctx.jobService) {
      ctx.jobService.runJob('masterTrackRefresh').catch(() => {});
    } else {
      refreshMasterTrackCache(ctx).catch(() => {});
    }

    pushLog({ level: 'info', app: 'wizard', action: 'server.complete', message: 'Server wizard completed — building master track cache' });
    return renderServerWizard(res, loadConfig(), 6, null);
  });

  // ── Back navigation (server wizard) ──────────────────────────────────────

  app.post('/wizard/back', (req, res) => {
    const config = loadConfig();
    const minimumStep = resolveLocalUsers(config).length > 0 ? 2 : 1;
    const step = Math.max(minimumStep, Number(req.body?.step || minimumStep) - 1);
    return renderServerWizard(res, config, step, null);
  });

  // ═══════════════════════════════════════════════════════════════════════════
  // USER WIZARD
  // ═══════════════════════════════════════════════════════════════════════════

  app.get('/wizard/user', async (req, res) => {
    if (!req.session?.user) return res.redirect('/login');
    if (isSetupLocalAdminRequest(req)) return res.redirect('/overview');
    const config = loadConfig();
    if (!config.wizard?.completed) return res.redirect('/wizard');
    req.session.userWizard = resolveWizardState(req, db, loadConfig);
    if (getMasterTrackCount(db) === 0) {
      await bootstrapPlexWizardSetup(ctx, req).catch(() => {});
    }
    let genres = getGenresFromMaster(db);
    if (!genres.length && getMasterTrackCount(db) === 0) {
      await refreshMasterTrackCache(ctx).catch(() => {});
      genres = getGenresFromMaster(db);
    }
    return renderUserWizard(res, req, 1, null, { genres });
  });

  // Step 1: Genres you like
  app.post('/wizard/user/genres-like', (req, res) => {
    if (!req.session?.user) return res.redirect('/login');
    if (isSetupLocalAdminRequest(req)) return res.redirect('/overview');
    const selected = parseCheckboxArray(req.body?.genres);
    const wizardState = storeWizardState(req, db, loadConfig, { likedGenres: selected });
    const artists = filterWizardArtists(req, db, loadConfig, getArtistsFromMaster(db, selected), wizardState);
    return renderUserWizard(res, req, 2, null, { artistOptions: buildWizardArtistOptions(artists), likedGenres: selected });
  });

  // Step 2: Artists you like (from liked genres)
  app.post('/wizard/user/artists-like', (req, res) => {
    if (!req.session?.user) return res.redirect('/login');
    if (isSetupLocalAdminRequest(req)) return res.redirect('/overview');
    const selected = parseCheckboxArray(req.body?.artists);
    const wizardState = storeWizardState(req, db, loadConfig, { likedArtists: selected });
    const likedGenres = wizardState.likedGenres || [];
    // All genres for ignore step (excluding already-liked)
    const allGenres = getGenresFromMaster(db).filter((g) => !likedGenres.includes(g));
    return renderUserWizard(res, req, 3, null, { genres: allGenres });
  });

  // Step 3: Genres to ignore
  app.post('/wizard/user/genres-ignore', (req, res) => {
    if (!req.session?.user) return res.redirect('/login');
    if (isSetupLocalAdminRequest(req)) return res.redirect('/overview');
    const selected = parseCheckboxArray(req.body?.genres);
    const wizardState = storeWizardState(req, db, loadConfig, { ignoredGenres: selected });
    const artists = filterWizardArtists(req, db, loadConfig, getArtistsFromMaster(db, selected), wizardState);
    return renderUserWizard(res, req, 4, null, { artistOptions: buildWizardArtistOptions(artists) });
  });

  // Step 4: Artists to ignore (from ignored genres, not already liked)
  app.post('/wizard/user/artists-ignore', (req, res) => {
    if (!req.session?.user) return res.redirect('/login');
    if (isSetupLocalAdminRequest(req)) return res.redirect('/overview');
    const selected = parseCheckboxArray(req.body?.artists);
    storeWizardState(req, db, loadConfig, { ignoredArtists: selected });
    return renderUserWizard(res, req, 5, null, {});
  });

  // Step 5: Curation preset
  app.post('/wizard/user/preset', (req, res) => {
    if (!req.session?.user) return res.redirect('/login');
    if (isSetupLocalAdminRequest(req)) return res.redirect('/overview');
    const userId = req.session.user.username;
    const preset = String(req.body?.preset || '').trim();
    if (PRESET_VALUES[preset]) {
      const prefs = getUserPreferences(db, userId);
      saveUserPreferences(db, userId, { ...prefs, smartConfig: { preset } });
      pushLog({ level: 'info', app: 'wizard', action: 'preset.selected', message: `Smart playlist preset "${preset}" set for ${userId}` });
    }
    const masterCount = getMasterTrackCount(db);
    return renderUserWizard(res, req, 6, null, { masterCount });
  });

  // Step 6: Create playlist
  app.post('/wizard/user/create-playlist', async (req, res) => {
    if (!req.session?.user) return res.redirect('/login');
    if (isSetupLocalAdminRequest(req)) return res.redirect('/overview');
    const user = req.session.user;
    const userId = user.username;
    const w = req.session.userWizard || {};

    const likedGenres = w.likedGenres || [];
    const likedArtists = w.likedArtists || [];
    const ignoredGenres = w.ignoredGenres || [];
    const ignoredArtists = w.ignoredArtists || [];

    // ignoredGenres is only used to build the artist exclusion list — not stored as a filter
    saveUserPreferences(db, userId, { likedGenres, ignoredGenres: [], likedArtists, ignoredArtists, userWizardCompleted: true });

    const existingPlaylist = getUserPlaylist(db, userId);
    savePlaylistJob(db, userId, {
      status: 'queued',
      trigger: 'wizard',
      message: existingPlaylist?.playlist_id ? 'Wizard preferences saved. Playlist rebuild queued.' : 'Wizard preferences saved. Playlist creation queued.',
      playlistId: existingPlaylist?.playlist_id || '',
      playlistTitle: existingPlaylist?.playlist_title || `${user.username}'s Curatorred Playlist`,
      trackCount: 0,
      errorMessage: '',
      startedAt: Date.now(),
      completedAt: null,
    });
    queueWizardPlaylistJob(ctx, {
      user,
      sessionPlexToken: req.session?.plexServerToken || '',
      trigger: 'wizard',
    });

    delete req.session.userWizard;
    pushLog({ level: 'info', app: 'wizard', action: 'user.complete', message: `User wizard completed by ${userId}` });
    return res.redirect('/playlists?wizardJob=queued');
  });

  // User wizard back
  app.post('/wizard/user/back', (req, res) => {
    if (!req.session?.user) return res.redirect('/login');
    if (isSetupLocalAdminRequest(req)) return res.redirect('/overview');
    const step = Math.max(1, Number(req.body?.step || 1) - 1);
    const w = storeWizardState(req, db, loadConfig);
    const extra = {};
    if (step === 1) extra.genres = getGenresFromMaster(db);
    if (step === 2) extra.artistOptions = buildWizardArtistOptions(filterWizardArtists(req, db, loadConfig, getArtistsFromMaster(db, w.likedGenres || []), w));
    if (step === 3) extra.genres = getGenresFromMaster(db).filter((g) => !(w.likedGenres || []).includes(g));
    if (step === 4) extra.artistOptions = buildWizardArtistOptions(filterWizardArtists(req, db, loadConfig, getArtistsFromMaster(db, w.ignoredGenres || []), w));
    return renderUserWizard(res, req, step, null, extra);
  });

  // ── Misc wizard APIs ──────────────────────────────────────────────────────

  app.post('/api/wizard/test-plex', requireAdmin, async (req, res) => {
    const url = normalizeBaseUrl(String(req.body?.url || '').trim());
    const token = String(req.body?.token || '').trim();
    if (!url || !token) return res.status(400).json({ error: 'URL and token required.' });
    try {
      const libs = await fetchPlexMusicLibraries(url, token);
      return res.json({ ok: true, musicLibraries: libs });
    } catch (err) {
      return res.status(400).json({ error: safeMessage(err) });
    }
  });

  // Auto-configure Plex webhook (admin, callable from settings)
  app.post('/api/wizard/configure-plex-webhook', requireAdmin, async (req, res) => {
    const config = loadConfig();
    const plexUrl = normalizeBaseUrl(String(config.plex?.url || config.plex?.localUrl || config.plex?.remoteUrl || '').trim());
    const plexToken = String(config.plex?.token || '').trim();
    if (!plexUrl || !plexToken) return res.status(400).json({ error: 'Plex is not configured.' });
    try {
      const result = await configurePlexWebhook(plexUrl, plexToken, ctx, req);
      if (!result.ok) return res.status(400).json(result);
      return res.json(result);
    } catch (err) {
      return res.status(500).json({ error: safeMessage(err) });
    }
  });

  // Debug: return raw Jellyfin/Emby webhook plugin config (admin only)
  app.get('/api/wizard/debug-webhook-plugin', requireAdmin, async (req, res) => {
    const config = loadConfig();
    const type = String(config?.mediaServer?.type || 'plex').toLowerCase();
    if (type === 'plex') return res.status(400).json({ error: 'Only available for Jellyfin/Emby.' });
    const serverCfg = config[type] || {};
    const { url, apiKey } = serverCfg;
    if (!url || !apiKey) return res.status(400).json({ error: `${type} is not configured.` });
    try {
      const { getAdapter } = await import('../services/media-servers/index.js');
      const adapter = getAdapter(type);
      const debug = await adapter.debugWebhookPlugin(url, apiKey);
      return res.json(debug);
    } catch (err) {
      return res.status(500).json({ error: safeMessage(err) });
    }
  });

  // Auto-configure media server webhook for Jellyfin or Emby (admin, callable from settings)
  app.post('/api/wizard/configure-media-server-webhook', requireAdmin, async (req, res) => {
    const config = loadConfig();
    const type = String(config?.mediaServer?.type || 'plex').toLowerCase();
    if (type === 'plex') return res.status(400).json({ error: 'Use /api/wizard/configure-plex-webhook for Plex.' });
    const serverCfg = config[type] || {};
    const { url, apiKey } = serverCfg;
    if (!url || !apiKey) return res.status(400).json({ error: `${type} is not configured.` });
    try {
      const { getAdapter } = await import('../services/media-servers/index.js');
      const adapter = getAdapter(type);
      const { buildConfiguredWebhookUrl } = ctx;
      const webhookUrl = buildConfiguredWebhookUrl(config, `webhook/${type}`);
      if (!webhookUrl) return res.status(400).json({ error: 'Curatorr URL is not configured. Set a local or remote URL in General settings.' });
      const result = await adapter.registerWebhook(url, apiKey, webhookUrl);
      return res.json(result);
    } catch (err) {
      return res.status(500).json({ error: safeMessage(err) });
    }
  });

  // Auto-configure Tautulli webhook (admin, callable from settings)
  app.post('/api/wizard/configure-tautulli-webhook', requireAdmin, async (req, res) => {
    const config = loadConfig();
    const { url, apiKey } = config.tautulli || {};
    if (!url || !apiKey) return res.status(400).json({ error: 'Tautulli not configured.' });
    try {
      const result = await configureTautulliWebhook(url, apiKey, ctx, { req });
      if (!result.ok) return res.status(400).json(result);
      return res.json(result);
    } catch (err) {
      return res.status(500).json({ error: safeMessage(err) });
    }
  });

  // Manual master cache refresh (admin)
  app.post('/api/wizard/refresh-master', requireAdmin, async (req, res) => {
    try {
      const count = await refreshMasterTrackCache(ctx);
      return res.json({ ok: true, count });
    } catch (err) {
      return res.status(500).json({ error: safeMessage(err) });
    }
  });

  // Rebuild user playlist from master cache (re-adds tracks using correct URI format)
  app.post('/api/wizard/rebuild-playlist', async (req, res) => {
    if (!req.session?.user) return res.status(401).json({ error: 'Auth required.' });
    if (isSetupLocalAdminRequest(req)) return res.status(403).json({ error: 'The setup admin account cannot build personal music data.' });
    const userId = req.session.user.username;
    const playlistRow = getUserPlaylist(db, userId);
    if (!playlistRow?.playlist_id) return res.status(400).json({ error: 'No playlist found — complete the user wizard first.' });

    savePlaylistJob(db, userId, {
      status: 'queued',
      trigger: 'manual',
      message: 'Playlist rebuild queued.',
      playlistId: playlistRow.playlist_id,
      playlistTitle: playlistRow.playlist_title,
      trackCount: 0,
      errorMessage: '',
      startedAt: Date.now(),
      completedAt: null,
    });
    queueWizardPlaylistJob(ctx, {
      user: req.session.user,
      sessionPlexToken: req.session?.plexServerToken || '',
      trigger: 'manual',
    });
    return res.json({ ok: true, queued: true });
  });
}

// ─── Helpers ──────────────────────────────────────────────────────────────────

function parseCheckboxArray(val) {
  if (!val) return [];
  return (Array.isArray(val) ? val : [val]).map((v) => String(v).trim()).filter(Boolean);
}

function sanitizeWizardConfig(config) {
  return {
    mediaServer: { type: String(config?.mediaServer?.type || 'plex') },
    plex: {
      url: config.plex?.url || '',
      tokenSet: Boolean(config.plex?.token),
      libraries: config.plex?.libraries || [],
      availableLibraries: config.plex?.availableLibraries || [],
    },
    jellyfin: {
      url: config.jellyfin?.url || '',
      apiKeySet: Boolean(config.jellyfin?.apiKey),
      libraries: config.jellyfin?.libraries || [],
      availableLibraries: config.jellyfin?.availableLibraries || [],
    },
    navidrome: { url: config.navidrome?.url || '', apiKeySet: Boolean(config.navidrome?.apiKey), libraries: config.navidrome?.libraries || [], availableLibraries: config.navidrome?.availableLibraries || [] },
    emby: {
      url: config.emby?.url || '',
      apiKeySet: Boolean(config.emby?.apiKey),
      libraries: config.emby?.libraries || [],
      availableLibraries: config.emby?.availableLibraries || [],
    },
    tautulli: { url: config.tautulli?.url || '', apiKeySet: Boolean(config.tautulli?.apiKey) },
    lidarr: { url: config.lidarr?.url || '', apiKeySet: Boolean(config.lidarr?.apiKey) },
  };
}

function renderServerWizard(res, config, step, error, info = null) {
  return res.render('wizard', {
    title: 'Curatorr Setup',
    wizardType: 'server',
    step,
    displayStep: resolveDisplayStep(config, step),
    totalSteps: resolveServerSteps(config),
    config: sanitizeWizardConfig(config),
    error,
    info,
    extraCss: ['/styles-layout.css', '/styles-curatorr.css'],
  });
}

function renderUserWizard(res, req, step, error, extra) {
  return res.render('wizard-user', {
    title: 'Personalise Curatorr',
    wizardType: 'user',
    step,
    totalSteps: USER_STEPS,
    user: req.session?.user || {},
    wizardState: req.session?.userWizard || {},
    error,
    extra: extra || {},
    extraCss: ['/styles-layout.css', '/styles-curatorr.css', '/styles-settings.css'],
  });
}
