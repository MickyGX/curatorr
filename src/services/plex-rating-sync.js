// Plex Rating Sync: reads each listener's own track ratings from Plex so playlists
// can filter on them (issue #204).
//
// Plex keeps ratings per account, and the library sync runs with the admin token,
// so it only ever sees the admin's ratings. Curatorr keeps a Plex server token for
// every user who has signed in with Plex (config.plex.userServerTokens, keyed by
// username, email and plex.tv ID), so this job reads ratings with each user's own
// token and stores them against the Plex account name, which is what play history
// uses as user_plex_id (webhook Account.title, /accounts name).
//
// Ratings are Plex userRating values, 0-10 (stars x 2). Plexamp's like/dislike are
// stored as ratings too. Each run replaces a user's stored ratings, so a rating
// removed in Plex becomes unrated here. Ratings changed between runs arrive
// through the media.rate webhook.

import { replaceUserTrackRatings } from '../db.js';

const PAGE_SIZE = 1000;
const MAX_PAGES = 200;
const REQUEST_TIMEOUT_MS = 30_000;
// The server owner's account ID on their own Plex server.
const OWNER_ACCOUNT_ID = '1';

function plexHeaders(token) {
  return { Accept: 'application/json', 'X-Plex-Token': token };
}

function buildPlexUrl(baseUrl, path, params = {}) {
  const u = new URL(String(baseUrl).replace(/\/+$/, '') + path);
  for (const [key, value] of Object.entries(params)) u.searchParams.set(key, String(value));
  return u;
}

async function fetchJson(url, token) {
  const href = String(url);
  const res = await fetch(href, { headers: plexHeaders(token), signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS) });
  if (!res.ok) throw new Error(`Plex returned HTTP ${res.status} for ${new URL(href).pathname}`);
  return res.json();
}

async function fetchAccounts(plexUrl, token) {
  const json = await fetchJson(buildPlexUrl(plexUrl, '/accounts'), token);
  return (json?.MediaContainer?.Account || [])
    .map((account) => ({ id: String(account?.id ?? '').trim(), name: String(account?.name || '').trim() }))
    .filter((account) => account.id && account.name);
}

// token -> the identifiers (username, email, plex.tv ID) it was stored under.
export function groupTokensByUser(tokenMap) {
  const groups = new Map();
  for (const [id, rawToken] of Object.entries(tokenMap && typeof tokenMap === 'object' ? tokenMap : {})) {
    const token = String(rawToken || '').trim();
    const identifier = String(id || '').trim();
    if (!token || !identifier) continue;
    if (!groups.has(token)) groups.set(token, new Set());
    groups.get(token).add(identifier);
  }
  return groups;
}

// The Plex account name for one user's identifiers, or '' when there is no confident match.
export function resolveAccountName(identifiers, accounts, { isOwner = false } = {}) {
  const ids = [...identifiers].map((id) => String(id).trim());
  if (isOwner) {
    const owner = accounts.find((account) => account.id === OWNER_ACCOUNT_ID);
    if (owner) return owner.name;
  }
  const byId = accounts.find((account) => account.id !== OWNER_ACCOUNT_ID && ids.includes(account.id));
  if (byId) return byId.name;
  const lowered = new Set(ids.map((id) => id.toLowerCase()));
  const byName = accounts.find((account) => lowered.has(account.name.toLowerCase()));
  return byName ? byName.name : '';
}

async function fetchRatedTracks(plexUrl, token, libraryKey) {
  const rows = [];
  for (let page = 0; page < MAX_PAGES; page += 1) {
    const url = buildPlexUrl(plexUrl, `/library/sections/${encodeURIComponent(libraryKey)}/all`, {
      type: 10,
      'X-Plex-Container-Start': page * PAGE_SIZE,
      'X-Plex-Container-Size': PAGE_SIZE,
    });
    // Plex filter syntax: the operator must reach the server unencoded. ">>=" is "greater than".
    const json = await fetchJson(`${url}&userRating>>=0`, token);
    const batch = json?.MediaContainer?.Metadata || [];
    for (const item of batch) {
      const rating = Number(item?.userRating);
      const ratingKey = String(item?.ratingKey || '').trim();
      if (!ratingKey || !Number.isFinite(rating) || rating <= 0) continue;
      rows.push({ ratingKey, rating, ratedAt: Number(item?.lastRatedAt || 0) * 1000 || null });
    }
    if (batch.length < PAGE_SIZE) break;
  }
  return rows;
}

export async function runPlexRatingSync(ctx) {
  const { db, loadConfig, pushLog, safeMessage } = ctx;
  const config = loadConfig();
  const serverType = String(config?.mediaServer?.type || 'plex').trim().toLowerCase();
  const plexUrl = String(config?.plex?.url || '').trim();
  const adminToken = String(config?.plex?.token || '').trim();
  const libraryKeys = (Array.isArray(config?.plex?.libraries) ? config.plex.libraries : []).map(String).filter(Boolean);

  if (serverType !== 'plex' || !plexUrl || !adminToken || !libraryKeys.length) {
    const message = 'Plex is not configured, skipping Plex rating sync';
    pushLog({ level: 'info', app: 'plex-ratings', action: 'sync.skip', message });
    return { users: 0, ratings: 0, message };
  }

  const groups = groupTokensByUser(config?.plex?.userServerTokens);
  if (!groups.has(adminToken)) groups.set(adminToken, new Set());

  let accounts;
  try {
    accounts = await fetchAccounts(plexUrl, adminToken);
  } catch (err) {
    const message = `Plex rating sync failed: ${safeMessage(err)}`;
    pushLog({ level: 'error', app: 'plex-ratings', action: 'sync.error', message });
    return { users: 0, ratings: 0, message };
  }

  let users = 0;
  let ratings = 0;
  let unmatched = 0;
  let failed = 0;
  const seenUsers = new Set();
  for (const [token, identifiers] of groups) {
    const userPlexId = resolveAccountName(identifiers, accounts, { isOwner: token === adminToken });
    if (!userPlexId || seenUsers.has(userPlexId.toLowerCase())) {
      if (!userPlexId) unmatched += 1;
      continue;
    }
    seenUsers.add(userPlexId.toLowerCase());
    try {
      const rows = [];
      for (const libraryKey of libraryKeys) rows.push(...await fetchRatedTracks(plexUrl, token, libraryKey));
      ratings += replaceUserTrackRatings(db, userPlexId, rows);
      users += 1;
    } catch (err) {
      // Keep this user's stored ratings; the token may have expired until they sign in again.
      failed += 1;
      pushLog({ level: 'warn', app: 'plex-ratings', action: 'sync.user.error', message: `Plex rating sync failed for ${userPlexId}: ${safeMessage(err)}` });
    }
  }

  const parts = [`${ratings} rating${ratings === 1 ? '' : 's'} for ${users} user${users === 1 ? '' : 's'}`];
  if (failed) parts.push(`${failed} failed`);
  if (unmatched) parts.push(`${unmatched} token${unmatched === 1 ? '' : 's'} not matched to a Plex account`);
  const message = `Plex Rating Sync complete: ${parts.join(', ')}`;
  pushLog({ level: 'info', app: 'plex-ratings', action: 'sync.complete', message });
  return { users, ratings, failed, unmatched, message };
}
