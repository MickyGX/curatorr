// Navidrome OpenSubsonic adapter. Credentials are reusable salted tokens, not passwords.
import { createHash, randomBytes } from 'node:crypto';

function credentials(value, username = '') {
  let bundle;
  try { bundle = JSON.parse(value); } catch { throw new Error('Reconnect Navidrome to save valid credentials.'); }
  const credential = username && bundle.username !== username ? bundle.users?.[username] : bundle;
  if (!credential?.username || !credential.token || !credential.salt) {
    throw new Error('Sign in to Curatorr with your Navidrome account before syncing its playlists.');
  }
  return credential;
}

export function saveUserCredential(adminToken, userToken) {
  const admin = credentials(adminToken);
  const user = credentials(userToken);
  if (admin.username === user.username) return JSON.stringify({ ...user, users: admin.users || {} });
  return JSON.stringify({ ...admin, users: { ...admin.users, [user.username]: user } });
}

export function replaceAdminCredential(previousToken, nextToken) {
  const previous = credentials(previousToken);
  const next = credentials(nextToken);
  const { users = {}, ...oldAdmin } = previous;
  const retained = { ...users, [oldAdmin.username]: oldAdmin };
  delete retained[next.username];
  return JSON.stringify({ ...next, users: retained });
}

function requestUrl(base, method) {
  const url = new URL(String(base).replace(/\/+$/, '') + '/rest/' + method + '.view');
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password) throw new Error('Invalid Navidrome URL');
  return url;
}

async function request(base, credential, method, params = {}) {
  const auth = typeof credential === 'string' ? credentials(credential) : credential;
  const body = new URLSearchParams({ u: auth.username, t: auth.token, s: auth.salt, v: '1.16.1', c: 'Curatorr', f: 'json' });
  for (const [key, value] of Object.entries(params)) {
    for (const entry of Array.isArray(value) ? value : [value]) {
      if (entry !== undefined && entry !== null) body.append(key, String(entry));
    }
  }
  let response;
  try {
    response = await fetch(requestUrl(base, method), { method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded' }, body, redirect: 'error', signal: AbortSignal.timeout(15000) });
  } catch { throw new Error('Could not reach Navidrome.'); }
  if (!response.ok) throw new Error('Navidrome request failed (HTTP ' + response.status + ')');
  const data = (await response.json())?.['subsonic-response'];
  // Do not propagate server error text, which may include request credentials.
  if (data?.status !== 'ok') throw new Error('Navidrome rejected ' + method + ' (code ' + (Number(data?.error?.code) || 0) + ')');
  return data;
}

export async function authenticate(url, username, password) {
  const salt = randomBytes(16).toString('hex');
  const auth = { username: String(username).trim(), salt, token: createHash('md5').update(String(password) + salt).digest('hex') };
  const data = await request(url, auth, 'getUser', { username: auth.username });
  const name = String(data.user?.username || '');
  if (!name || name !== auth.username) throw new Error('Navidrome did not confirm the requested user.');
  return { token: JSON.stringify(auth), userId: name, isAdmin: data.user.adminRole === true };
}

export async function verifyConnection(url, token) {
  const result = await request(url, token, 'ping');
  return { ok: true, serverName: 'Navidrome', serverId: new URL(url).origin, version: result.serverVersion || result.version || '' };
}

export async function getLibraries(url, token) {
  const result = await request(url, token, 'getMusicFolders');
  return (result.musicFolders?.musicFolder || []).map(folder => ({ key: String(folder.id), title: String(folder.name || '') }));
}

function mapTrack(song, libraryKey) {
  return {
    ratingKey: String(song.id || ''), artistName: String(song.albumArtist || song.artist || ''),
    trackTitle: String(song.title || ''), albumName: String(song.album || ''),
    libraryKey: String(libraryKey), durationMs: Math.round(Number(song.duration || 0) * 1000),
    filePath: String(song.path || ''), genres: song.genres?.map(g => g.name).filter(Boolean) || (song.genre ? [song.genre] : []),
    recordingMbid: String(song.musicBrainzId || ''), trackYear: Number(song.year) || null,
    originalReleaseDate: String(song.originalReleaseDate || song.year || ''), libraryAddedAt: Date.parse(song.created || '') || 0, moods: [],
    ratingCount: 0, viewCount: Number(song.playCount || 0),
  };
}

export async function getLibraryTracks(url, token, keys, options = {}) {
  const tracks = [];
  for (const key of keys) {
    for (let offset = 0; ; offset += 500) {
      const data = await request(url, token, 'search3', { query: '', musicFolderId: key, songCount: 500, songOffset: offset, artistCount: 0, albumCount: 0 });
      const songs = data.searchResult3?.song || [];
      if (!Array.isArray(songs)) throw new Error('Invalid Navidrome library response');
      const batch = songs.map(song => mapTrack(song, key)).filter(song => song.ratingKey);
      if (options.onTracks) await options.onTracks(batch);
      else tracks.push(...batch);
      if (songs.length < 500) break;
    }
  }
  return tracks;
}

export async function getUsers(url, token) {
  const data = await request(url, token, 'getUsers');
  return (data.users?.user || []).map(user => ({ id: String(user.username), name: String(user.username) }));
}

export async function getUserIdByName(url, token, username) {
  const users = await getUsers(url, token);
  const user = users.find(user => user.name.toLowerCase() === String(username).toLowerCase());
  if (!user) throw new Error('Navidrome user not found');
  return user.id;
}

export async function ensurePlaylist(url, token, userId, title) {
  const auth = credentials(token, userId);
  const data = await request(url, auth, 'getPlaylists');
  const existing = (data.playlists?.playlist || []).find(p => p.owner === auth.username && p.name === title);
  if (existing) return { playlistId: String(existing.id), created: false };
  const created = await request(url, auth, 'createPlaylist', { name: title });
  if (!created.playlist?.id) throw new Error('Navidrome did not return a playlist ID');
  return { playlistId: String(created.playlist.id), created: true };
}

export async function replacePlaylistItems(url, token, playlistId, itemIds, userId) {
  const auth = credentials(token, userId);
  const current = await request(url, auth, 'getPlaylist', { id: playlistId });
  if (current.playlist?.owner !== auth.username) throw new Error('Cannot replace another Navidrome user\'s playlist');
  // With no songId parameter Navidrome leaves the old contents intact.
  // Remove indices from the end so earlier removals do not shift later batches.
  if (!itemIds.length) {
    const indices = (current.playlist?.entry || []).map((_item, index) => index).reverse();
    for (let start = 0; start < indices.length; start += 100) {
      await request(url, auth, 'updatePlaylist', { playlistId, songIndexToRemove: indices.slice(start, start + 100) });
    }
    return;
  }
  // POST repeated songId values to avoid URL limits and replace atomically server-side.
  await request(url, auth, 'createPlaylist', { playlistId, songId: itemIds });
}

export async function deletePlaylist(url, token, playlistId, userId) {
  const auth = credentials(token, userId);
  const current = await request(url, auth, 'getPlaylist', { id: playlistId });
  if (current.playlist?.owner !== auth.username) throw new Error('Cannot delete another user\'s playlist');
  await request(url, auth, 'deletePlaylist', { id: playlistId });
}

export async function getActiveSessions(url, token) {
  const data = await request(url, token, 'getNowPlaying');
  return (data.nowPlaying?.entry || []).map(item => ({
    sessionId: String(item.playerId || item.playerName || item.username), userId: String(item.username), username: String(item.username),
    itemId: String(item.id), albumId: String(item.albumId || item.id), trackTitle: String(item.title || ''),
    album: String(item.album || ''), artist: String(item.albumArtist || item.artist || ''), durationMs: Number(item.duration || 0) * 1000,
    // Subsonic provides age in whole minutes, not a seek position. Let the poller measure elapsed time.
    positionMs: 0, isPaused: false, deviceName: String(item.playerName || ''),
  }));
}

export async function registerWebhook() { return { ok: true, manual: false, reason: 'Navidrome playback is polled; no webhook is required.' }; }
export async function createApiKey() { return null; }

export async function getPlaylistTracks(url, token, playlistId, userId) {
  const data = await request(url, credentials(token, userId), 'getPlaylist', { id: playlistId });
  return (data.playlist?.entry || []).map(song => mapTrack(song, ''));
}

export async function getPlaylistTrackRefs(url, token, playlistId, userId) {
  return (await getPlaylistTracks(url, token, playlistId, userId)).map(track => ({ ratingKey: track.ratingKey, artistName: track.artistName }));
}

export async function getCoverArt(url, token, itemId) {
  const auth = credentials(token);
  const body = new URLSearchParams({ u: auth.username, t: auth.token, s: auth.salt, v: '1.16.1', c: 'Curatorr', id: itemId, size: '600' });
  const response = await fetch(requestUrl(url, 'getCoverArt'), { method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded' }, body, redirect: 'error', signal: AbortSignal.timeout(8000) });
  if (!response.ok || !String(response.headers.get('content-type')).startsWith('image/')) throw new Error('Navidrome artwork unavailable');
  return { contentType: response.headers.get('content-type'), buffer: Buffer.from(await response.arrayBuffer()) };
}
