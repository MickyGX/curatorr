import path from 'node:path';
import { normalizeImportMatchText, pickSpotifyTrackMatch } from './import-matching.js';

const EXTINF_RE = /^#EXTINF\s*:\s*([^,]*),(.*)$/i;
const AUDIO_EXT_RE = /\.(?:aac|aif|aiff|alac|flac|m4a|mp3|ogg|opus|wav|wma)$/i;

export function normalizeM3uPath(value) {
  let raw = String(value || '').trim();
  if (!raw) return '';
  raw = raw.replace(/^file:\/+/i, '/');
  try { raw = decodeURIComponent(raw); } catch { /* keep original */ }
  raw = raw.replace(/\\/g, '/').replace(/\/+/g, '/').trim();
  return raw.toLowerCase();
}

function parseExtinfPayload(payload) {
  const raw = String(payload || '').trim();
  const split = raw.match(/^(.+?)\s+-\s+(.+)$/);
  if (!split) return { artistName: '', title: raw };
  return {
    artistName: String(split[1] || '').trim(),
    title: String(split[2] || '').trim(),
  };
}

function parseDurationMs(value) {
  const seconds = Number(String(value || '').trim());
  return Number.isFinite(seconds) && seconds > 0 ? Math.round(seconds * 1000) : 0;
}

export function parseM3uPlaylist(content, options = {}) {
  const maxEntries = Math.max(1, Number(options.maxEntries || 5000));
  const lines = String(content || '').replace(/^\uFEFF/, '').split(/\r?\n/);
  const entries = [];
  let pendingExtinf = null;

  for (const line of lines) {
    const raw = String(line || '').trim();
    if (!raw) continue;
    const extinfMatch = raw.match(EXTINF_RE);
    if (extinfMatch) {
      pendingExtinf = {
        durationMs: parseDurationMs(extinfMatch[1]),
        ...parseExtinfPayload(extinfMatch[2]),
      };
      continue;
    }
    if (raw.startsWith('#')) continue;

    const filePath = raw;
    const basename = path.basename(filePath.replace(/\\/g, '/')).replace(AUDIO_EXT_RE, '').trim();
    entries.push({
      id: `m3u:${entries.length + 1}`,
      position: entries.length + 1,
      filePath,
      title: pendingExtinf?.title || stripTrackNumber(basename),
      artistName: pendingExtinf?.artistName || '',
      artists: pendingExtinf?.artistName ? [{ name: pendingExtinf.artistName }] : [],
      album: { title: '' },
      durationMs: Number(pendingExtinf?.durationMs || 0),
    });
    pendingExtinf = null;
    if (entries.length >= maxEntries) break;
  }

  return entries;
}

// "11 - Amazing", "01. Song", "1-03 - Song", "07 Song" -> the title alone. A number followed only
// by a space is stripped only when zero-padded, so "99 Problems" and "1979" keep their numbers.
function stripTrackNumber(value) {
  const raw = String(value || '').trim();
  const stripped = raw
    .replace(/^(?:\d{1,2}[-.])?\d{1,3}\s*[-._)]\s*(?=\S)/, '')
    .replace(/^0\d{1,2}\s+(?=\S)/, '')
    .trim();
  return stripped || raw;
}

function pathFolders(normalizedPath) {
  return String(normalizedPath || '').split('/').filter(Boolean).slice(0, -1);
}

// Whether a library track found by filename or title plausibly is the file the playlist names.
// Without this, a playlist entry whose file has left the library matches whatever other file
// shares its name ("Seal/System/11 - Amazing.flac" -> "Peggy Lee/.../11 - Amazing.flac").
// The track agrees if its album folder has the same name as the entry's, or if its artist or
// album name is one of the entry's last three folder names. An entry with no folders gives
// nothing to compare, so it is accepted as before.
export function m3uPathContextAgrees(entryPath, candidate) {
  const folders = pathFolders(normalizeM3uPath(entryPath));
  if (!folders.length) return true;
  const entryParent = folders[folders.length - 1];
  const candidateFolders = pathFolders(normalizeM3uPath(candidate?.filePath || ''));
  if (candidateFolders.length && candidateFolders[candidateFolders.length - 1] === entryParent) return true;
  const folderKeys = new Set(folders.slice(-3).map((folder) => normalizeImportMatchText(folder)).filter(Boolean));
  return [candidate?.artistName, candidate?.albumName]
    .map((value) => normalizeImportMatchText(value))
    .some((key) => key && folderKeys.has(key));
}

function isAbsoluteM3uPath(value) {
  const raw = String(value || '').trim();
  return /^(?:file:|\/|\\\\|[a-z]:[\\/])/i.test(raw);
}

export function buildM3uPathLookups(masterTracks = []) {
  const byPath = new Map();
  const byBasename = new Map();
  for (const track of Array.isArray(masterTracks) ? masterTracks : []) {
    const ratingKey = String(track?.ratingKey || '').trim();
    const filePath = String(track?.filePath || '').trim();
    if (!ratingKey || !filePath) continue;
    const entry = {
      ratingKey,
      artistName: String(track?.artistName || '').trim(),
      trackTitle: String(track?.trackTitle || '').trim(),
      albumName: String(track?.albumName || '').trim(),
      durationMs: Number(track?.durationMs || 0),
      filePath,
    };
    const normalized = normalizeM3uPath(filePath);
    if (normalized && !byPath.has(normalized)) byPath.set(normalized, entry);
    const base = path.basename(normalized);
    if (!base) continue;
    if (!byBasename.has(base)) byBasename.set(base, []);
    byBasename.get(base).push(entry);
  }
  return { byPath, byBasename };
}

export function pickM3uPathMatch(pathLookups, item) {
  const normalized = normalizeM3uPath(item?.filePath || '');
  if (!normalized) return { method: 'unmatched', match: null };
  const exact = pathLookups?.byPath?.get(normalized);
  if (exact) return { method: 'path', match: exact };
  const basename = path.basename(normalized);
  const basenameMatches = pathLookups?.byBasename?.get(basename) || [];
  const agreeing = basenameMatches.filter((entry) => m3uPathContextAgrees(normalized, entry));
  if (agreeing.length === 1) return { method: 'filename', match: agreeing[0] };
  return { method: 'unmatched', match: null, candidates: basenameMatches };
}

// Matches one parsed playlist entry: exact path, then a same-named file in a matching folder,
// then artist and title. A title-only match (no artist in the playlist) must agree with the
// entry's folders. With strictPaths, an entry with an absolute path matches only that path.
export function pickM3uTrackMatch(pathLookups, textLookups, item, { strictPaths = false } = {}) {
  const byPath = pickM3uPathMatch(pathLookups, item);
  if (strictPaths && isAbsoluteM3uPath(item?.filePath)) {
    return byPath.method === 'path' ? byPath : { method: 'unmatched', match: null };
  }
  if (byPath.match?.ratingKey) return byPath;
  const picked = pickSpotifyTrackMatch(textLookups, item);
  if (!picked.match?.ratingKey || picked.method !== 'title' || !item?.filePath) return picked;
  const agreeing = (picked.candidates || []).filter((entry) => m3uPathContextAgrees(item.filePath, entry));
  if (!agreeing.length) return { method: 'unmatched', match: null, candidates: picked.candidates };
  if (agreeing.includes(picked.match)) return picked;
  return { ...picked, match: agreeing[0] };
}
