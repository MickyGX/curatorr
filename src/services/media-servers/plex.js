// Plex media server adapter.
// Implements the shared media-server interface for track cache population
// and webhook auto-registration.

function buildUrl(baseUrl, suffixPath) {
  let normalized = String(baseUrl || '').trim().replace(/\/+$/, '');
  if (!normalized) return new URL('about:blank');
  if (!/^https?:\/\//i.test(normalized)) normalized = `http://${normalized}`;
  const suffix = String(suffixPath || '').replace(/^\/+/, '');
  return new URL(`${normalized}/${suffix}`);
}

function plexHeaders(token, extraHeaders = {}) {
  return {
    ...(token ? { 'X-Plex-Token': String(token).trim() } : {}),
    ...extraHeaders,
  };
}

function extractMusicbrainzUuid(value) {
  const match = String(value || '').match(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/i);
  return match ? match[0].toLowerCase() : '';
}

function extractPlexRecordingMbid(metadata = {}) {
  const guidEntries = Array.isArray(metadata?.Guid) ? metadata.Guid : (metadata?.Guid ? [metadata.Guid] : []);
  for (const entry of guidEntries) {
    const raw = String(entry?.id || entry || '').trim();
    if (!/musicbrainz|mbid/i.test(raw)) continue;
    const mbid = extractMusicbrainzUuid(raw);
    if (mbid) return mbid;
  }
  return '';
}

function extractPlexReleaseYear(metadata = {}) {
  const candidates = [metadata.year, metadata.parentYear, metadata.grandparentYear];
  for (const value of candidates) {
    const year = Number(value || 0);
    if (Number.isInteger(year) && year >= 1900 && year <= 2099) return year;
  }
  const dateCandidates = [metadata.originallyAvailableAt, metadata.parentOriginallyAvailableAt, metadata.grandparentOriginallyAvailableAt];
  for (const value of dateCandidates) {
    const match = String(value || '').trim().match(/^(\d{4})/);
    if (match) return Number(match[1]);
  }
  return null;
}

function extractPlexReleaseDate(metadata = {}) {
  const candidates = [metadata.originallyAvailableAt, metadata.parentOriginallyAvailableAt, metadata.grandparentOriginallyAvailableAt];
  for (const value of candidates) {
    const raw = String(value || '').trim();
    if (/^\d{4}(?:-\d{2}-\d{2})?$/.test(raw)) return raw;
  }
  const year = extractPlexReleaseYear(metadata);
  return year ? String(year) : '';
}

function extractPlexLibraryAddedAt(metadata = {}) {
  const seconds = Number(metadata?.addedAt || 0);
  if (Number.isFinite(seconds) && seconds > 0) return Math.round(seconds * 1000);
  const raw = String(metadata?.addedAt || '').trim();
  const parsed = raw ? Date.parse(raw) : NaN;
  return Number.isFinite(parsed) ? parsed : 0;
}

function extractPlexMetadataKey(value) {
  const raw = String(value || '').trim();
  if (!raw) return '';
  const match = raw.match(/\/library\/metadata\/([^/?]+)/);
  return match ? String(match[1] || '').trim() : raw;
}

function extractPlexTagList(metadata = {}, fieldName = '') {
  const items = Array.isArray(metadata?.[fieldName]) ? metadata[fieldName] : [];
  return [...new Set(items.map((item) => String(item?.tag || item || '').trim()).filter(Boolean))];
}

function extractPlexCountryList(metadata = {}) {
  const countryTags = extractPlexTagList(metadata, 'Country');
  const rawCountries = [metadata?.country, metadata?.countries]
    .flatMap((value) => Array.isArray(value) ? value : [value])
    .map((value) => String(value?.tag || value || '').trim())
    .filter(Boolean);
  return [...new Set([...countryTags, ...rawCountries])];
}

// ── Connection verification ───────────────────────────────────────────────────

export async function verifyConnection(url, token) {
  const u = buildUrl(url, '');
  const res = await fetch(u.toString(), {
    headers: plexHeaders(token, { Accept: 'application/json' }),
  });
  if (!res.ok) throw new Error(`Plex returned HTTP ${res.status}`);
  const json = await res.json();
  return {
    ok: true,
    serverName: String(json?.MediaContainer?.friendlyName || ''),
    serverId:   String(json?.MediaContainer?.machineIdentifier || ''),
  };
}

// ── Library enumeration ───────────────────────────────────────────────────────

export async function getLibraries(url, token) {
  const u = buildUrl(url, 'library/sections');
  const res = await fetch(u.toString(), {
    headers: plexHeaders(token, { Accept: 'application/json' }),
  });
  if (!res.ok) throw new Error(`Plex library fetch failed (${res.status})`);
  const json = await res.json();
  return (json?.MediaContainer?.Directory || [])
    .filter((d) => d.type === 'artist')
    .map((d) => ({
      key:   String(d.key || ''),
      title: String(d.title || ''),
    }));
}

// ── Track cache population ────────────────────────────────────────────────────
// Returns a flat array of normalised track objects ready for master_tracks upsert.
// Extracted from refreshMasterTrackCache in wizard.js — no logic changes.

// Plex serves at most 1,000 items per page (it logs a warning for larger requests), and
// big pages are slow enough on large libraries to hit the request timeout.
export const PLEX_TRACK_PAGE_SIZE = 1000;
const PLEX_PAGE_ATTEMPTS = 3;

// Fetches one page of a library listing, retrying timeouts, dropped connections and 5xx
// responses with a short backoff so one bad page does not fail a whole cache refresh.
async function fetchPlexPage(pageUrl, token, { attempts = PLEX_PAGE_ATTEMPTS, timeoutMs = 60_000, retryDelayMs = 1000 } = {}) {
  let lastError = null;
  for (let attempt = 1; attempt <= attempts; attempt += 1) {
    try {
      const res = await fetch(pageUrl, {
        headers: plexHeaders(token, { Accept: 'application/json' }),
        signal: AbortSignal.timeout(timeoutMs),
      });
      if (res.ok || res.status < 500 || attempt === attempts) return res;
      lastError = new Error(`HTTP ${res.status}`);
    } catch (err) {
      lastError = err;
      if (attempt === attempts) throw err;
    }
    await new Promise((resolve) => setTimeout(resolve, retryDelayMs * attempt));
  }
  throw lastError || new Error('Plex request failed');
}

export async function getLibraryTracks(url, token, libraryKeys, options = {}) {
  const PAGE_SIZE = PLEX_TRACK_PAGE_SIZE;
  const fetchPage = (pageUrl) => fetchPlexPage(pageUrl, token, options.pageRetry || {});
  const tracks = [];
  const albumTrackKeys = new Map();
  const artistTrackKeys = new Map();
  const onTracks = typeof options.onTracks === 'function' ? options.onTracks : null;
  const onTagMetadata = typeof options.onTagMetadata === 'function' ? options.onTagMetadata : null;

  for (const key of libraryKeys) {
    let start = 0;
    let totalSize = null;
    while (totalSize === null || start < totalSize) {
      const u = buildUrl(url, `library/sections/${key}/all`);
      u.searchParams.set('type', '10');
      u.searchParams.set('includeGuids', '1');
      u.searchParams.set('X-Plex-Container-Start', String(start));
      u.searchParams.set('X-Plex-Container-Size', String(PAGE_SIZE));
      let res;
      try {
        res = await fetchPage(u.toString());
      } catch (err) {
        throw new Error(`Plex track cache refresh failed for library ${key} at offset ${start}: ${err?.message || err}`);
      }
      if (!res.ok) throw new Error(`Plex track cache refresh failed for library ${key} at offset ${start}: HTTP ${res.status}`);
      const json = await res.json();
      const container = json?.MediaContainer;
      const reportedTotal = Number(container?.totalSize ?? container?.size);
      if (!container || !Number.isInteger(reportedTotal) || reportedTotal < 0) {
        throw new Error(`Plex track cache refresh returned an invalid track count for library ${key} at offset ${start}`);
      }
      if (totalSize === null) totalSize = reportedTotal;
      const metadata = container.Metadata ?? [];
      if (!Array.isArray(metadata) || (!metadata.length && start < totalSize)) {
        throw new Error(`Plex track cache refresh returned an incomplete page for library ${key} at offset ${start} (expected ${totalSize} tracks)`);
      }
      if (!metadata.length) break;
      const batch = [];
      for (const t of metadata) {
        const albumRatingKey = extractPlexMetadataKey(t.parentRatingKey || t.parentKey || '');
        const artistRatingKey = extractPlexMetadataKey(t.grandparentRatingKey || t.grandparentKey || '');
        const row = {
          ratingKey:   String(t.ratingKey || ''),
          artistName:  String(t.originalTitle || t.grandparentTitle || ''),
          trackTitle:  String(t.title || ''),
          albumName:   String(t.parentTitle || ''),
          albumRatingKey,
          artistRatingKey,
          recordingMbid: extractPlexRecordingMbid(t),
          trackYear:    extractPlexReleaseYear(t),
          originalReleaseDate: extractPlexReleaseDate(t),
          libraryAddedAt: extractPlexLibraryAddedAt(t),
          genres:      (t.Genre || []).map((g) => g.tag),
          moods:       [],
          artistCountries: [],
          albumGenres: [],
          albumStyles: [],
          albumMoods:  [],
          libraryKey:  String(key),
          filePath:    String(t.Media?.[0]?.Part?.[0]?.file || ''),
          durationMs:  Number(t.duration || 0),
          ratingCount: Number(t.ratingCount || 0),
          viewCount:   Number(t.viewCount || 0),
        };
        if (albumRatingKey && row.ratingKey) {
          if (!albumTrackKeys.has(albumRatingKey)) albumTrackKeys.set(albumRatingKey, []);
          albumTrackKeys.get(albumRatingKey).push(row.ratingKey);
        }
        if (artistRatingKey && row.ratingKey) {
          if (!artistTrackKeys.has(artistRatingKey)) artistTrackKeys.set(artistRatingKey, []);
          artistTrackKeys.get(artistRatingKey).push(row.ratingKey);
        }
        batch.push(row);
      }
      if (onTracks) await onTracks(batch);
      else tracks.push(...batch);
      start += metadata.length;
    }
  }

  // Plex omits moods from bulk listings — build ratingKey→moods map via mood directory
  const moodMap = new Map();
  for (const key of libraryKeys) {
    try {
      const moodDirUrl = buildUrl(url, `library/sections/${key}/mood`);
      moodDirUrl.searchParams.set('type', '10');
      const mr = await fetch(moodDirUrl.toString(), {
        headers: plexHeaders(token, { Accept: 'application/json' }),
      });
      if (!mr.ok) continue;
      const moodJson = await mr.json();
      const moodTags = moodJson?.MediaContainer?.Directory || [];

      for (let i = 0; i < moodTags.length; i += 10) {
        await Promise.all(moodTags.slice(i, i + 10).map(async (mood) => {
          try {
            let moodStart = 0;
            let moodTotal = null;
            while (moodTotal === null || moodStart < moodTotal) {
              const tracksUrl = buildUrl(url, `library/sections/${key}/all`);
              tracksUrl.searchParams.set('type', '10');
              tracksUrl.searchParams.set('mood', mood.key);
              tracksUrl.searchParams.set('X-Plex-Container-Start', String(moodStart));
              tracksUrl.searchParams.set('X-Plex-Container-Size', String(PAGE_SIZE));
              const tr = await fetchPage(tracksUrl.toString());
              if (!tr.ok) break;
              const tj = await tr.json();
              if (moodTotal === null) moodTotal = Number(tj?.MediaContainer?.totalSize ?? tj?.MediaContainer?.size ?? 0);
              const moodMeta = tj?.MediaContainer?.Metadata || [];
              if (!moodMeta.length) break;
              for (const t of moodMeta) {
                const rk = String(t.ratingKey || '');
                if (!rk) continue;
                if (!moodMap.has(rk)) moodMap.set(rk, new Set());
                moodMap.get(rk).add(mood.title);
              }
              moodStart += moodMeta.length;
            }
          } catch { /* non-fatal */ }
        }));
      }
    } catch { /* non-fatal */ }
  }

  for (const t of tracks) {
    const moods = moodMap.get(t.ratingKey);
    if (moods) t.moods = [...moods];
  }
  if (onTagMetadata && moodMap.size) {
    const moodRows = [];
    for (const [ratingKey, moods] of moodMap) {
      moodRows.push({ ratingKey, moods: [...moods] });
      if (moodRows.length >= PAGE_SIZE) {
        await onTagMetadata(moodRows.splice(0, moodRows.length));
      }
    }
    if (moodRows.length) await onTagMetadata(moodRows);
  }

  const albumIds = onTracks
    ? [...albumTrackKeys.keys()]
    : [...new Set(tracks.map((track) => String(track.albumRatingKey || '').trim()).filter(Boolean))];
  const albumMetadataMap = new Map();
  const ALBUM_BATCH_SIZE = 200;
  for (let index = 0; index < albumIds.length; index += ALBUM_BATCH_SIZE) {
    const batch = albumIds.slice(index, index + ALBUM_BATCH_SIZE);
    const metadataUrl = buildUrl(url, `library/metadata/${batch.map((id) => encodeURIComponent(id)).join(',')}`);
    const response = await fetch(metadataUrl.toString(), {
      headers: plexHeaders(token, { Accept: 'application/json' }),
    });
    if (!response.ok) continue;
    const json = await response.json();
    const metadataItems = Array.isArray(json?.MediaContainer?.Metadata) ? json.MediaContainer.Metadata : [];
    for (const item of metadataItems) {
      const albumKey = extractPlexMetadataKey(item?.ratingKey);
      if (!albumKey) continue;
      albumMetadataMap.set(albumKey, {
        albumGenres: extractPlexTagList(item, 'Genre'),
        albumStyles: extractPlexTagList(item, 'Style'),
        albumMoods: extractPlexTagList(item, 'Mood'),
      });
    }
  }

  for (const track of tracks) {
    const albumMeta = albumMetadataMap.get(String(track.albumRatingKey || '').trim());
    if (!albumMeta) continue;
    track.albumGenres = albumMeta.albumGenres || [];
    track.albumStyles = albumMeta.albumStyles || [];
    track.albumMoods = albumMeta.albumMoods || [];
  }
  if (onTagMetadata && albumMetadataMap.size) {
    const tagRows = [];
    for (const [albumId, albumMeta] of albumMetadataMap) {
      const ratingKeys = albumTrackKeys.get(albumId) || [];
      for (const ratingKey of ratingKeys) {
        tagRows.push({
          ratingKey,
          albumGenres: albumMeta.albumGenres || [],
          albumStyles: albumMeta.albumStyles || [],
          albumMoods: albumMeta.albumMoods || [],
        });
        if (tagRows.length >= PAGE_SIZE) {
          await onTagMetadata(tagRows.splice(0, tagRows.length));
        }
      }
    }
    if (tagRows.length) await onTagMetadata(tagRows);
  }

  const artistIds = onTracks
    ? [...artistTrackKeys.keys()]
    : [...new Set(tracks.map((track) => String(track.artistRatingKey || '').trim()).filter(Boolean))];
  const artistMetadataMap = new Map();
  const ARTIST_BATCH_SIZE = 200;
  for (let index = 0; index < artistIds.length; index += ARTIST_BATCH_SIZE) {
    const batch = artistIds.slice(index, index + ARTIST_BATCH_SIZE);
    const metadataUrl = buildUrl(url, `library/metadata/${batch.map((id) => encodeURIComponent(id)).join(',')}`);
    const response = await fetch(metadataUrl.toString(), {
      headers: plexHeaders(token, { Accept: 'application/json' }),
    });
    if (!response.ok) continue;
    const json = await response.json();
    const metadataItems = Array.isArray(json?.MediaContainer?.Metadata) ? json.MediaContainer.Metadata : [];
    for (const item of metadataItems) {
      const artistKey = extractPlexMetadataKey(item?.ratingKey);
      if (!artistKey) continue;
      artistMetadataMap.set(artistKey, {
        artistCountries: extractPlexCountryList(item),
      });
    }
  }

  for (const track of tracks) {
    const artistMeta = artistMetadataMap.get(String(track.artistRatingKey || '').trim());
    if (!artistMeta) continue;
    track.artistCountries = artistMeta.artistCountries || [];
  }
  if (onTagMetadata && artistMetadataMap.size) {
    const tagRows = [];
    for (const [artistId, artistMeta] of artistMetadataMap) {
      const ratingKeys = artistTrackKeys.get(artistId) || [];
      for (const ratingKey of ratingKeys) {
        tagRows.push({
          ratingKey,
          artistCountries: artistMeta.artistCountries || [],
        });
        if (tagRows.length >= PAGE_SIZE) {
          await onTagMetadata(tagRows.splice(0, tagRows.length));
        }
      }
    }
    if (tagRows.length) await onTagMetadata(tagRows);
  }

  return tracks;
}

// ── Webhook auto-registration ─────────────────────────────────────────────────
// Registers the Curatorr /webhook/plex URL with plex.tv and enables server-side
// webhooks. Returns { ok, created, webhookUrl } or { ok: false, reason }.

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

export async function registerWebhook(plexUrl, token, webhookUrl, ctx) {
  const { plexHeaders: ctxPlexHeaders, buildPlexAuthHeaders } = ctx;

  if (!plexUrl || !token || !webhookUrl) {
    return { ok: false, reason: 'missing config', manual: false };
  }

  const accountUrl = 'https://plex.tv/api/v2/user/webhooks';
  const headers = {
    ...(ctxPlexHeaders ? ctxPlexHeaders() : {}),
    ...buildPlexAuthHeaders(token, {
      Accept: 'application/json',
      'Content-Type': 'application/json',
    }),
  };

  const listRes = await fetch(accountUrl, { headers });
  if (!listRes.ok) throw new Error(`Plex account API returned HTTP ${listRes.status}`);

  const existingRaw = await listRes.json();
  const existingUrls = normalizePlexWebhookUrls(existingRaw);
  const hasWebhook = existingUrls.includes(webhookUrl);
  const staleUrls = existingUrls.filter((url) => url !== webhookUrl && isManagedCuratorrPlexWebhookUrl(url, webhookUrl));
  const nextUrls = existingUrls.filter((url) => !staleUrls.includes(url));
  if (!nextUrls.includes(webhookUrl)) nextUrls.push(webhookUrl);

  if (staleUrls.length || !hasWebhook) {
    const saveRes = await fetch(accountUrl, {
      method: 'POST',
      headers,
      body: JSON.stringify({ urls: nextUrls }),
    });
    if (!saveRes.ok) throw new Error(`Plex account API returned HTTP ${saveRes.status}`);
    await saveRes.json();
  }

  // Enable server-side webhooks on the local Plex server
  const prefsUrl = buildUrl(plexUrl, ':/prefs');
  prefsUrl.searchParams.set('WebHooksEnabled', '1');
  const prefsRes = await fetch(prefsUrl.toString(), {
    method: 'PUT',
    headers: buildPlexAuthHeaders(token, { Accept: 'application/json' }),
  });
  if (!prefsRes.ok) throw new Error(`Plex returned HTTP ${prefsRes.status} while enabling webhooks`);

  return { ok: true, created: !hasWebhook, pruned: staleUrls.length, webhookUrl, manual: false };
}

function normalizePlexWebhookUrls(payload) {
  const items = Array.isArray(payload)
    ? payload
    : (Array.isArray(payload?.urls) ? payload.urls : []);
  return [...new Set(
    items.map((e) => (typeof e === 'string' ? e.trim() : String(e?.url || '').trim())).filter(Boolean),
  )];
}
