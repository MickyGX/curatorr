import { buildImportArtistKeys } from './import-matching.js';

function parsePositiveNumber(value, fallback = 0) {
  const parsed = Number(value);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

function trimText(value) {
  return String(value || '').trim();
}

function buildThumbUrl(thumbnails = {}) {
  const keys = ['maxres', 'standard', 'high', 'medium', 'default'];
  for (const key of keys) {
    const url = trimText(thumbnails?.[key]?.url || '');
    if (url) return url;
  }
  return '';
}

// ── Artist and title from a YouTube video ─────────────────────────────────────
// YouTube has no artist field. The uploader's channel is often not a clean artist name
// ("Artist - Topic", "ArtistVEVO", "Artist Official") or not the artist at all (labels and
// fan channels), while the video title is usually "Artist - Title (Official Video)". These
// helpers turn a video into an artist and title that Lidarr and the library matcher can use.

const VIDEO_NOISE_RE = /\b(?:official|music\s+video|video|audio|lyrics?|visuali[sz]er|hd|hq|4k|mv|m\/v|explicit|clean)\b/i;
const TITLE_SEPARATORS = [' - ', ' – ', ' — ', ' | '];
const TRAILING_VERSION_RE = /^(?:live|remaster(?:ed)?|acoustic|demo|official|lyrics?|audio|video|visuali[sz]er|unplugged|session|cover|remix)\b/i;

export function cleanYouTubeChannelName(value) {
  let name = trimText(value);
  let topic = false;
  if (/\s*-\s*topic$/i.test(name)) {
    topic = true;
    name = name.replace(/\s*-\s*topic$/i, '');
  }
  let vevo = false;
  if (/vevo$/i.test(name) && name.length > 4) {
    vevo = true;
    name = name.replace(/\s*vevo$/i, '');
  }
  name = name
    .replace(/\s*[-|]?\s*official(?:\s+(?:artist\s+)?(?:channel|music))?$/i, '')
    .trim();
  // "TaylorSwiftVEVO" -> "Taylor Swift"
  if (vevo && !/\s/.test(name)) name = name.replace(/([a-z])([A-Z])/g, '$1 $2');
  return { name: name.trim(), topic };
}

export function cleanYouTubeVideoTitle(value) {
  let title = trimText(value);
  // Drop bracketed noise: (Official Video), [Official Audio], (Lyrics), 【MV】
  title = title.replace(/[([【]([^)\]】]*)[)\]】]/g, (whole, inner) => (VIDEO_NOISE_RE.test(inner) ? ' ' : whole));
  // Drop trailing unbracketed noise: "| Official Video", "- Official Audio"
  title = title.replace(/\s*[-|–—]\s*(?:official\s+)?(?:music\s+)?(?:video|audio|lyric(?:s)?\s+video|visuali[sz]er)\s*$/i, '');
  return title
    .replace(/[“”"]/g, '')
    .replace(/\s+/g, ' ')
    .trim();
}

function stripFeaturedArtists(value) {
  return trimText(value)
    .replace(/\s*[([]\s*(?:feat\.?|ft\.?|featuring)\s[^)\]]*[)\]]/ig, '')
    .replace(/\s+(?:feat\.?|ft\.?|featuring)\s.*$/i, '')
    .trim();
}

function sameName(a, b) {
  const norm = (value) => trimText(value).toLowerCase().normalize('NFKD').replace(/[\u0300-\u036f]/g, '').replace(/[^a-z0-9]+/g, '');
  return Boolean(norm(a)) && norm(a) === norm(b);
}

// artistName is the lead artist for Lidarr; artistCredit also retains featured artists for matching.
export function resolveYouTubeTrackIdentity({ title = '', channelName = '', allowColon = false } = {}) {
  const channel = cleanYouTubeChannelName(channelName);
  const cleanedTitle = cleanYouTubeVideoTitle(title);
  let artistName = channel.name;
  let trackTitle = cleanedTitle;
  let artistSource = 'channel';

  const separator = TITLE_SEPARATORS.find((sep) => cleanedTitle.indexOf(sep) > 0)
    || (allowColon && cleanedTitle.indexOf(': ') > 0 ? ': ' : '');
  if (separator) {
    const index = cleanedTitle.indexOf(separator);
    const left = cleanedTitle.slice(0, index).trim();
    const right = cleanedTitle.slice(index + separator.length).trim();
    if (left && right) {
      const channelKeys = buildImportArtistKeys(channel.name);
      // A Topic channel may name just one artist from an explicit joint/featured
      // credit. Keep that whole credit instead of treating it as a song title.
      const sharesChannelArtist = sameName(left, channel.name)
        || [...buildImportArtistKeys(left)].some((key) => channelKeys.has(key));
      const colonOnArtistChannel = separator === ': '
        && /(?:vevo|official(?:\s+(?:artist\s+)?(?:channel|music))?)$/i.test(trimText(channelName));
      if ((channel.topic || colonOnArtistChannel) && !sharesChannelArtist) {
        // Auto-generated "Topic" uploads are titled with the song alone, so " - " belongs to
        // the song ("Song - Remastered 2011").
        // A colon on an identified artist channel can be part of a real title,
        // including missing songs for which the library cannot disambiguate.
        trackTitle = separator !== ': ' && TRAILING_VERSION_RE.test(right) ? left : cleanedTitle;
      } else if (TRAILING_VERSION_RE.test(right) && channel.name && !sharesChannelArtist) {
        // "Song - Live at Wembley" on the artist's own channel.
        trackTitle = left;
      } else {
        artistName = left;
        trackTitle = right;
        artistSource = 'title';
      }
    }
  }

  return {
    artistName: stripFeaturedArtists(artistName),
    artistCredit: artistName,
    title: trackTitle,
    channelName: channel.name,
    artistSource,
  };
}

export function parseYouTubePlaylistReference(value) {
  const raw = trimText(value);
  if (!raw) return null;

  if (/^[A-Za-z0-9_-]{10,}$/i.test(raw)) {
    return {
      id: raw,
      kind: 'id',
      raw,
    };
  }

  let parsedUrl = null;
  try {
    parsedUrl = new URL(raw);
  } catch (_err) {
    parsedUrl = null;
  }
  if (!parsedUrl) return null;

  const host = trimText(parsedUrl.hostname).toLowerCase();
  if (!(
    host.endsWith('youtube.com')
    || host.endsWith('youtube-nocookie.com')
    || host === 'youtu.be'
  )) return null;

  const listId = trimText(parsedUrl.searchParams.get('list'));
  if (!listId) return null;
  return {
    id: listId,
    kind: 'url',
    raw,
  };
}

export function createYouTubeService() {
  const apiKey = trimText(process.env.YOUTUBE_API_KEY || '');
  const requestTimeoutMs = Math.max(5000, parsePositiveNumber(process.env.YOUTUBE_TIMEOUT_MS, 15000));

  function isConfigured() {
    return Boolean(apiKey);
  }

  async function fetchJson(endpoint, params = {}) {
    if (!isConfigured()) throw new Error('YouTube integration is not configured.');
    const url = new URL(`https://www.googleapis.com/youtube/v3/${endpoint}`);
    Object.entries(params || {}).forEach(([key, value]) => {
      if (value !== undefined && value !== null && value !== '') url.searchParams.set(key, String(value));
    });
    url.searchParams.set('key', apiKey);

    const response = await fetch(url.toString(), {
      signal: AbortSignal.timeout(requestTimeoutMs),
    });
    const text = await response.text();
    let payload = null;
    try {
      payload = text ? JSON.parse(text) : null;
    } catch (_err) {
      payload = null;
    }
    if (!response.ok) {
      const err = new Error(trimText(payload?.error?.message || text || `YouTube HTTP ${response.status}`));
      err.status = response.status;
      err.payload = payload;
      throw err;
    }
    return payload || {};
  }

  async function getPlaylist(playlistId) {
    const id = trimText(playlistId);
    if (!id) throw new Error('YouTube playlist id is required.');
    const payload = await fetchJson('playlists', {
      part: 'snippet,contentDetails',
      id,
      maxResults: 1,
    });
    const playlist = Array.isArray(payload?.items) ? payload.items[0] : null;
    if (!playlist) {
      const err = new Error('YouTube playlist not found.');
      err.status = 404;
      throw err;
    }
    const snippet = playlist?.snippet || {};
    const contentDetails = playlist?.contentDetails || {};
    return {
      id,
      name: trimText(snippet.title || ''),
      description: trimText(snippet.description || ''),
      ownerId: trimText(snippet.channelId || ''),
      ownerName: trimText(snippet.channelTitle || ''),
      public: true,
      collaborative: false,
      trackCount: Number(contentDetails.itemCount || 0),
      snapshotId: '',
      imageUrl: buildThumbUrl(snippet.thumbnails || {}),
      externalUrl: `https://www.youtube.com/playlist?list=${encodeURIComponent(id)}`,
    };
  }

  async function getPlaylistItems(playlistId, options = {}) {
    const id = trimText(playlistId);
    if (!id) throw new Error('YouTube playlist id is required.');
    const limit = Math.max(1, Math.min(500, Number(options.limit || 250)));
    let nextPageToken = trimText(options.pageToken || '');
    const items = [];
    do {
      const payload = await fetchJson('playlistItems', {
        part: 'snippet,contentDetails',
        playlistId: id,
        maxResults: Math.min(50, limit - items.length),
        pageToken: nextPageToken,
      });
      const pageItems = Array.isArray(payload?.items) ? payload.items : [];
      pageItems.forEach((entry, index) => {
        const snippet = entry?.snippet || {};
        const contentDetails = entry?.contentDetails || {};
        const videoId = trimText(snippet?.resourceId?.videoId || contentDetails?.videoId || '');
        const title = trimText(snippet.title || '');
        if (!title) return;
        const artistName = trimText(snippet.videoOwnerChannelTitle || snippet.channelTitle || '');
        items.push({
          position: Number(snippet.position || items.length + index || 0),
          addedAt: trimText(snippet.publishedAt || ''),
          isLocal: false,
          id: videoId,
          trackId: videoId,
          title,
          durationMs: 0,
          explicit: false,
          popularity: 0,
          previewUrl: '',
          externalUrl: videoId ? `https://www.youtube.com/watch?v=${encodeURIComponent(videoId)}&list=${encodeURIComponent(id)}` : '',
          isrc: '',
          artists: artistName ? [{ id: trimText(snippet.videoOwnerChannelId || snippet.channelId || ''), name: artistName }] : [],
          album: {
            id: '',
            title: '',
            albumType: '',
            releaseDate: '',
            imageUrl: buildThumbUrl(snippet.thumbnails || {}),
            externalUrl: '',
          },
        });
      });
      nextPageToken = trimText(payload?.nextPageToken || '');
    } while (nextPageToken && items.length < limit);

    return {
      total: items.length,
      items,
      next: nextPageToken,
    };
  }

  return {
    isConfigured,
    parsePlaylistReference: parseYouTubePlaylistReference,
    getPlaylist,
    getPlaylistItems,
  };
}
