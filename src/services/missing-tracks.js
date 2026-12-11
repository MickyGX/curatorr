// Lidarr status for imported playlists' missing tracks, and for Lidarr requests in general.
//
// A missing track is not linked to a request by id: missing-track rows are rebuilt on every
// import refresh, and tracks queued before this existed have no link. Instead a track is
// matched to the user's latest request for the same artist and album, or failing that the
// same artist.

const QUOTA_ERROR_CODES = new Set([
  'ARTIST_QUOTA_REACHED',
  'ALBUM_QUOTA_REACHED',
  'AUTO_ARTIST_QUOTA_REACHED',
  'AUTO_ALBUM_QUOTA_REACHED',
]);

export const MISSING_TRACK_STATES = [
  'not_requested',
  'queued',
  'waiting_quota',
  'processing',
  'failed',
  'searching',
  'artist_added',
  'downloaded',
];

export function missingArtistKey(value) {
  return String(value || '').trim().toLowerCase();
}

export function missingAlbumKey(value) {
  return String(value || '')
    .trim()
    .toLowerCase()
    .replace(/&/g, ' and ')
    .replace(/\([^)]*\)|\[[^\]]*\]/g, ' ')
    .replace(/[^a-z0-9]+/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
}

function requestAlbumTitle(request) {
  const detail = request?.detail && typeof request.detail === 'object' ? request.detail : {};
  return String(
    request?.albumTitle
    || detail.selectedAlbumTitle
    || detail.preferredAlbumTitle
    || detail.starterAlbumTitle
    || detail.latestAlbumTitle
    || '',
  ).trim();
}

export function requestAlbumId(request) {
  const detail = request?.detail && typeof request.detail === 'object' ? request.detail : {};
  return Number(request?.lidarrAlbumId || detail.albumId || detail.lidarrAlbumId || 0) || 0;
}

function requestTime(request) {
  return Number(request?.updatedAt || request?.createdAt || 0) || 0;
}

// Latest open request per artist and per artist + album. Removed requests are ignored.
export function buildLidarrRequestIndex(requests = []) {
  const byArtist = new Map();
  const byArtistAlbum = new Map();
  const keep = (map, key, request) => {
    const current = map.get(key);
    if (!current || requestTime(request) > requestTime(current)) map.set(key, request);
  };
  for (const request of Array.isArray(requests) ? requests : []) {
    const status = String(request?.status || '').trim().toLowerCase();
    if (!status || status === 'removed') continue;
    const artistKey = missingArtistKey(request?.artistName);
    if (!artistKey) continue;
    keep(byArtist, artistKey, request);
    const albumKey = missingAlbumKey(requestAlbumTitle(request));
    if (albumKey) keep(byArtistAlbum, `${artistKey}::${albumKey}`, request);
  }
  return { byArtist, byArtistAlbum };
}

export function findRequestForMissingTrack(index, artistName, albumTitle = '') {
  const artistKey = missingArtistKey(artistName);
  if (!artistKey || !index) return null;
  const albumKey = missingAlbumKey(albumTitle);
  if (albumKey) {
    const exact = index.byArtistAlbum.get(`${artistKey}::${albumKey}`);
    if (exact) return exact;
  }
  return index.byArtist.get(artistKey) || null;
}

// What a request means for the user, and which actions make sense.
// `request.inLibrary` is set when Lidarr reports files for the album or the album is already
// in the media server library (promoteCompletedRequestsFromLidarr / enrichDiscoverRequests).
export function describeLidarrRequestState(request) {
  if (!request) {
    return {
      state: 'not_requested',
      label: 'Not requested',
      detail: '',
      canQueue: true,
      canRetry: false,
      canForceSearch: false,
      canRemove: false,
    };
  }
  const status = String(request.status || '').trim().toLowerCase();
  const detail = request.detail && typeof request.detail === 'object' ? request.detail : {};
  const lastError = String(detail.lastError || '').trim();
  const albumId = requestAlbumId(request);
  const base = {
    requestId: Number(request.id || 0) || null,
    artistName: String(request.artistName || '').trim(),
    albumTitle: requestAlbumTitle(request),
    updatedAt: requestTime(request),
    forcedSearchAt: Number(detail.forcedManualSearchAt || 0) || null,
    canQueue: false,
    canRetry: false,
    canForceSearch: false,
    canRemove: false,
  };

  if (status === 'queued') {
    if (QUOTA_ERROR_CODES.has(String(detail.lastErrorCode || '').trim())) {
      return {
        ...base,
        state: 'waiting_quota',
        label: 'Waiting for weekly limit',
        detail: lastError || 'Your weekly Lidarr limit is used up. The request goes ahead when it resets.',
        canRemove: true,
      };
    }
    return { ...base, state: 'queued', label: 'Queued', detail: 'Waiting to be sent to Lidarr.', canRemove: true };
  }
  if (status === 'processing') {
    return { ...base, state: 'processing', label: 'Sending to Lidarr', detail: '' };
  }
  if (status === 'failed') {
    return {
      ...base,
      state: 'failed',
      label: 'Failed',
      detail: lastError || 'Lidarr could not process this request.',
      canRetry: true,
      canRemove: true,
    };
  }
  if (status === 'completed') {
    if (request.inLibrary === true) {
      return {
        ...base,
        state: 'downloaded',
        label: 'Downloaded',
        detail: 'Lidarr has the album. The track returns to the playlist once your media server has it and Curatorr rematches.',
        canRetry: false,
      };
    }
    if (!albumId) {
      return {
        ...base,
        state: 'artist_added',
        label: 'Artist added to Lidarr',
        detail: 'No album was picked for this request.',
        canRetry: true,
      };
    }
    const unmonitored = request.monitoringLost === true;
    return {
      ...base,
      state: 'searching',
      label: unmonitored ? 'Not monitored in Lidarr' : 'Searching in Lidarr',
      detail: unmonitored
        ? 'The album is no longer monitored in Lidarr. Force search monitors it again.'
        : 'Lidarr is looking for a download.',
      canRetry: true,
      canForceSearch: true,
    };
  }
  return { ...base, state: 'not_requested', label: 'Not requested', detail: '', canQueue: true };
}

// Adds `lidarrArtist` (the artist the track would be requested under) and `lidarr` (its
// state) to each missing-track row.
export function attachMissingTrackStatus(rows = [], { index, resolveArtist } = {}) {
  return (Array.isArray(rows) ? rows : []).map((row) => {
    const lidarrArtist = typeof resolveArtist === 'function'
      ? String(resolveArtist(row) || '').trim()
      : String(row?.artistName || '').trim();
    const request = lidarrArtist ? findRequestForMissingTrack(index, lidarrArtist, row?.albumTitle) : null;
    const lidarr = describeLidarrRequestState(request);
    if (!lidarrArtist) {
      return { ...row, lidarrArtist, lidarr: { ...lidarr, canQueue: false, detail: 'No artist is known for this track.' } };
    }
    return { ...row, lidarrArtist, lidarr };
  });
}

export function summarizeMissingTrackStates(rows = []) {
  const counts = Object.fromEntries(MISSING_TRACK_STATES.map((state) => [state, 0]));
  for (const row of Array.isArray(rows) ? rows : []) {
    const state = String(row?.lidarr?.state || 'not_requested');
    counts[state] = (counts[state] || 0) + 1;
  }
  return counts;
}
