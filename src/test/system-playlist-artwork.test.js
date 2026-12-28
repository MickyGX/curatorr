import { it } from 'node:test';
import assert from 'node:assert/strict';
import { resolvePlaylistArtworkAsset, SYSTEM_PLAYLIST_ARTWORK_TYPES } from '../services/playlist-artwork.js';

it('uses system defaults only for automatic Plex system playlists', () => {
  const config = { smartPlaylist: { defaultArtwork: Object.fromEntries(SYSTEM_PLAYLIST_ARTWORK_TYPES.map(type => [type, `${type}.png`])) } };
  for (const type of SYSTEM_PLAYLIST_ARTWORK_TYPES) {
    assert.equal(resolvePlaylistArtworkAsset(config, { playlistType: type, artworkMode: 'auto' }), `${type}.png`);
    assert.equal(resolvePlaylistArtworkAsset(config, { playlistType: type, artworkMode: 'custom', customArtworkAsset: 'mine.png' }), 'mine.png');
    assert.equal(resolvePlaylistArtworkAsset(config, { playlistType: type, artworkMode: 'preserve', preservedArtworkAsset: 'saved.png' }), 'saved.png');
  }
  assert.equal(resolvePlaylistArtworkAsset(config, { playlistType: 'custom' }), '');
  assert.equal(resolvePlaylistArtworkAsset({ ...config, mediaServer: { type: 'navidrome' } }, { playlistType: 'daily-mix' }), '');
  assert.equal(resolvePlaylistArtworkAsset({}, { playlistType: 'daily-mix' }), '');
});
