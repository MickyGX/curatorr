import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import express from 'express';
import request from 'supertest';
import {
  getPlaylistTracks,
  initDb,
  listImportedPlaylistUnmatched,
  refreshMasterTracks,
  saveUserGeneratedPlaylist,
  setPlaylistTracks,
} from '../db.js';
import { registerApiMusic } from '../routes/api-music.js';

const owner = 'sample-user';
const wrongTrack = { id: 'sample1', position: 1, title: 'Northern Glass', artists: [{ name: 'Robin Dial - Topic' }] };
const rightTrack = { id: 'sample2', position: 2, title: 'Quiet Lake', artists: [{ name: 'Robin Dial - Topic' }] };
const source = {
  wrong: [wrongTrack],
  right: [rightTrack],
  unknown: [{ id: 'sample3', position: 1, title: 'Morning Echo', artists: [] }],
  credits: [
    { id: 'sample4', position: 1, title: 'Robin Dial feat. Ada Vale - Blue Hour (Official Video)', artists: [] },
    { id: 'sample5', position: 2, title: 'Coastline', artists: [{ name: 'Robin Dial - Topic' }] },
  ],
  ambiguous: [
    { id: 'sample6', position: 1, title: 'Robin Dial - Northern Glass', artists: [{ name: 'Clara Bay' }] },
    { id: 'sample7', position: 2, title: 'Different Title - Remastered 2011', artists: [{ name: 'Robin Dial - Topic' }] },
    { id: 'sample8', position: 3, title: 'Northern Glass', artists: [{ name: 'موسيقى - Topic' }] },
  ],
  mixed: [wrongTrack, rightTrack],
  topicCredits: [
    { id: 'topic-feat', title: 'Robin Dial feat. Ada Vale - Blue Hour', artists: [{ name: 'Robin Dial - Topic' }] },
    { id: 'topic-ft', title: 'Robin Dial ft. Ada Vale - Blue Hour', artists: [{ name: 'Robin Dial - Topic' }] },
    { id: 'topic-joint', title: 'Robin Dial & Ada Vale - Blue Hour', artists: [{ name: 'Robin Dial - Topic' }] },
  ],
  colonMissing: [
    rightTrack,
    { id: 'colon-missing', title: 'Robin Dial: Missing Song', artists: [{ name: 'Clara Bay' }] },
  ],
  colonSong: [{ id: 'colon-song', title: 'Love: Part Two', artists: [{ name: 'Robin DialVEVO' }] }],
  colonArtistMissing: [
    rightTrack,
    { id: 'colon-artist-missing', title: 'Unheard: Part Two', artists: [{ name: 'Robin DialVEVO' }] },
  ],
};
let app;
let db;
before(() => {
  db = initDb(':memory:');
  function track(ratingKey, artistName, trackTitle) {
    return { ratingKey, artistName, trackTitle, albumName: 'Synthetic Album', libraryKey: 'one', filePath: `/music/${ratingKey}.flac`, durationMs: 180000 };
  }
  refreshMasterTracks(db, [
    track('version-only', 'Different Title', 'Remastered 2011'),
    track('topic-name', 'Topic', 'Northern Glass'),
    track('wrong-artist', 'Clara Bay', 'Northern Glass'),
    track('same-title', 'Clara Bay', 'Quiet Lake'),
    track('joint-credit', 'Ada Vale & Jules Lane', 'Blue Hour'),
    track('short-credit', 'Robin Dial ft. Jules Lane', 'Coastline'),
    track('right-artist', 'Robin Dial', 'Quiet Lake'),
    track('title-only', 'Clara Bay', 'Morning Echo'),
    track('colon-song', 'Robin Dial', 'Love: Part Two'),
  ]);
  app = express();
  app.use(express.json());
  registerApiMusic(app, {
    db,
    requireUser(req, _res, next) {
      req.session = { user: { username: owner, role: 'user', source: 'plex' } };
      next();
    },
    requireAdmin(_req, res) { res.status(403).end(); },
    loadConfig: () => ({ mediaServer: { type: 'plex' }, plex: {}, smartPlaylist: {} }),
    safeMessage: (err) => String(err?.message || err),
    pushLog() {},
    playlistService: { setGeneratedActive: async () => null },
    youtubeService: {
      isConfigured: () => true,
      parsePlaylistReference: (id) => Object.hasOwn(source, id) ? { id } : null,
      getPlaylist: async (id) => ({ name: id, trackCount: source[id].length }),
      getPlaylistItems: async (id) => ({ total: source[id].length, items: source[id] }),
    },
  });
});
after(() => db?.close());
async function preview(playlistId) {
  const res = await request(app).get('/api/music/import/youtube/preview').query({ playlistId }).expect(200);
  const { matched, unmatched } = res.body;
  return { matched, unmatched };
}
test('a known different artist is not matched by title alone', async () => {
  const { matched, unmatched } = await preview('wrong');
  assert.deepEqual(matched.map((m) => m.ratingKey), []);
  assert.deepEqual(unmatched.map((u) => u.sourceTrackId), ['sample1']);
});
test('exact artist and title still match', async () => {
  const { matched, unmatched } = await preview('right');
  assert.deepEqual(matched.map((m) => [m.ratingKey, m.matchMethod]), [['right-artist', 'artistTitle']]);
  assert.equal(unmatched.length, 0);
});
test('source without artist can still match by title', async () => {
  const { matched, unmatched } = await preview('unknown');
  assert.deepEqual(matched.map((m) => [m.ratingKey, m.matchMethod]), [['title-only', 'title']]);
  assert.equal(unmatched.length, 0);
});

test('a shared featured or joint artist credit still matches', async () => {
  const { matched, unmatched } = await preview('credits');
  assert.deepEqual(matched.map((m) => [m.ratingKey, m.matchMethod]), [
    ['joint-credit', 'artistCredit'],
    ['short-credit', 'artistTitle'],
  ]);
  assert.equal(unmatched.length, 0);
});

test('a known artist is not confused with the uploader or a title suffix', async () => {
  const { matched, unmatched } = await preview('ambiguous');
  assert.deepEqual(matched, []);
  assert.deepEqual(unmatched.map((track) => track.sourceTrackId), ['sample6', 'sample7', 'sample8']);
});

test('Topic channels retain explicit featured and joint credits', async () => {
  // Preview each item separately because imports deduplicate the same library track.
  for (const item of source.topicCredits) {
    source.topicCredit = [item];
    const { matched, unmatched } = await preview('topicCredit');
    assert.deepEqual(matched.map((track) => track.ratingKey), ['joint-credit'], item.id);
    assert.equal(unmatched.length, 0, item.id);
  }
});

test('colon-separated missing tracks retain the title artist rather than the uploader', async () => {
  const { body } = await request(app).post('/api/music/import/youtube')
    .send({ playlistId: 'colonMissing' }).expect(200);
  assert.deepEqual(listImportedPlaylistUnmatched(db, owner, body.playlist.playlistKey)
    .map((track) => [track.artistName, track.title]), [['Robin Dial', 'Missing Song']]);
});

test('a whole colon-containing song title retains its exact channel-artist match', async () => {
  const { matched, unmatched } = await preview('colonSong');
  assert.deepEqual(matched.map((track) => track.ratingKey), ['colon-song']);
  assert.equal(unmatched.length, 0);
});

test('missing colon-containing songs on an artist channel retain that artist and whole title', async () => {
  const { body } = await request(app).post('/api/music/import/youtube')
    .send({ playlistId: 'colonArtistMissing' }).expect(200);
  assert.deepEqual(listImportedPlaylistUnmatched(db, owner, body.playlist.playlistKey)
    .map((track) => [track.artistName, track.title]), [['Robin Dial', 'Unheard: Part Two']]);
});

test('saving a mixed YouTube import leaves the named track missing', async () => {
  const { body } = await request(app).post('/api/music/import/youtube').send({ playlistId: 'mixed' }).expect(200);
  assert.equal(body.importedTrackCount, 1);
  assert.equal(body.unmatchedCount, 1);
  const key = body.playlist.playlistKey;
  assert.deepEqual(getPlaylistTracks(db, owner, key).map((t) => t.ratingKey), ['right-artist']);
  assert.deepEqual(listImportedPlaylistUnmatched(db, owner, key).map((t) => [t.sourceTrackId, t.artistName]), [
    ['sample1', 'Robin Dial'],
  ]);
});

test('refresh removes a previously saved wrong-artist match and keeps the track missing', async () => {
  const playlistKey = 'prior-youtube-import';
  saveUserGeneratedPlaylist(db, owner, {
    playlistKey,
    playlistTitle: 'Prior YouTube import',
    playlistType: 'custom',
    sourceType: 'youtube-playlist',
    sourceRef: 'mixed',
    active: false,
    trackCount: 2,
  });
  setPlaylistTracks(db, owner, playlistKey, [
    { ratingKey: 'wrong-artist', artistName: 'Clara Bay' },
    { ratingKey: 'right-artist', artistName: 'Robin Dial' },
  ]);
  const { body } = await request(app).post('/api/music/playlists/imported-refresh').send({ playlistKey }).expect(200);
  assert.deepEqual([body.trackCount, body.missingCount], [1, 1]);
  assert.deepEqual(getPlaylistTracks(db, owner, playlistKey).map((t) => t.ratingKey), ['right-artist']);
  assert.deepEqual(listImportedPlaylistUnmatched(db, owner, playlistKey).map((t) => t.sourceTrackId), ['sample1']);
});
