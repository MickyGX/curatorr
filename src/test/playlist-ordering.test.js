import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { sortPlaylistTracksByAnalysis, sortPlaylistTracksByAnalysisAsync } from '../services/playlists.js';

function fixture(seed, count = 35) {
  let x = seed;
  const random = () => ((x = (Math.imul(x, 1664525) + 1013904223) >>> 0) / 2 ** 32);
  return Array.from({ length: count }, (_, i) => ({
    ratingKey: String(i), bpm: random() < .2 ? null : 80 + Math.floor(random() * 12) * 5,
    energy: random() < .2 ? null : Math.floor(random() * 5) / 4,
    camelotKey: ['', 'invalid', ' 8a ', '8B', '9A', '7A', '12B', '1B'][Math.floor(random() * 8)],
    rc: Math.floor(random() * 3), tw: 0, pc: 0, artistName: 'artist' + i % 3, trackTitle: 'song' + i % 4,
  }));
}

// Captured from the previous ordering, including missing/invalid analysis and ties.
const goldens = [{"seed":1,"expected":["10","9","31","0","23","20","1","30","24","14","3","17","34","21","2","15","6","11","32","7","5","16","13","12","4","27","28","29","25","19","22","8","33","18","26"]},{"seed":42,"expected":["31","13","9","24","26","6","12","16","22","10","28","4","33","34","2","3","25","7","5","30","15","20","23","32","19","29","27","21","11","18","14","1","17","8","0"]},{"seed":100,"expected":["2","33","19","18","4","12","26","32","3","6","15","23","24","1","0","30","8","21","16","20","29","13","27","10","17","25","14","22","31","9","7","28","5","11","34"]},{"seed":12345,"expected":["28","1","19","31","23","4","26","9","10","34","30","15","32","8","24","22","13","14","7","33","21","6","27","0","11","20","3","25","12","17","18","5","29","2","16"]}];

describe('cooperative DJ Flow ordering', () => {
  for (const { seed, expected } of goldens) {
    it('preserves established transition and tie ordering for seed ' + seed, async () => {
      const tracks = fixture(seed), original = [...tracks];
      assert.deepEqual(sortPlaylistTracksByAnalysis(tracks, 'djFlow').map(t => t.ratingKey), expected);
      const result = await sortPlaylistTracksByAnalysisAsync(tracks, 'djFlow');
      assert.deepEqual(result.map(t => t.ratingKey), expected);
      assert.deepEqual(tracks, original);
      for (const t of result) assert.equal(t, tracks[Number(t.ratingKey)]);
    });
  }

  it('reads and normalizes each track key once rather than during pair comparisons', () => {
    let reads = 0;
    const tracks = fixture(22, 200).map(t => { const key = t.camelotKey; return { ...t, get camelotKey() { reads++; return key; } }; });
    sortPlaylistTracksByAnalysis(tracks, 'djFlow');
    assert.equal(reads, tracks.length);
  });

  it('keeps health and CSS requests responsive while ordering a large playlist', async () => {
    const tracks = fixture(42, 6000);
    const server = http.createServer((req, res) => res.end(req.url === '/healthz' ? 'ok' : 'body { color: white; }'));
    await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
    let completed = false;
    try {
      const ordering = sortPlaylistTracksByAnalysisAsync(tracks, 'djFlow').then(result => { completed = true; return result; });
      const base = 'http://127.0.0.1:' + server.address().port;
      const health = await fetch(base + '/healthz', { signal: AbortSignal.timeout(2000) });
      assert.equal(await health.text(), 'ok');
      assert.equal(completed, false, 'health must be served before ordering finishes');
      const css = await fetch(base + '/styles-layout.css', { signal: AbortSignal.timeout(2000) });
      assert.match(await css.text(), /color: white/);
      assert.equal(completed, false, 'CSS must be served before ordering finishes');
      const result = await ordering;
      assert.equal(result.length, tracks.length);
      assert.equal(new Set(result.map(t => t.ratingKey)).size, tracks.length);
    } finally {
      server.closeAllConnections();
      await new Promise(resolve => server.close(resolve));
    }
  });
});
