import test from 'node:test';
import assert from 'node:assert/strict';
import express from 'express';
import request from 'supertest';
import { initDb } from '../db.js';
import { registerSettings } from '../routes/settings.js';

test('library snapshot counts are fetched on demand with Settings permissions', async () => {
  const db = initDb(':memory:');
  try {
    db.prepare('INSERT INTO master_tracks(rating_key,artist_name) VALUES (?,?)').run('one','Artist');
    db.prepare('INSERT INTO master_tracks(rating_key,artist_name) VALUES (?,?)').run('two','Artist');
    let queries = 0;
    const app = express();
    const guard = (req,res,next) => ['admin','co-admin'].includes(req.get('X-Test-Role')) ? next() : res.sendStatus(403);
    registerSettings(app, {
      db: { prepare(sql) { queries++; return db.prepare(sql); } },
      requireUser: guard, requireAdmin: guard, requireSettingsAdmin: guard,
    });
    assert.equal(queries,0);
    for (const role of ['user','guest','']) {
      assert.equal((await request(app).get('/settings/library-snapshot').set('X-Test-Role',role)).status,403);
    }
    assert.equal(queries,0);
    for (const role of ['admin','co-admin']) {
      const response = await request(app).get('/settings/library-snapshot').set('X-Test-Role',role);
      assert.equal(response.status,200);
      assert.equal(response.headers['cache-control'],'no-store');
      assert.deepEqual(response.body,{tracks:2,artists:1});
    }
    assert.equal(queries,2);
  } finally { db.close(); }
});
