import test from 'node:test';
import assert from 'node:assert/strict';
import express from 'express';
import request from 'supertest';
import { initDb } from '../db.js';
import { registerApiMusic } from '../routes/api-music.js';

test('artwork resolves large catalogues, keeps strict fallbacks separate, and survives search failures', async t => {
  const db = initDb(':memory:');
  const insert = db.prepare('INSERT INTO master_tracks (rating_key,artist_name,album_name) VALUES (?,?,?)');
  for (let i=0;i<550;i++) insert.run(String(i+1),'Large Catalogue','Earlier Album');
  insert.run('999','Large Catalogue','Later Album');
  insert.run('1000','Artist With Search Failure','Album');
  const originalFetch = globalThis.fetch;
  let source = 'plex';
  const config = () => ({mediaServer:{type:source},plex:{url:'http://plex.test',token:'test',libraries:['1']},jellyfin:{url:'http://jellyfin.test',apiKey:'test'}});
  const app = express(), guard = (req,res,next) => next();
  registerApiMusic(app,{db,requireUser:guard,requireAdmin:guard,loadConfig:config,buildAppApiUrl:(base,p)=>new URL(p,base),buildPlexAuthHeaders:()=>({})});
  const calls=[];
  globalThis.fetch=async input=>{
    const url=new URL(String(input)); calls.push(url.pathname);
    if(url.pathname.includes('/sections/'))throw Error('Library search temporarily unavailable');
    if(url.pathname==='/library/metadata/999')return Response.json({MediaContainer:{Metadata:[{parentThumb:'/library/metadata/90/thumb'}]}});
    if(url.pathname==='/library/metadata/1000')return Response.json({MediaContainer:{Metadata:[{grandparentRatingKey:'80',grandparentTitle:'Artist With Search Failure'}]}});
    if(url.pathname==='/library/metadata/80')return Response.json({MediaContainer:{Metadata:[{title:'Artist With Search Failure',thumb:'/library/metadata/80/thumb'}]}});
    if(['/library/metadata/90/thumb','/library/metadata/80/thumb','/Items/999/Images/Primary'].includes(url.pathname))return new Response('correct-image',{headers:{'Content-Type':'image/jpeg'}});
    return new Response('',{status:404});
  };
  try {
    await t.test('Plex finds the requested album beyond 500 tracks',async()=>{
      const res=await request(app).get('/api/music/thumb/album').query({artist:'Large Catalogue',album:'Later Album'});
      assert.equal(res.status,200);assert(calls.includes('/library/metadata/999'));
      assert.match(res.headers['content-type'],/image\/jpeg/);
    });
    await t.test('a previous artist fallback cannot leak into strict album cards',async()=>{
      const normal=await request(app).get('/api/music/thumb/album').query({artist:'Large Catalogue',album:'Missing Album'});
      assert.equal(normal.status,302);
      const strict=await request(app).get('/api/music/thumb/album').query({artist:'Large Catalogue',album:'Missing Album',noArtistFallback:1});
      assert.equal(strict.status,404);assert.equal(strict.headers.location,undefined);
    });
    await t.test('artist metadata fallback still works when library search throws',async()=>{
      const res=await request(app).get('/api/music/thumb/artist/Artist%20With%20Search%20Failure');
      assert.equal(res.status,200);assert(calls.includes('/library/metadata/80/thumb'));
    });
    await t.test('Jellyfin finds the exact album beyond its first 500 tracks',async()=>{
      source='jellyfin';
      const res=await request(app).get('/api/music/thumb/album').query({artist:'Large Catalogue',album:'Later Album',noArtistFallback:1});
      assert.equal(res.status,200);assert(calls.includes('/Items/999/Images/Primary'));
    });
  } finally {globalThis.fetch=originalFetch;db.close();}
});
