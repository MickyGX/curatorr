import test from 'node:test';
import assert from 'node:assert/strict';
import express from 'express';
import request from 'supertest';
import { uiExperience } from '../ui-experience.js';
const app=express();app.use(uiExperience);app.all('/settings',(req,res)=>res.json(res.locals));
test('UI switch is a presentation cookie and preserves the current page query',async()=>{
 const fresh=await request(app).get('/settings?tab=users');assert.equal(fresh.body.uiNext,true);assert.equal(fresh.body.uiToggleUrl,'/settings?tab=users&ui=classic');assert.equal(fresh.headers['set-cookie'],undefined);
 const classic=await request(app).get('/settings?tab=users&ui=classic');assert.equal(classic.body.uiNext,false);assert.match(classic.headers['set-cookie'][0],/^curatorr_ui=classic;/);assert.match(classic.headers['set-cookie'][0],/HttpOnly/);assert.equal(classic.body.uiToggleUrl,'/settings?tab=users&ui=next');
 const persisted=await request(app).get('/settings').set('Cookie','curatorr_ui=classic');assert.equal(persisted.body.uiNext,false);
 const next=await request(app).get('/settings?ui=next').set('Cookie','curatorr_ui=classic');assert.equal(next.body.uiNext,true);
});
test('invalid values and mutation requests cannot set UI preference or create redirect destinations',async()=>{
 const invalid=await request(app).get('/settings?ui=other');assert.equal(invalid.body.uiNext,true);assert.equal(invalid.headers['set-cookie'],undefined);
 const post=await request(app).post('/settings?ui=classic');assert.equal(post.body.uiNext,true);assert.equal(post.headers['set-cookie'],undefined);assert(post.body.uiToggleUrl.startsWith('/settings?'));
});
