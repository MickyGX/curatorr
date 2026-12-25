import test from 'node:test';
import assert from 'node:assert/strict';
import express from 'express';
import request from 'supertest';
import ejs from 'ejs';
import {fileURLToPath} from 'node:url';
import {usersOverviewPage} from '../../public/users-overview-model.js';
import {registerPages} from '../routes/pages.js';
import {initDb} from '../db.js';

const rows=Array.from({length:45},(_,i)=>({id:'user-'+i,name:'Listener '+String(i).padStart(2,'0'),role:i%2?'user':'guest',plays7d:i,plays30d:45-i,playsAll:i*10,skipRate7d:i/100,skipRate30d:(45-i)/100,skipRateAll:i/100,uniqueArtists:i,uniqueTracks:45-i,playlistTotalCount:i,systemPlaylistCount:45-i,userPlaylistCount:i,lidarrArtistsAdded:i,lidarrAlbumsAdded:45-i,lidarrTracksAdded:i===44?null:i,lastPlayAt:i,lastPlaylistSyncAt:45-i,lastCuratorrLogin:new Date(2020,0,i+1).toISOString()}));
test('Users overview searches every profile, filters roles and pages without changing input',()=>{
 assert.equal(usersOverviewPage(rows,{q:'Listener 44'}).rows[0].id,'user-44');assert.equal(usersOverviewPage(rows,{role:'guest'}).total,23);assert.equal(usersOverviewPage(rows,{q:'GUEST'}).total,23);assert.equal(usersOverviewPage(rows,{page:99}).page,3);assert.equal(usersOverviewPage(rows,{page:99}).rows.length,5);assert.equal(usersOverviewPage(rows,{q:'no match'}).total,0);assert.equal(rows[0].id,'user-0');assert.equal(usersOverviewPage([]).pages,1);
});
test('Users overview retains all period and metric sorts including unknown Lidarr track totals',()=>{
 const top=(sort,period='30d',direction='desc')=>usersOverviewPage(rows,{sort,period,direction}).rows[0].id;
 assert.equal(top('plays','7d'),'user-44');assert.equal(top('plays','30d'),'user-0');assert.equal(top('plays','all'),'user-44');assert.equal(top('skipRate','30d'),'user-0');assert.equal(top('skipRate','all'),'user-44');
 for(const sort of ['artists','playlists','personal','lidarrArtists','recent','signIns'])assert.equal(top(sort),'user-44');
 for(const sort of ['tracks','system','lidarrAlbums','sync'])assert.equal(top(sort),'user-0');assert.equal(top('lidarrTracks'),'user-43');assert.equal(top('user','30d','asc'),'user-0');assert.equal(usersOverviewPage(rows,{period:'invalid'}).period,'30d');
});
test('Users overview endpoint and legacy redirect retain administrator-only authorization',async()=>{
 const db=initDb(':memory:');try{db.prepare('INSERT INTO artist_stats(artist_name,user_plex_id,play_count) VALUES (?,?,?)').run('Artist','listener',3);
 const app=express();app.use((req,res,next)=>{req.session={user:{username:'admin',role:req.get('X-Test-Role')||'user'}};res.locals.uiNext=true;res.render=(view,data)=>res.json({view,data});next();});
 const pass=(req,res,next)=>next(),admin=(req,res,next)=>req.session.user.role==='admin'?next():res.sendStatus(403);
 registerPages(app,{db,loadConfig:()=>({mediaServer:{type:'navidrome'}}),resolveLocalUsers:()=>[{username:'admin',passwordHash:'must-not-leak',salt:'private',role:'admin'}],normalizeIdentityList:values=>values.map(v=>String(v).trim().toLowerCase()).filter(Boolean),loadAdmins:()=>['admin'],loadCoAdmins:()=>[],loadPowerUsers:()=>[],loadGuestUsers:()=>[],loadDisabledUsers:()=>[],getActualRole:req=>req.session.user.role,getEffectiveRole:req=>req.session.user.role,requireUser:pass,requireAdmin:admin,requireWizardComplete:pass,requireUserWizardComplete:pass});
 for(const role of ['user','co-admin']){assert.equal((await request(app).get('/settings/users/overview').set('X-Test-Role',role)).status,403);assert.equal((await request(app).get('/admin/users').set('X-Test-Role',role)).status,403);}
 const result=await request(app).get('/settings/users/overview').set('X-Test-Role','admin');assert.equal(result.status,200);assert.equal(result.body.view,'partials/users-overview-b');assert.equal(result.body.data.usersOverview.plexUsers[0].name,'listener');assert(!result.text.includes('must-not-leak'));assert(!result.text.includes('private'));
 const legacy=await request(app).get('/admin/users').set('X-Test-Role','admin');assert.equal(legacy.status,302);assert.equal(legacy.headers.location,'/settings?tab=users&section=overview');
 }finally{db.close();}
});
test('Users overview safely serializes profile names and retains unknown track accounting',async()=>{
 const file=fileURLToPath(new URL('../views/partials/users-overview-b.ejs',import.meta.url)),html=await ejs.renderFile(file,{usersOverview:{summary:{},plexUsers:[{name:'</script><img src=x>',lidarrTracksAdded:null}]},mediaServerType:'navidrome',jsonForScript:JSON.stringify});
 assert(html.includes('Navidrome'));assert(html.includes(String.fromCharCode(92)+'u003c/script>'));assert(!html.includes('</script><img src=x>'));assert(html.includes('Last 7 days'));assert(html.includes('All time'));
});
