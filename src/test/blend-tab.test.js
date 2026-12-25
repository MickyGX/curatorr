import test from 'node:test';
import assert from 'node:assert/strict';
import ejs from 'ejs';
import {fileURLToPath} from 'node:url';
import {initDb} from '../db.js';
import {registerPages} from '../routes/pages.js';
import {registerApiMusic} from '../routes/api-music.js';

function collect(register,ctx){const handlers=new Map();const app=new Proxy({},{get:(_,method)=>(path,...args)=>{if(method==='get')handlers.set(path,args.at(-1));}});register(app,ctx);return handlers;}
const ctx=db=>({db,loadConfig:()=>({mediaServer:{type:'navidrome'}}),getActualRole:()=> 'user',getEffectiveRole:()=> 'user',resolveLocalUsers:()=>[],normalizeIdentityList:values=>values.map(v=>String(v).toLowerCase())});
function seed(db){const add=db.prepare('INSERT INTO artist_stats(artist_name,user_plex_id,ranking_score,play_count) VALUES (?,?,?,?)');for(const user of ['alice','bob','carol']){add.run('Shared Belter',user,9,10);add.run('Shared Skip',user,1,2);}add.run('Alice Only','alice',7,4);db.exec("INSERT INTO master_tracks(rating_key,track_title,artist_name) VALUES ('shared','Shared Track','Shared Belter')");const track=db.prepare('INSERT INTO track_stats(plex_rating_key,user_plex_id,play_count,tier,tier_weight) VALUES (?,?,?,?,?)');track.run('shared','alice',6,'belter',5);track.run('shared','bob',4,'belter',5);track.run('shared','carol',2,'decent',3);}

test('Blend tab reuses listener comparisons and legacy links preserve Classic access',async()=>{
 const db=initDb(':memory:');try{seed(db);const handlers=collect(registerPages,ctx(db));let result,location;
 await handlers.get('/playlists')({query:{tab:'blend'},session:{user:{username:'alice',source:'navidrome'}}},{locals:{uiNext:true},render:(view,data)=>result={view,...data}});
 assert.equal(result.view,'blend-b');assert.equal(result.currentUserId,'alice');assert.deepEqual(result.blendCarouselUsers.map(u=>u.id).sort(),['bob','carol']);assert(result.blendCarouselUsers.every(u=>u.sharedArtists===2&&u.sharedBelters===1&&u.agreedSkips===1));
 await handlers.get('/blend')({query:{q:'A & B'}},{locals:{uiNext:true},redirect:url=>location=url});const url=new URL(location,'http://local');assert.equal(url.pathname,'/playlists');assert.equal(url.searchParams.get('tab'),'blend');assert.equal(url.searchParams.get('q'),'A & B');
 await handlers.get('/playlists')({query:{tab:'blend',ui:'classic'}},{locals:{uiNext:false},redirect:url=>location=url});assert.equal(location,'/blend?ui=classic');
 await handlers.get('/blend')({query:{},session:{user:{username:'alice',source:'navidrome'}}},{locals:{uiNext:false},render:(view,data)=>result={view,...data}});assert.equal(result.view,'blend');assert.equal(result.currentUserId,'alice');
 }finally{db.close();}
});

test('existing Blend API keeps two/multi-listener scoring, overlap, averaged tracks and empty states',()=>{
 const db=initDb(':memory:');try{seed(db);const handler=collect(registerApiMusic,ctx(db)).get('/api/blend/stats');let result,status;
 const res={json:data=>result=data,status:code=>{status=code;return res;}};
 handler({query:{users:['alice','bob']}},res);assert.equal(result.ok,true);assert.equal(result.sharedArtists,2);assert.equal(result.totalArtists,3);assert.equal(result.sharedBelters,1);assert.equal(result.agreedSkips,1);assert.equal(result.topTracks[0].avg_plays,5);assert.equal(result.compatibilityScore,53);
 handler({query:{users:['alice','bob','carol']}},res);assert.equal(result.sharedArtists,2);assert.equal(result.topTracks[0].avg_plays,4);assert.equal(result.topTracks[0].avg_tier_weight,4.3);
 handler({query:{users:['alice','empty']}},res);assert.equal(result.compatibilityScore,null);assert.equal(result.sharedArtists,0);assert.deepEqual(result.topArtists,[]);assert.deepEqual(result.topTracks,[]);
 handler({query:{users:['alice']}},res);assert.equal(status,400);
 }finally{db.close();}
});

test('B Blend escapes listener identities and exposes all retained summaries and builder handoff',async()=>{
 const file=fileURLToPath(new URL('../views/partials/blend-b-content.ejs',import.meta.url));
 const html=await ejs.renderFile(file,{currentUserId:'alice',currentUserName:'Alice <QA>',blendCarouselUsers:[{id:'bob',name:'Bob <QA>',compatibilityScore:70,sharedArtists:4,sharedBelters:2,agreedSkips:1}]});
 assert(html.includes('Alice &lt;QA&gt;'));assert(html.includes('Bob &lt;QA&gt;'));assert(!html.includes('Bob <QA>'));
 for(const id of ['blend-compat-score','blend-shared-artists','blend-shared-belters','blend-agreed-skips','blend-total-artists','blend-artists-list','blend-tracks-list','blendCreatePlaylistBtn'])assert(html.includes('id="'+id+'"'));
 assert(html.includes('/playlists?scope=generated'));assert(html.includes('aria-current="page"'));
 const empty=await ejs.renderFile(file,{currentUserId:'',currentUserName:'',blendCarouselUsers:[]});assert(empty.includes('Choose a music listener'));assert(empty.includes('No other listeners'));
});
