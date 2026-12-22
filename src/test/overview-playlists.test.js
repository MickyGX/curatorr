import test from 'node:test';
import assert from 'node:assert/strict';
import {initDb} from '../db.js';
import {getPopularPlaylists,getOverviewPlaylist} from '../services/overview-playlists.js';
import {getLibraryPage,getLibraryTrack} from '../services/library-page.js';
test('popular playlists sum the selected listener track plays and preserve owner, active and tie rules',()=>{
 const db=initDb(':memory:');try{
 const playlist=db.prepare('INSERT INTO user_generated_playlists(user_plex_id,playlist_key,playlist_title,active) VALUES (?,?,?,?)'),track=db.prepare('INSERT INTO playlist_tracks(user_plex_id,playlist_key,rating_key) VALUES (?,?,?)'),stat=db.prepare('INSERT INTO track_stats(user_plex_id,plex_rating_key,play_count) VALUES (?,?,?)');
 for(const [owner,key,title,active]of [['owner','a','A mix',1],['owner','b','B mix',1],['owner','c','C mix',1],['owner','off','Disabled',0],['other','private','Private',1]])playlist.run(owner,key,title,active);
 for(const [owner,key,rating]of [['owner','a','one'],['owner','a','two'],['owner','b','three'],['owner','c','three'],['owner','off','one'],['other','private','one']])track.run(owner,key,rating);
 stat.run('listener','one',10);stat.run('listener','two',5);stat.run('listener','three',3);stat.run('other','three',999);
 assert.deepEqual(getPopularPlaylists(db,'owner','listener').map(p=>[p.key,p.trackPlays,p.heardTracks]),[['a',15,2],['b',3,1],['c',3,1]]);
 assert.deepEqual(getPopularPlaylists(db,'owner','missing'),[]);assert.deepEqual(getPopularPlaylists(db,'owner',''),[]);
 assert.equal(getOverviewPlaylist(db,'owner','private','listener'),null);
 }finally{db.close();}
});
test('same-page stored playlist cards paginate all tracks in source order without cross-owner results',()=>{
 const db=initDb(':memory:');try{
 db.prepare('INSERT INTO user_generated_playlists(user_plex_id,playlist_key,playlist_title) VALUES (?,?,?)').run('owner','mix','Mix');
 const add=db.prepare('INSERT INTO playlist_tracks(user_plex_id,playlist_key,rating_key,source_position) VALUES (?,?,?,?)');for(let i=0;i<205;i++)add.run('owner','mix',String(i),i);
 const first=getOverviewPlaylist(db,'owner','mix','listener'),second=getOverviewPlaylist(db,'owner','mix','listener',2),last=getOverviewPlaylist(db,'owner','mix','listener',999);
 assert.equal(first.total,205);assert.equal(first.tracks.length,100);assert.equal(first.nextPage,2);assert.equal(first.tracks[0].key,'0');assert.equal(second.tracks[0].key,'100');assert.equal(last.tracks.length,5);assert.equal(last.page,3);assert.equal(last.nextPage,null);
 assert.equal(getOverviewPlaylist(db,'other','mix','listener'),null);assert.equal(db.prepare('SELECT COUNT(*) n FROM playlist_tracks').get().n,205);
 }finally{db.close();}
});
test('canonical track cards and Library use identical stored metadata and listener counters',()=>{
 const db=initDb(':memory:');try{
 db.prepare('INSERT INTO master_tracks(rating_key,track_title,artist_name,album_name,genres,duration_ms) VALUES (?,?,?,?,?,?)').run('one','Track','Artist','Album','["Rock"]',120000);
 db.prepare('INSERT INTO track_stats(user_plex_id,plex_rating_key,play_count,skip_count,manually_included) VALUES (?,?,?,?,?)').run('alice','one',7,2,1);
 db.prepare('INSERT INTO track_stats(user_plex_id,plex_rating_key,play_count) VALUES (?,?,?)').run('bob','one',999);
 db.prepare('INSERT INTO track_enrichment(rating_key,bpm,camelot_key,energy) VALUES (?,?,?,?)').run('one',108,'7A',0.7);
 const card=getLibraryTrack(db,'alice','one');assert.deepEqual(card,getLibraryPage(db,'alice').rows[0]);assert.equal(card.total_plays,7);assert.equal(card.force_included,1);assert.equal(card.genres,'["Rock"]');assert.equal(card.bpm,108);
 assert.equal(getLibraryTrack(db,'missing','one').total_plays,0);assert.equal(getLibraryTrack(db,'alice','unknown'),undefined);
 }finally{db.close();}
});

test('drawer endpoints require sign-in and ignore attempts to read another listener or owner',async()=>{
 const [{default:express},{default:request},{registerPages}]=await Promise.all([import('express'),import('supertest'),import('../routes/pages.js')]);
 const db=initDb(':memory:');try{
  db.prepare('INSERT INTO master_tracks(rating_key,track_title) VALUES (?,?)').run('one','One');
  db.prepare('INSERT INTO track_stats(user_plex_id,plex_rating_key,play_count) VALUES (?,?,?)').run('alice','one',7);db.prepare('INSERT INTO track_stats(user_plex_id,plex_rating_key,play_count) VALUES (?,?,?)').run('bob','one',999);
  db.prepare('INSERT INTO user_generated_playlists(user_plex_id,playlist_key,playlist_title) VALUES (?,?,?)').run('alice','mine','Mine');db.prepare('INSERT INTO user_generated_playlists(user_plex_id,playlist_key,playlist_title) VALUES (?,?,?)').run('bob','private','Private');
  const app=express();app.use((req,res,next)=>{req.session={user:req.get('X-User')?{username:req.get('X-User'),role:'user'}:null};res.locals.uiNext=true;res.render=(view,data)=>res.json({view,data});next();});
  const pass=(req,res,next)=>next(),requireUser=(req,res,next)=>req.session.user?next():res.sendStatus(401);
  registerPages(app,{db,loadConfig:()=>({}),getActualRole:()=> 'user',getEffectiveRole:()=> 'user',requireUser,requireAdmin:pass,requireWizardComplete:pass,requireUserWizardComplete:pass});
  assert.equal((await request(app).get('/library/track-card/one')).status,401);assert.equal((await request(app).get('/api/music/playlists/overview-card?playlistKey=mine')).status,401);
  const card=await request(app).get('/library/track-card/one?user=bob').set('X-User','alice');assert.equal(card.status,200);assert.equal(card.body.data.t.total_plays,7);assert.equal(card.body.data.name,'alice');assert.equal(card.headers['cache-control'],'no-store');
  const own=await request(app).get('/api/music/playlists/overview-card?playlistKey=mine&user=bob').set('X-User','alice');assert.equal(own.status,200);assert.equal(own.body.playlist.title,'Mine');
  assert.equal((await request(app).get('/api/music/playlists/overview-card?playlistKey=private&user=bob').set('X-User','alice')).status,404);
 }finally{db.close();}
});

test('six popular playlists have bounded owner-scoped cover candidates with stored artwork preferred',()=>{
 const db=initDb(':memory:');try{
  const playlist=db.prepare('INSERT INTO user_generated_playlists(user_plex_id,playlist_key,playlist_title,artwork_mode,custom_artwork_asset) VALUES (?,?,?,?,?)');
  const master=db.prepare('INSERT INTO master_tracks(rating_key,track_title,artist_name,album_name) VALUES (?,?,?,?)'),track=db.prepare('INSERT INTO playlist_tracks(user_plex_id,playlist_key,rating_key) VALUES (?,?,?)'),stat=db.prepare('INSERT INTO track_stats(user_plex_id,plex_rating_key,play_count) VALUES (?,?,?)');
  for(let i=0;i<8;i++){const key=String(i);playlist.run('owner',key,'Mix '+i,i===0?'custom':'auto',i===0?'cover.webp':'');master.run(key,'Track','Artist','Album '+i);track.run('owner',key,key);stat.run('listener',key,100-i);}
  master.run('private','Track','Private','Private album');track.run('other','0','private');
  const result=getPopularPlaylists(db,'owner','listener');assert.equal(result.length,6);assert.equal(result[0].artworkLimit,1);assert.equal(result[0].artworkCandidates[0],'/api/music/playlists/artwork/cover.webp');
  assert(result.every(p=>p.artworkCandidates.length<=13));assert(!result.some(p=>p.artworkCandidates.some(url=>url.includes('Private'))));assert(result[1].artworkCandidates[0].includes('Album%201'));
 }finally{db.close();}
});
