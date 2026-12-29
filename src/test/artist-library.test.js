import test from 'node:test';
import assert from 'node:assert/strict';
import {initDb,getTopArtists,resetArtistSkipStreak} from '../db.js';
import {getArtistLibraryPage} from '../services/artist-library.js';
import {registerPages} from '../routes/pages.js';

const artists=Array.from({length:523},(_,i)=>({artist_name:'Artist '+String(i).padStart(3,'0'),total_plays:i,total_skips:i%3,skip_streak:i%2,curatorrTier:{key:i%2?'belter':'decent',label:i%2?'Belter':'Decent'}}));
test('artist library searches every profile, keeps filters and paginates deterministically',()=>{
 assert.equal(getArtistLibraryPage(artists,{q:'Artist 522'}).rows[0].total_plays,522);
 assert.equal(getArtistLibraryPage(artists,{filter:'belter'}).total,261);
 assert.equal(getArtistLibraryPage(artists,{tier:'belter'}).total,261);
 assert.equal(getArtistLibraryPage(artists,{tier:'decent',filter:'belter'}).total,0);
 assert.equal(getArtistLibraryPage(artists,{tier:'invalid'}).total,523);
 assert.equal(getArtistLibraryPage(artists,{filter:'played'}).total,522);
 assert.equal(getArtistLibraryPage(artists,{filter:'skipped'}).total,artists.filter(a=>a.total_skips>0||a.skip_streak>0).length);
 assert.equal(getArtistLibraryPage(artists,{q:'belter'}).total,261);
 assert.equal(getArtistLibraryPage(artists,{sort:'artist'}).rows[0].artist_name,'Artist 000');
 assert.equal(getArtistLibraryPage(artists,{sort:'streak',direction:'desc'}).rows[0].skip_streak,1);
 assert.equal(getArtistLibraryPage(artists,{sort:'skips',direction:'asc'}).rows[0].total_skips,0);
 assert.equal(getArtistLibraryPage(artists,{sort:'status',direction:'desc'}).rows[0].curatorrTier.key,'belter');
 const last=getArtistLibraryPage(artists,{page:999});assert.equal(last.page,27);assert.equal(last.rows.length,3);
 const invalid=getArtistLibraryPage(artists,{sort:'DROP',direction:'?',filter:'?',page:-1});assert.equal(invalid.sort,'plays');assert.equal(invalid.page,1);assert.equal(invalid.rows[0].total_plays,522);
 assert.equal(getArtistLibraryPage(artists,{q:'100%'}).total,0);assert.equal(getArtistLibraryPage([]).pages,1);
});

test('artist skip reset retains totals, manual exclusions and other listeners',()=>{
 const db=initDb(':memory:');try{
 const add=db.prepare('INSERT INTO artist_stats(artist_name,user_plex_id,play_count,skip_count,consecutive_skips,excluded_from_smart,manually_excluded) VALUES (?,?,?,?,?,?,?)');
 add.run('Artist','alice',10,3,2,1,0);add.run('Artist','bob',40,8,5,1,1);add.run('Manual','alice',4,2,2,1,1);
 resetArtistSkipStreak(db,'alice','Artist');resetArtistSkipStreak(db,'alice','Manual');
 const alice=getTopArtists(db,'alice',-1),bob=getTopArtists(db,'bob',-1)[0];
 assert.equal(alice[0].total_plays,10);assert.equal(alice[0].total_skips,3);assert.equal(alice[0].skip_streak,0);assert.equal(alice[0].excluded,0);assert.equal(alice[1].excluded,1);
 assert.equal(bob.skip_streak,5);assert.equal(bob.total_plays,40);
 }finally{db.close();}
});

function routes(db){const handlers=new Map();registerPages({get:(path,...args)=>handlers.set(path,args.at(-1))},{db,loadConfig:()=>({}),getActualRole:()=> 'user',getEffectiveRole:()=> 'user'});return handlers;}
test('Library renders selected listener artists without the old 500 profile cap',async()=>{
 const db=initDb(':memory:');try{
 const add=db.prepare('INSERT INTO artist_stats(artist_name,user_plex_id,play_count) VALUES (?,?,?)');for(let i=0;i<523;i++)add.run('Artist '+i,'alice',i);add.run('Bob only','bob',1000);
 const handler=routes(db).get('/library');let result;
 await handler({query:{tab:'artists',q:'Artist 522'},session:{user:{username:'alice',source:'plex'}}},{locals:{uiNext:true},render:(view,data)=>{result={view,...data};}});
 assert.equal(result.view,'tracks-b');assert.equal(result.artistPage.total,1);assert.equal(result.artistPage.artistCount,523);assert.equal(result.artistPage.rows[0].total_plays,522);assert.equal(result.libraryTab,'artists');
 await handler({query:{tab:'artists'},session:{user:{username:'bob',source:'plex'}}},{locals:{uiNext:true},render:(view,data)=>{result=data;}});
 assert.deepEqual(result.artistPage.rows.map(a=>a.artist_name),['Bob only']);
 }finally{db.close();}
});

test('legacy links preserve query filters and Classic returns to the matching page',async()=>{
 const db=initDb(':memory:');try{const handlers=routes(db);let location;
 for(const tab of ['tracks','artists']){
 await handlers.get('/'+tab)({query:{q:'A & B',page:'2'},session:{}},{locals:{uiNext:true},redirect:url=>location=url});
 const url=new URL(location,'http://local');assert.equal(url.pathname,'/library');assert.equal(url.searchParams.get('tab'),tab);assert.equal(url.searchParams.get('q'),'A & B');assert.equal(url.searchParams.get('page'),'2');
 await handlers.get('/library')({query:{tab,q:'A & B',ui:'classic'},session:{}},{locals:{uiNext:false},redirect:url=>location=url});
 assert.equal(new URL(location,'http://local').pathname,'/'+tab);assert.equal(new URL(location,'http://local').searchParams.get('ui'),'classic');
 }
 }finally{db.close();}
});
