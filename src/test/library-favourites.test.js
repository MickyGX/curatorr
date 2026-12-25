import test from 'node:test';import assert from 'node:assert/strict';import {initDb} from '../db.js';import {getLibraryFavourites,includeFavouriteArtists} from '../services/library-favourites.js';import {getLibraryPage} from '../services/library-page.js';import {getAlbumLibraryPage} from '../services/album-library.js';import {getArtistLibraryPage} from '../services/artist-library.js';
test('Plex favourites use the own listener token, configured libraries, correct types and all pages',async()=>{
 const config={plex:{url:'http://plex.test/base',libraries:['7','8']}},session={user:{source:'plex'},plexServerToken:'alice'},calls=[];
 for(const [kind,type]of [['track','10'],['artist','8'],['album','9']]){const result=await getLibraryFavourites(config,session,kind,{fetch:async(url,options)=>{calls.push(url);assert.equal(options.headers['X-Plex-Token'],'alice');assert.equal(options.redirect,'error');assert.equal(url.searchParams.get('type'),type);assert.equal(url.searchParams.get('userRating'),'10');const start=Number(url.searchParams.get('X-Plex-Container-Start'));return Response.json({MediaContainer:{totalSize:2,Metadata:[{type:kind,ratingKey:String(start+1),title:'Title',parentTitle:'Artist',userRating:start?6:10}]}});}});assert.equal(result.length,2);}
 assert.equal(calls.length,12);assert(calls.every(u=>/^\/base\/library\/sections\/[78]\/all$/.test(u.pathname)));
 for(const bad of [{...session,user:{source:'local'}},{...session,previewUserId:'bob'},{...session,plexServerToken:''}])await assert.rejects(getLibraryFavourites(config,bad,'track',{fetch:()=>{throw Error('must not fetch');}}),/Sign in/);
 await assert.rejects(getLibraryFavourites(config,session,'artist',{fetch:async()=>Response.json({MediaContainer:{totalSize:1,Metadata:[]}})}),/incomplete/);
 await assert.rejects(getLibraryFavourites(config,session,'album',{fetch:async()=>new Response('',{status:500})}),/could not be loaded/);
});
test('favourite filters run before search sorting and pagination and include unplayed artists without mixing namesakes',()=>{
 const db=initDb(':memory:');try{const insert=db.prepare('INSERT INTO master_tracks(rating_key,artist_name,album_name,track_title) VALUES(?,?,?,?)');for(let i=0;i<25;i++)insert.run(String(i),'Artist '+i,'Record','Song '+i);insert.run('extra','Other','Record','Other');
 const tracks=Array.from({length:23},(_,i)=>({key:String(i)}));assert.equal(getLibraryPage(db,'alice',{scope:'favourites'},tracks).total,23);assert.equal(getLibraryPage(db,'alice',{scope:'favourites',page:2},tracks).rows.length,3);assert.equal(getLibraryPage(db,'alice',{scope:'favourites'}).total,0);assert.equal(getLibraryPage(db,'alice',{scope:'favourites',q:'Other'},tracks).total,0);
 const albums=[{artist:'ARTIST 0',album:'record'}];const album=getAlbumLibraryPage(db,'alice',{filter:'favourites'},albums);assert.equal(album.total,1);assert.equal(album.rows[0].artist,'Artist 0');assert.equal(getAlbumLibraryPage(db,'alice',{filter:'favourites'}).total,0);
 const profiles=includeFavouriteArtists(db,[{artist_name:'Other',total_plays:99}],[{artist:'Artist 0'},{artist:'Absent from library'}]);assert.deepEqual(profiles,[{artist_name:'Artist 0',total_plays:0,total_skips:0,skip_streak:0}]);assert.equal(getArtistLibraryPage(profiles,{filter:'favourites'}).total,1);assert.equal(getArtistLibraryPage(profiles,{filter:'favourites',q:'Other'}).total,0);
 }finally{db.close();}
});

test('Library routes apply own favourites for each tab and explain unavailable accounts without querying Plex',async()=>{
 const {registerPages}=await import('../routes/pages.js'),db=initDb(':memory:'),original=globalThis.fetch;try{
 db.prepare('INSERT INTO master_tracks(rating_key,artist_name,album_name,track_title) VALUES(?,?,?,?)').run('1','New artist','Record','Song');
 let reads=0;globalThis.fetch=async(url,options)=>{reads++;assert.equal(options.headers['X-Plex-Token'],'alice');const type={8:'artist',9:'album',10:'track'}[new URL(url).searchParams.get('type')];return Response.json({MediaContainer:{size:1,Metadata:[{type,ratingKey:'1',title:type==='artist'?'New artist':'Record',parentTitle:'New artist',userRating:10}]}});};
 const handlers=new Map();registerPages({get:(path,...args)=>handlers.set(path,args.at(-1))},{db,loadConfig:()=>({plex:{url:'http://plex.test',libraries:['7']}}),getActualRole:()=> 'user',getEffectiveRole:()=> 'user'});let result;
 for(const tab of ['tracks','artists','albums']){await handlers.get('/library')({query:{tab,scope:'favourites',filter:'favourites'},session:{user:{username:'alice',source:'plex'},plexServerToken:'alice'}},{locals:{uiNext:true},set(){},render:(view,data)=>result=data});assert.equal(result.favouritesError,'');assert.equal(result[{tracks:'libraryPage',artists:'artistPage',albums:'albumPage'}[tab]].total,1);}
 assert.equal(reads,3);
 for(const tab of ['tracks','artists','albums']){await handlers.get('/library/favourites-playback')({query:{tab},session:{user:{username:'alice',source:'plex'},plexServerToken:'alice'}},{set(){},json:data=>result=data,status(){return this;}});assert.equal(result.tracks.length,1);assert.equal(result.tracks[0].key,'1');}
 assert.equal(reads,6);
 await handlers.get('/library')({query:{tab:'artists',filter:'favourites'},session:{user:{username:'admin',source:'local'}}},{locals:{uiNext:true},set(){},render:(view,data)=>result=data});assert.match(result.favouritesError,/Sign in/);assert.equal(result.artistPage.total,0);assert.equal(reads,6);
 }finally{globalThis.fetch=original;db.close();}
});
