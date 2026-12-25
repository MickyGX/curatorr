import {getLibraryPage} from './library-page.js';
import {getAlbumLibraryPage} from './album-library.js';
import {getArtistLibraryPage} from './artist-library.js';
import {includeFavouriteArtists} from './library-favourites.js';
import {getTopArtists} from '../db.js';
const track=row=>({key:String(row.rating_key),title:row.track_title,artist:row.artist_name,album:row.album_name,duration:row.duration_ms||0,plays:row.total_plays||0,skips:row.total_skips||0});
export function favouritePlayback(db,user,tab,query,favourites,artistTier=()=>null){
 const q={...query,page:1,scope:'favourites',filter:'favourites'};
 const profiles=tab==='artists'?includeFavouriteArtists(db,getTopArtists(db,user,-1),favourites).map(a=>({...a,curatorrTier:artistTier(a)})):[];
 const page=at=>tab==='tracks'?getLibraryPage(db,user,{...q,page:at},favourites):tab==='albums'?getAlbumLibraryPage(db,user,{...q,page:at},favourites):getArtistLibraryPage(profiles,{...q,page:at});
 const first=page(1);if(first.total>5000)throw Error('This selection exceeds the 5,000-track queue limit. Narrow your filters.');
 const rows=[...first.rows];for(let n=2;n<=first.pages;n++)rows.push(...page(n).rows);
 let tracks;
 if(tab==='tracks')tracks=rows.map(track);
 else{
  const items=rows.map(a=>({artist:tab==='artists'?a.artist_name:a.artist,album:a.album}));
  tracks=db.prepare(`SELECT m.rating_key key,m.track_title title,m.artist_name artist,m.album_name album,m.duration_ms duration,COALESCE(s.play_count,0) plays,COALESCE(s.skip_count,0) skips FROM json_each(?) f JOIN master_tracks m ON m.artist_name=json_extract(f.value,'$.artist') COLLATE NOCASE ${tab==='albums'?"AND m.album_name=json_extract(f.value,'$.album') COLLATE NOCASE":''} LEFT JOIN track_stats s ON s.plex_rating_key=m.rating_key AND s.user_plex_id=? ORDER BY CAST(f.key AS INTEGER),m.album_name COLLATE NOCASE,m.file_path,m.rating_key LIMIT 5001`).all(JSON.stringify(items),user);
 }
 if(tracks.length>5000)throw Error('This selection exceeds the 5,000-track queue limit. Narrow your filters.');
 const unique=[...new Map(tracks.filter(t=>/^\d{1,20}$/.test(t.key)).map(t=>[t.key,t])).values()];if(unique.length>5000)throw Error('This selection exceeds the 5,000-track queue limit. Narrow your filters.');
 return {tracks:unique,label:'Favourite '+tab};
}
