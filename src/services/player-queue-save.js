import {randomUUID} from 'node:crypto';
import {saveUserGeneratedPlaylist,setPlaylistTracks} from '../db.js';
export function savePlayerQueue(db,user,{name,keys},allowed=[]) {
 const title=String(name||'').trim();
 if(!title||title.length>100||!Array.isArray(keys)||!keys.length||keys.length>5000||keys.some(k=>typeof k!=='string'||!/^\d{1,20}$/.test(k)))throw new TypeError('Use a name of up to 100 characters and a queue of 1–5,000 library tracks.');
 if(db.prepare('SELECT 1 FROM user_generated_playlists WHERE user_plex_id=? AND playlist_title=? COLLATE NOCASE').get(user,title))throw new TypeError('You already have a playlist with this name. Choose another name; nothing was overwritten.');
 const unique=[...new Set(keys)],stmt=db.prepare('SELECT * FROM master_tracks WHERE rating_key=?');
 const tracks=unique.map(key=>stmt.get(key));
 if(tracks.some(t=>!t||t.library_key&&allowed.length&&!allowed.includes(String(t.library_key))))throw new TypeError('The queue contains tracks outside the stored music library.');
 const playlistKey='queue-'+randomUUID(),clean=s=>String(s||'').replace(/[\r\n]/g,' ');
 const sourceContent='#EXTM3U\n'+tracks.map(t=>'#EXTINF:'+Math.round(t.duration_ms/1000)+','+clean(t.artist_name)+' - '+clean(t.track_title)+'\n'+clean(t.file_path||'/library/metadata/'+t.rating_key)).join('\n');
 db.transaction(()=>{
  saveUserGeneratedPlaylist(db,user,{playlistKey,playlistType:'custom',playlistTitle:title,sourceType:'m3u-file',sourceRef:playlistKey,sourceTitle:title,sourceOwner:user,sourceContent,sourceFilename:'listening-room-queue.m3u',importedSyncPeriod:'disabled',audience:'personal',active:false,backupOnly:true,trackCount:tracks.length,lastBuiltAt:Date.now()});
  setPlaylistTracks(db,user,playlistKey,tracks.map(t=>({ratingKey:t.rating_key,artistName:t.artist_name,trackTitle:t.track_title,albumName:t.album_name,durationMs:t.duration_ms,filePath:t.file_path})));
 })();
 return {key:playlistKey,title,tracks:tracks.length,duplicatesRemoved:keys.length-tracks.length,localOnly:true};
}
