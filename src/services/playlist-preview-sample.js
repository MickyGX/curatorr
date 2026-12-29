import {getMasterTracks} from '../db.js';
import {buildPlaylistRatingKeysFromRulesAsync} from './playlists.js';

// Presentation only. The selection comes from the unchanged generation path.
// Reservoir sampling bounds memory and never sorts or mutates that selection.
export function randomPlaylistSample(keys,limit,random=Math.random){
 const size=Math.max(0,Math.min(24,Math.floor(Number(limit)||0))),sample=[];
 if(!size)return sample;
 let seen=0;
 for(const key of new Set(keys)){seen++;if(sample.length<size)sample.push(key);else{const index=Math.floor(random()*seen);if(index<size)sample[index]=key;}}
 return sample;
}
export async function samplePlaylistPreview(db,userId,{rules={},trackFilters=null,limit=12,selfId=''},config={}){
 if(!userId||!Number(limit))return {sampleTracks:[],sampleSelectionCount:0};
 const keys=await buildPlaylistRatingKeysFromRulesAsync(db,userId,{id:selfId,rules,trackFilters},config);
 const selected=randomPlaylistSample(keys,limit),tracks=new Map(getMasterTracks(db).map(t=>[String(t.ratingKey),t]));
 return {sampleSelectionCount:new Set(keys).size,sampleTracks:selected.map(k=>tracks.get(String(k))).filter(Boolean).map(t=>({ratingKey:String(t.ratingKey),title:t.trackTitle||'',artist:t.artistName||'',album:t.albumName||'',art:'/api/music/thumb/album?artist='+encodeURIComponent(t.artistName||'')+'&album='+encodeURIComponent(t.albumName||'')}))};
}
