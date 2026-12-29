// Lossless adapter between the refreshed five-step editor and established wizard.
// The wizard remains responsible for rule serialization and starter defaults.
export const starterIds={blank:'blank',favourites:'tmpl_favourites',discovery:'tmpl_discovery',new:'tmpl_new_music_mix',random:'tmpl_random_library',combined:'tmpl_combined',seasonal:'tmpl_seasonal',curatorr:'tmpl_curatorr_settings',crescive:'tmpl_crescive_settings',curative:'tmpl_curative_settings'};
export const starterKey=id=>Object.keys(starterIds).find(k=>starterIds[k]===id)||'blank';
const copy=x=>JSON.parse(JSON.stringify(x));
export function toWizardState(editor){
 const state={...copy(editor.seedWizard||{}),...copy(editor.rules),...copy(editor.filters)};
 Object.assign(state,{playlistTarget:editor.target,startingPointId:starterIds[editor.starter]||'blank',templateId:editor.templateId||'blank',name:editor.name||'',nameManual:Boolean(editor.nameManual),advancedRules:copy(editor.filters.rules||[]),combinedSources:copy(editor.rules.combined?.sources||[]),artworkMode:editor.artwork||'auto',customArtworkAsset:editor.customArtworkAsset||'',preservedArtworkAsset:editor.preservedArtworkAsset||'',customArtworkData:editor.upload||'',importSource:copy(editor.importSource||null),keepImportedSource:editor.keepSource!==false});
 delete state.rules; // track filters use advancedRules in the wizard state.
 return state;
}
export function editorState(ws,rules,filters){
 const editorRules=copy(rules);
 // The established serializer treats some zero bounds as null. Keep the raw
 // zero visible in either editor without changing the serialized rule payload.
 for(const key of Object.keys(editorRules))if(ws[key]===0)editorRules[key]=0;
 return {seedWizard:copy(ws),rules:editorRules,filters:copy(filters),target:ws.playlistTarget||'personal',starter:starterKey(ws.startingPointId),templateId:ws.templateId&&ws.templateId!=='blank'?ws.templateId:null,name:ws.name||'',nameManual:Boolean(ws.nameManual),artwork:ws.artworkMode||'auto',customArtworkAsset:ws.customArtworkAsset||'',preservedArtworkAsset:ws.preservedArtworkAsset||'',upload:ws.customArtworkData||'',importSource:copy(ws.importSource||null),keepSource:ws.keepImportedSource!==false};
}
