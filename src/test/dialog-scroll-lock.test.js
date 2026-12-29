import test from 'node:test';
import assert from 'node:assert/strict';
import vm from 'node:vm';
import {readFileSync} from 'node:fs';
const source=readFileSync(new URL('../../public/modal-a11y.js',import.meta.url),'utf8');
function fixture(next=true){
 const classes=new Set(next?['ui-next']:[]),observers=new Map();
 const overlays=[{display:'none',isConnected:true,contains:()=>false},{display:'none',isConnected:true,contains:()=>false}];
 const body={classList:{contains:k=>classes.has(k),toggle:(k,on)=>on?classes.add(k):classes.delete(k)}};
 const document={body,activeElement:null,querySelectorAll:()=>overlays.filter(e=>e.isConnected),addEventListener:()=>{}};
 class MutationObserver{constructor(fn){this.fn=fn;}observe(target){observers.set(target,this.fn);}}
 vm.runInNewContext(source,{document,MutationObserver,window:{getComputedStyle:e=>({display:e.display}),requestAnimationFrame:()=>{},addEventListener:()=>{}}});
 return {classes,remove:index=>{overlays[index].isConnected=false;observers.get(body)([{addedNodes:[],removedNodes:[overlays[index]]}]);},open:(index,on)=>{overlays[index].display=on?'flex':'none';observers.get(overlays[index])();}};
}
test('B dialogs lock background scrolling until the last stacked overlay closes',()=>{
 const f=fixture();assert(!f.classes.has('b-dialog-open'));
 f.open(0,true);assert(f.classes.has('b-dialog-open'));
 f.open(1,true);f.open(0,false);assert(f.classes.has('b-dialog-open'));
 f.open(1,false);assert(!f.classes.has('b-dialog-open'));
});
test('Classic overlays retain their existing scroll behaviour',()=>{
 const f=fixture(false);f.open(0,true);assert(!f.classes.has('b-dialog-open'));
});

test('Removing a welcome overlay unlocks scrolling without a visibility attribute change',()=>{
 const f=fixture();f.open(0,true);assert(f.classes.has('b-dialog-open'));
 f.remove(0);assert(!f.classes.has('b-dialog-open'));
});