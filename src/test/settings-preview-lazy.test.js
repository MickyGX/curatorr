import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

test('hidden Settings previews do not calculate until visible and start only once',()=>{
  const observers=[];
  class IntersectionObserver {
    constructor(callback){this.callback=callback;observers.push(this);}
    observe(element){this.element=element;}
    disconnect(){this.disconnected=true;}
  }
  const window={};
  vm.runInNewContext(fs.readFileSync(new URL('../../public/settings-preview-lazy.js',import.meta.url),'utf8'),{window,IntersectionObserver});
  let calls=0;
  window.CuratorrSettingsPreview.whenVisible(null,()=>calls++);
  assert.equal(observers.length,0);
  const control={};
  window.CuratorrSettingsPreview.whenVisible(control,()=>calls++);
  assert.equal(calls,0);assert.equal(observers[0].element,control);
  observers[0].callback([{isIntersecting:false}]);assert.equal(calls,0);
  observers[0].callback([{isIntersecting:true}]);assert.equal(calls,1);assert(observers[0].disconnected);
});
