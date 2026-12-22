import test from 'node:test';import assert from 'node:assert/strict';import fs from 'node:fs';import vm from 'node:vm';
test('player navigation lets the clicked announcement dismiss before intercepting its Appearance link',()=>{
 const order=[],handlers={},location={origin:'http://nas.test',href:'http://nas.test/overview',pathname:'/overview',search:'',hash:''},parent={postMessage(message){if(message.type==='curatorr:navigate')order.push(message.path);}},window={parent,top:{}},document={title:'Overview',body:{classList:{contains:()=>true}},querySelector:()=>null,addEventListener(type,fn){handlers[type]=fn;}};
 const source=fs.readFileSync(new URL('../../public/player-bridge.js',import.meta.url),'utf8').replace(/^import[^\n]+\n/gm,'').replace('export {routes};','');vm.runInNewContext(source,{window,document,parent,location,history:{pushState(){},replaceState(){}},installHeaderPlayer(){},installDrawerQueueActions(){},URL,Event});
 const link={href:location.origin+'/settings?tab=appearance',target:'',hasAttribute:()=>false,dispatchEvent(event){order.push(event.type);}};
 handlers.click({target:{closest:selector=>selector==='a[href]'?link:null},button:0,preventDefault(){order.push('prevent');},stopImmediatePropagation(){order.push('stop');}});
 assert.deepEqual(order,['curatorr:before-navigate','prevent','stop','/settings?tab=appearance']);
});

test('drawer queue choices forward the complete selection and validated mode for all four kinds',()=>{
 const messages=[],handlers={},location={origin:'http://nas.test',href:'http://nas.test/library',pathname:'/library',search:'',hash:''},parent={postMessage:m=>messages.push(m)},document={title:'Library',body:{classList:{contains:()=>true}},querySelector:()=>null,addEventListener(type,fn){handlers[type]=fn;}},window={parent,top:{}};
 const source=fs.readFileSync(new URL('../../public/player-bridge.js',import.meta.url),'utf8').replace(/^import[^\n]+\n/gm,'').replace('export {routes};','');vm.runInNewContext(source,{window,document,parent,location,history:{pushState(){},replaceState(){}},installHeaderPlayer(){},installDrawerQueueActions(){},URL,Event});
 for(const kind of ['track','album','artist','playlist'])for(const mode of ['next','end','unexpected']){const dataset={playerKind:kind,playerKey:'123',playerArtist:'Artist',playerAlbum:'Album',playerMode:mode};let closed=false;const button={dataset,dispatchEvent:event=>{closed=event.type==='curatorr:before-play';}};handlers.click({target:{closest:selector=>selector==='[data-player-kind]'?button:null},preventDefault(){},stopImmediatePropagation(){}});assert.equal(closed,true,'menu dismisses before the bridge consumes the click');assert.deepEqual(JSON.parse(JSON.stringify(messages.at(-1))),{type:'curatorr:play',mode:mode==='unexpected'?'play':mode,selection:{kind,key:'123',artist:'Artist',album:'Album'}});}
});

test('drawer album links are handled by the detail drawer instead of navigating away',()=>{
 const messages=[],handlers={},location={origin:'http://nas.test',href:'http://nas.test/report',pathname:'/report',search:'',hash:''},parent={postMessage:m=>messages.push(m)},document={title:'Report',body:{classList:{contains:()=>true}},querySelector:()=>null,addEventListener(type,fn){handlers[type]=fn;}},window={parent,top:{}};
 const source=fs.readFileSync(new URL('../../public/player-bridge.js',import.meta.url),'utf8').replace(/^import[^\n]+\n/gm,'').replace('export {routes};','');vm.runInNewContext(source,{window,document,parent,location,history:{pushState(){},replaceState(){}},installHeaderPlayer(){},installDrawerQueueActions(){},URL,Event});
 const before=messages.length;handlers.click({target:{closest:selector=>selector==='[data-cur-overview-kind]'?{}:null},preventDefault(){throw Error('Drawer should handle this');},stopImmediatePropagation(){throw Error('Drawer should receive this');}});assert.equal(messages.length,before);
});
