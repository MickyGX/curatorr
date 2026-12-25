import test from 'node:test';import assert from 'node:assert/strict';import fs from 'node:fs';import vm from 'node:vm';
test('player navigation lets the clicked announcement dismiss before intercepting its Appearance link',()=>{
 const order=[],handlers={},location={origin:'http://nas.test',href:'http://nas.test/overview',pathname:'/overview',search:'',hash:''},parent={postMessage(message){if(message.type==='curatorr:navigate')order.push(message.path);}},window={parent,top:{},addEventListener(type,fn){handlers['window:'+type]=fn;}},document={documentElement:{dataset:{}},title:'Overview',body:{classList:{contains:()=>true}},querySelector:()=>null,addEventListener(type,fn){handlers[type]=fn;}};
 const source=fs.readFileSync(new URL('../../public/player-bridge.js',import.meta.url),'utf8').replace(/^import[^\n]+\n/gm,'').replace('export {routes};','');vm.runInNewContext(source,{window,document,parent,location,history:{pushState(){},replaceState(){}},installHeaderPlayer(){},installDrawerQueueActions(){},URL,Event});
 const link={href:location.origin+'/settings?tab=appearance',target:'',hasAttribute:()=>false,dispatchEvent(event){order.push(event.type);}};
 handlers.click({target:{closest:selector=>selector==='a[href]'?link:null},button:0,preventDefault(){order.push('prevent');},stopImmediatePropagation(){order.push('stop');}});
 assert.deepEqual(order,['curatorr:before-navigate','prevent','stop','/settings?tab=appearance']);
});

test('drawer queue choices forward the complete selection and validated mode for all four kinds',()=>{
 const messages=[],handlers={},location={origin:'http://nas.test',href:'http://nas.test/library',pathname:'/library',search:'',hash:''},parent={postMessage:m=>messages.push(m)},document={documentElement:{dataset:{}},title:'Library',body:{classList:{contains:()=>true}},querySelector:()=>null,addEventListener(type,fn){handlers[type]=fn;}},window={parent,top:{},addEventListener(type,fn){handlers['window:'+type]=fn;}};
 const source=fs.readFileSync(new URL('../../public/player-bridge.js',import.meta.url),'utf8').replace(/^import[^\n]+\n/gm,'').replace('export {routes};','');vm.runInNewContext(source,{window,document,parent,location,history:{pushState(){},replaceState(){}},installHeaderPlayer(){},installDrawerQueueActions(){},URL,Event});
 for(const kind of ['track','album','artist','playlist'])for(const mode of ['next','end','shuffle','unexpected']){const dataset={playerKind:kind,playerKey:'123',playerArtist:'Artist',playerAlbum:'Album',playerMode:mode};let closed=false;const button={dataset,dispatchEvent:event=>{closed=event.type==='curatorr:before-play';}};handlers.click({target:{closest:selector=>selector==='[data-player-kind]'?button:null},preventDefault(){},stopImmediatePropagation(){}});assert.equal(closed,true,'menu dismisses before the bridge consumes the click');assert.deepEqual(JSON.parse(JSON.stringify(messages.at(-1))),{type:'curatorr:play',mode:mode==='unexpected'?'play':mode,selection:{kind,key:'123',artist:'Artist',album:'Album'}});}
});

test('drawer album links are handled by the detail drawer instead of navigating away',()=>{
 const messages=[],handlers={},location={origin:'http://nas.test',href:'http://nas.test/report',pathname:'/report',search:'',hash:''},parent={postMessage:m=>messages.push(m)},document={documentElement:{dataset:{}},title:'Report',body:{classList:{contains:()=>true}},querySelector:()=>null,addEventListener(type,fn){handlers[type]=fn;}},window={parent,top:{},addEventListener(type,fn){handlers['window:'+type]=fn;}};
 const source=fs.readFileSync(new URL('../../public/player-bridge.js',import.meta.url),'utf8').replace(/^import[^\n]+\n/gm,'').replace('export {routes};','');vm.runInNewContext(source,{window,document,parent,location,history:{pushState(){},replaceState(){}},installHeaderPlayer(){},installDrawerQueueActions(){},URL,Event});
 const before=messages.length;handlers.click({target:{closest:selector=>selector==='[data-cur-overview-kind]'?{}:null},preventDefault(){throw Error('Drawer should handle this');},stopImmediatePropagation(){throw Error('Drawer should receive this');}});assert.equal(messages.length,before);
});

test('rating bridge sends complete selections and receives parent changes without echoing or trusting other windows',()=>{
 const messages=[],handlers={},received=[],location={origin:'http://nas.test',href:'http://nas.test/library',pathname:'/library',search:'',hash:''},parent={postMessage:m=>messages.push(m)},document={documentElement:{dataset:{}},title:'Library',body:{classList:{contains:()=>true}},querySelector:()=>null,addEventListener(type,fn){handlers[type]=fn;}},window={parent,top:{},addEventListener(type,fn){handlers['window:'+type]=fn;},dispatchEvent(event){received.push(event.detail);handlers['window:'+event.type]?.(event);}};
 class CustomEvent{constructor(type,init){this.type=type;this.detail=init.detail;}}
 const source=fs.readFileSync(new URL('../../public/player-bridge.js',import.meta.url),'utf8').replace(/^import[^\n]+\n/gm,'').replace('export {routes};','');vm.runInNewContext(source,{window,document,parent,location,history:{pushState(){},replaceState(){}},installHeaderPlayer(){},installDrawerQueueActions(){},URL,Event,CustomEvent});
 const detail={kind:'album',artist:'Name',album:'Record',preferences:{rating:4,favourite:false}};
 handlers['window:curatorr:rating-changed']({detail});assert.deepEqual(JSON.parse(JSON.stringify(messages.at(-1))),{type:'curatorr:rating-changed',...detail});const count=messages.length;
 const data={type:'curatorr:rating-changed',...detail};handlers['window:message']({origin:location.origin,source:parent,data});assert.equal(received.length,1);assert.equal(received[0].relayed,true);assert.equal(messages.length,count,'parent notification must not echo');
 handlers['window:message']({origin:'http://other.test',source:parent,data});handlers['window:message']({origin:location.origin,source:{},data});assert.equal(received.length,1);
});
