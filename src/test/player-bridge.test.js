import test from 'node:test';import assert from 'node:assert/strict';import fs from 'node:fs';import vm from 'node:vm';
test('player navigation lets the clicked announcement dismiss before intercepting its Appearance link',()=>{
 const order=[],handlers={},location={origin:'http://nas.test',href:'http://nas.test/overview',pathname:'/overview',search:'',hash:''},parent={postMessage(message){if(message.type==='curatorr:navigate')order.push(message.path);}},window={parent,top:{}},document={title:'Overview',body:{classList:{contains:()=>true}},querySelector:()=>null,addEventListener(type,fn){handlers[type]=fn;}};
 const source=fs.readFileSync(new URL('../../public/player-bridge.js',import.meta.url),'utf8').replace(/^import[^\n]+\n/gm,'').replace('export {routes};','');vm.runInNewContext(source,{window,document,parent,location,history:{pushState(){},replaceState(){}},installHeaderPlayer(){},URL,Event});
 const link={href:location.origin+'/settings?tab=appearance',target:'',hasAttribute:()=>false,dispatchEvent(event){order.push(event.type);}};
 handlers.click({target:{closest:selector=>selector==='a[href]'?link:null},button:0,preventDefault(){order.push('prevent');},stopImmediatePropagation(){order.push('stop');}});
 assert.deepEqual(order,['curatorr:before-navigate','prevent','stop','/settings?tab=appearance']);
});
