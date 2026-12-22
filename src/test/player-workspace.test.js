import test from 'node:test';import assert from 'node:assert/strict';import fs from 'node:fs';import vm from 'node:vm';
test('persistent workspace accepts only its same-origin frames and ignores a late page load behind Listening Room',()=>{
 const handlers={},elements=new Map(),identity=JSON.stringify(['alice','plex']),location={origin:'http://curatorr.test',pathname:'/listening-workspace',search:'?path=%2Flistening-room',hash:'',assign(){throw Error('Unexpected leave');},replace(){throw Error('Unexpected redirect');}};
 const element=id=>{if(!elements.has(id))elements.set(id,{hidden:true,style:{},contentWindow:{postMessage(){}},addEventListener(){},setAttribute(name,value){this[name]=value;},getAttribute(name){return this[name]||null;},classList:{toggle(){}}});return elements.get(id);};
 const history={pushState(a,b,path){const u=new URL(path,location.origin);Object.assign(location,{pathname:u.pathname,search:u.search,hash:u.hash});},replaceState(a,b,path){this.pushState(a,b,path);}};
 const document={body:{dataset:{identity},classList:{toggle(){}}},getElementById:element,documentElement:{dataset:{}}};const window={fetch:async()=>{},addEventListener(type,fn){handlers[type]=fn;}};
 let source=fs.readFileSync(new URL('../../public/player-workspace.js',import.meta.url),'utf8').replace(/^import[^\n]+\n/gm,'');vm.runInNewContext(source,{window,document,location,history,URL,URLSearchParams,progressPath:()=>'',createMiniPreferences:()=>({setTrack(){},close(){}}),localStorage:{getItem(){return null;}}});
 const content=element('workspace-content').contentWindow,room=element('workspace-room').contentWindow;
 const send=(data,source=content,origin=location.origin)=>handlers.message({data,source,origin});
 send({type:'curatorr:page',identity,path:'/report',title:'Report'});assert.equal(location.pathname,'/listening-room','inactive content response must not replace current player URL');
 send({type:'curatorr:navigate',path:'https://evil.test/report'});assert.equal(location.pathname,'/listening-room');send({type:'curatorr:navigate',path:'/overview'},{});assert.equal(location.pathname,'/listening-room');send({type:'curatorr:navigate',path:'/overview'},room,'https://evil.test');assert.equal(location.pathname,'/listening-room');
 const state={track:{key:'1',title:'Track',artist:'Artist',album:'Album'},paused:false,position:12,duration:120,seekable:true,canNext:true,shuffle:true,repeat:'one'};
 send({type:'curatorr:state',state},room);assert.equal(element('mini-player').hidden,false,'same bottom controls remain visible inside Listening Room');
 assert.equal(element('mini-shuffle')['aria-pressed'],'true');assert.equal(element('mini-repeat')['aria-label'],'Repeat one');
 send({type:'curatorr:compact',compact:true});assert.equal(element('mini-player').hidden,true,'compact mode hides bottom controls');
 send({type:'curatorr:compact',compact:false});assert.equal(element('mini-player').hidden,false,'expand restores same player');
 send({type:'curatorr:navigate',path:'/overview'});assert.equal(location.pathname,'/overview');assert.equal(element('workspace-room').hidden,true);assert.equal(element('workspace-content').hidden,false);
});
