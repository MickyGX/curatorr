import test from 'node:test';import assert from 'node:assert/strict';import {positionPlayerMenu} from '../../public/player-drawer-actions.js';
test('playback menus align their measured right edge with the trigger and flip above bottom rows',()=>{
 const menu={style:{},getBoundingClientRect:()=>({width:206,height:90})},trigger=rect=>({getBoundingClientRect:()=>rect});
 positionPlayerMenu(menu,trigger({right:460,top:18,bottom:50}),{innerWidth:500,innerHeight:800});assert.equal(menu.style.left,'254px');assert.equal(menu.style.top,'56px');
 positionPlayerMenu(menu,trigger({right:370,top:252,bottom:280}),{innerWidth:390,innerHeight:300});assert.equal(menu.style.left,'164px');assert.equal(menu.style.top,'156px');
 positionPlayerMenu(menu,trigger({right:30,top:1,bottom:29}),{innerWidth:390,innerHeight:300});assert.equal(menu.style.left,'8px');assert.equal(menu.style.top,'35px');
});
