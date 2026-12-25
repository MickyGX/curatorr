import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

function fixture() {
  const listeners = new Map();
  const document = { readyState: 'loading', activeElement: null };
  function element(tag) {
    return {
      tag, children: [], handlers: {}, attributes: {}, isConnected: true,
      appendChild(node) { this.children.push(node); node.parentNode = this; },
      removeChild(node) { this.children.splice(this.children.indexOf(node),1); node.parentNode = null; },
      setAttribute(name,value) { this.attributes[name] = value; },
      addEventListener(name,callback) { this.handlers[name] = callback; },
      focus() { document.activeElement = this; }, select() {},
    };
  }
  document.body = element('body');
  document.createElement = element;
  document.addEventListener = (name,callback) => listeners.set(name,callback);
  document.removeEventListener = name => listeners.delete(name);
  const window = {};
  vm.runInNewContext(fs.readFileSync(new URL('../../public/ui-feedback.js',import.meta.url),'utf8'),{document,window});
  const all = root => [root,...root.children.flatMap(all)];
  const nodes = () => all(document.body);
  const key = (value,shiftKey = false) => listeners.get('keydown')({key:value,shiftKey,preventDefault(){},stopPropagation(){}});
  const click = text => nodes().find(n => n.tag === 'button' && n.textContent === text).handlers.click();
  return {ui:window.CuratorrUI,document,nodes,key,click};
}

test('styled prompt preserves an empty string as a valid reset value', async () => {
  const f = fixture();
  const pending = f.ui.prompt('Name',{defaultValue:'Current',inputLabel:'Playlist name'});
  const input = f.nodes().find(n => n.tag === 'input');
  assert.equal(input.value,'Current');
  assert.equal(input.attributes['aria-label'],'Playlist name');
  assert.equal(f.document.activeElement,input);
  input.value = '';
  f.click('OK');
  assert.equal(await pending,'');
});

test('Cancel and Escape return null without committing a typed value', async () => {
  for (const cancel of ['button','escape']) {
    const f = fixture();
    const pending = f.ui.prompt('Name');
    f.nodes().find(n => n.tag === 'input').value = 'Unsubmitted';
    if (cancel === 'button') f.click('Cancel'); else f.key('Escape');
    assert.equal(await pending,null);
    assert.equal(f.document.body.children.length,0);
  }
});

test('prompt keyboard navigation includes the input and Enter accepts its value', async () => {
  const f = fixture();
  const pending = f.ui.prompt('Name',{defaultValue:'New name'});
  const input = f.document.activeElement;
  f.key('Tab'); assert.equal(f.document.activeElement.textContent,'Cancel');
  f.key('Tab'); assert.equal(f.document.activeElement.textContent,'OK');
  f.key('Tab'); assert.equal(f.document.activeElement,input);
  f.key('Tab',true); assert.equal(f.document.activeElement.textContent,'OK');
  f.key('Tab'); f.key('Enter');
  assert.equal(await pending,'New name');
});

test('confirmation keeps boolean results and destructive actions start on Cancel', async () => {
  const f = fixture();
  const pending = f.ui.confirm('Delete?',{danger:true});
  assert.equal(f.document.activeElement.textContent,'Cancel');
  assert.equal(await f.ui.prompt('Cannot overlap'),null);
  f.click('Cancel');
  assert.equal(await pending,false);
});
