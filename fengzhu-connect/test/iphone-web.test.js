const { test } = require('node:test');
const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const fs = require('node:fs');
const os = require('node:os');
const pathFs = require('node:path');
const WebSocket = require('ws');
const sodium = require('libsodium-wrappers-sumo');
const { encryptJson, decryptJson } = require('../src/crypto');
const { webSocketTarget } = require('../src/iphone-web');
const { DirectHistory } = require('../src/direct-history');
const { fixture, threadId, initialMessage } = require('./fixtures/iphone-web');

function socket(url, origin) {
  const ws = new WebSocket(url, { origin });
  const closed = new Promise((resolve) => ws.once('close', resolve));
  ws.on('error', () => {});
  const opened = new Promise((resolve, reject) => { ws.once('open', resolve); ws.once('error', reject); });
  return { ws, closed, opened };
}

test('the one-scan link uses a fragment, serves only bundled files, and requires the exact socket origin', async (t) => {
  const env = await fixture(); t.after(() => env.close());
  const offer = await env.hub.offerSafari();
  const url = new URL(offer.payload); const hash = new URLSearchParams(url.hash.slice(1));
  assert.equal(offer.client, 'safari');
  assert.equal(offer.singleScan, true); assert.equal(env.hub.session.peer, undefined);
  assert.equal(url.origin, 'https://khlink-safari-test.trycloudflare.com');
  assert.equal(url.pathname, '/khlink/web/'); assert.equal(url.search, '');
  assert.equal(hash.get('pc'), env.pcId);
  assert.equal(Buffer.from(hash.get('key'), 'base64url').length, 32);
  assert.deepEqual(env.paired, [], 'preparing a code must not switch the active relay');
  const root = env.tunnel.origin;
  const home = await fetch(root + url.pathname);
  assert.equal(home.status, 200);
  assert.match(await home.text(), /iPhone 网页版/);
  assert.match(home.headers.get('content-security-policy'), /frame-ancestors 'none'/);
  assert.match(home.headers.get('cache-control'), /no-store/);
  assert.equal(home.headers.get('referrer-policy'), 'no-referrer');
  assert.equal((await fetch(root + url.pathname, { method: 'HEAD' })).status, 200);
  const scripts = ['app.mjs', 'client.mjs', 'protocol.mjs', 'sodium.js', 'sodium-wrapper.js'];
  for (const file of scripts) {
    const res = await fetch(root + url.pathname + file, { method: 'HEAD' });
    assert.equal(res.status, 200); assert.match(res.headers.get('content-type'), /javascript/);
  }
  for (const route of ['/config.json', '/khlink/web/%2e%2e/%2e%2e/config.json', '/status', '/khlink/web/?token=bad']) {
    assert.equal((await fetch(root + route)).status, 404);
  }
  assert.equal(webSocketTarget({ url: '/khlink/web/socket/' + offer.id, headers: { origin: url.origin } }, url.origin), offer.id);
  assert.equal(webSocketTarget({ url: '/khlink/web/socket/' + offer.id + '?key=redacted', headers: { origin: url.origin } }, url.origin), null);
  const wrongOrigin = socket(root.replace('http', 'ws') + '/khlink/web/socket/' + offer.id, 'https://elsewhere.invalid');
  await assert.rejects(wrongOrigin.opened); await wrongOrigin.closed;
  assert.equal(env.hub.connected, false);
});

test('browser encryption and chunking interoperate with the connector; scan, resume, and revoke', async (t) => {
  const env = await fixture(); t.after(() => env.close());
  const { parseInvitation, codec, FrameReader, packets } = await import('../src/iphone-web/protocol.mjs');
  const offer = await env.hub.offerSafari();
  const invite = parseInvitation(new URL(offer.payload).hash);
  const broker = codec(sodium, invite.key);
  const key = Buffer.from(invite.key, 'base64url').toString('base64');
  const device = crypto.randomUUID();
  const helloId = crypto.randomUUID();
  const payload = { id: invite.id, deviceId: device };
  const hello = { id: helloId, kind: 'direct.hello', ...broker.seal('direct.hello', null, helloId, payload) };
  assert.deepEqual(decryptJson(key, hello), payload);
  assert.throws(() => broker.open('direct.resume', null, hello));
  const root = env.tunnel.origin;
  const wsRoot = root.replace('http', 'ws');
  const path = '/khlink/web/socket/';
  const old = socket(wsRoot + '/khlink/' + invite.id); await old.opened;
  old.ws.send(JSON.stringify(hello)); await old.closed;
  assert.equal(env.hub.connected, false, 'the native endpoint must not consume Safari codes');
  const wrong = socket(wsRoot + path + invite.id, root); await wrong.opened;
  const wrongKey = crypto.randomBytes(32).toString('base64');
  wrong.ws.send(JSON.stringify({ id: helloId, kind: 'direct.hello', ...encryptJson(wrongKey, 'direct.hello', null, helloId, payload) }));
  await wrong.closed; assert.equal(env.hub.status().status, 'waiting');

  function next(ws, kind) {
    const reader = new FrameReader();
    return new Promise((resolve) => {
      const receive = (raw) => {
        const frame = reader.read(raw.toString());
        if (frame?.kind === kind) { ws.off('message', receive); resolve(broker.open(kind, frame.threadId, frame)); }
      };
      ws.on('message', receive);
    });
  }
  const browser = socket(wsRoot + path + invite.id, root); await browser.opened;
  const welcome = next(browser.ws, 'direct.welcome'); browser.ws.send(JSON.stringify(hello));
  assert.equal((await welcome).pcId, env.pcId);
  assert.equal(env.hub.connected, true); assert.equal(env.hub.resume.port, null);
  assert.equal(env.hub.status().payload, undefined);
  assert.equal(env.pairs.get(device).client, 'safari');

  const request = { requestId: crypto.randomUUID(), path: '/api/v2/history/threads/' + threadId + '/items?limit=30' };
  const requestId = crypto.randomUUID(); const response = next(browser.ws, 'direct.response');
  browser.ws.send(JSON.stringify({ id: requestId, kind: 'direct.request', ...broker.seal('direct.request', null, requestId, request) }));
  const received = await response;
  assert.equal(received.requestId, request.requestId);
  assert.equal(broker.open('history.item', threadId, received.result.items[0]).text, initialMessage);
  const sample = JSON.stringify({ text: '中文📱'.repeat(6000) });
  const assembler = new FrameReader(); const parts = packets(sample);
  assert.equal(parts.reduce((_, part) => assembler.read(part), null).text, JSON.parse(sample).text);
  assert.throws(() => new FrameReader().read(parts[1]), /分片顺序/);
  browser.ws.close(); await browser.closed;
  const again = socket(wsRoot + path + 'resume', root); await again.opened;
  const resume = next(again.ws, 'direct.welcome');
  const id = crypto.randomUUID();
  again.ws.send(JSON.stringify({ v: 1, id, deviceId: device, kind: 'direct.resume',
    ...broker.seal('direct.resume', null, id, { pcId: env.pcId, deviceId: device, sentAt: Date.now() }),
  }));
  assert.equal((await resume).pcId, env.pcId);
  const goodbye = crypto.randomUUID();
  again.ws.send(JSON.stringify({ id: goodbye, kind: 'direct.goodbye', ...broker.seal('direct.goodbye', null, goodbye, {}) }));
  await again.closed;
  assert.equal(env.pairs.get(device), null);
  assert.equal(env.hub.connected, false);
});

test('an old QR cannot connect after a new Safari invitation is generated', { timeout: 5000 }, async (t) => {
  const env = await fixture(); t.after(() => env.close());
  const prior = await env.hub.offerSafari();
  const active = await env.hub.offerSafari();
  assert.notEqual(prior.id, active.id);
  const invite = new URLSearchParams(new URL(prior.payload).hash.slice(1));
  const key = Buffer.from(invite.get('key'), 'base64url').toString('base64');
  const old = socket(env.tunnel.origin.replace('http', 'ws') + '/khlink/web/socket/' + prior.id, env.tunnel.origin);
  await old.opened;
  const id = crypto.randomUUID();
  old.ws.send(JSON.stringify({ id, kind: 'direct.hello', ...encryptJson(key, 'direct.hello', null, id, { id: prior.id, deviceId: crypto.randomUUID() }) }));
  await old.closed;
  assert.equal(env.hub.status().id, active.id);
  assert.equal(env.config.directOnly, false);
});

test('Safari history keeps the text frame bounded without changing Android history', async (t) => {
  const env = await fixture(); t.after(() => env.close());
  const directory = fs.mkdtempSync(pathFs.join(os.tmpdir(), 'khlink-iphone-history-'));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  const accountKey = crypto.randomBytes(32).toString('base64');
  const pairKey = crypto.randomBytes(32).toString('base64');
  const history = new DirectHistory(directory, { accountKey, deviceId: env.pcId });
  const route = '/api/v2/history/threads/' + threadId + '/items';
  const value = { type: 'agentMessage', text: '长'.repeat(20000), images: ['not-sent-to-browser'] };
  const id = 'test-item';
  await history.put(route, { items: [{ id, order: 1, ...encryptJson(accountKey, 'history.item', threadId, id, value) }] });
  const browser = await history.get(route, pairKey, { textOnly: true });
  const native = await history.get(route, pairKey);
  const open = (entry) => decryptJson(pairKey, { ...entry.items[0], kind: 'history.item', threadId });
  assert.deepEqual(open(browser), { type: value.type, text: value.text.slice(0, 16000), truncated: true });
  assert.deepEqual(open(native), value);
});
