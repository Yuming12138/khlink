const fs = require('node:fs');
const path = require('node:path');

const WEB_PATH = '/khlink/web/';
const WEB_SOCKET_PATH = `${WEB_PATH}socket/`;
const TUNNEL_HOST = /^[a-z0-9-]{1,80}$/;
const WEB_TARGET = /^(?:resume|[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12})$/;
const JS = 'text/javascript; charset=utf-8';
const webDir = path.join(__dirname, 'iphone-web');
const sodiumWrapper = require.resolve('libsodium-wrappers-sumo');
const sodiumCore = require.resolve('libsodium-sumo', { paths: [path.dirname(sodiumWrapper)] });

// An explicit list, not a filesystem mount: the tunnel must never serve local
// control endpoints, configuration, histories, or arbitrary connector files.
const assets = new Map([
  [WEB_PATH, [path.join(webDir, 'index.html'), 'text/html; charset=utf-8']],
  [`${WEB_PATH}style.css`, [path.join(webDir, 'style.css'), 'text/css; charset=utf-8']],
  ...['app.mjs', 'client.mjs', 'protocol.mjs'].map((name) => [`${WEB_PATH}${name}`, [path.join(webDir, name), JS]]),
  [`${WEB_PATH}sodium.js`, [sodiumCore, JS]],
  [`${WEB_PATH}sodium-wrapper.js`, [sodiumWrapper, JS]],
]);
const content = new Map();

function webOrigin(tunnelHost) {
  return TUNNEL_HOST.test(tunnelHost || '') ? `https://${tunnelHost}.trycloudflare.com` : null;
}

function iphonePairingUrl(tunnelHost, { id, key, pcId, expiresAt }) {
  const origin = webOrigin(tunnelHost);
  if (!origin) throw new Error('Safari 临时通道地址无效');
  // The fragment is not sent in HTTP requests (including to Cloudflare).
  const invitation = new URLSearchParams({ v: '1', id, key: Buffer.from(key, 'base64').toString('base64url'), pc: pcId, e: expiresAt });
  return `${origin}${WEB_PATH}#${invitation}`;
}

function webSocketTarget(req, origin) {
  if (!origin || req.headers.origin !== origin || !req.url?.startsWith(WEB_SOCKET_PATH)) return null;
  const target = req.url.slice(WEB_SOCKET_PATH.length);
  return WEB_TARGET.test(target) ? target : null;
}

function serveIphoneWeb(req, res, origin) {
  const asset = assets.get(req.url);
  if (!asset || (req.method !== 'GET' && req.method !== 'HEAD')) {
    res.writeHead(404, { 'cache-control': 'no-store' }); res.end(); return;
  }
  let body;
  try {
    body = content.get(req.url);
    if (!body) { body = fs.readFileSync(asset[0]); content.set(req.url, body); }
  } catch {
    res.writeHead(503, { 'cache-control': 'no-store' }); res.end(); return;
  }
  const socketOrigin = origin?.replace(/^http/, 'ws');
  res.writeHead(200, {
    'content-type': asset[1], 'content-length': body.length, 'cache-control': 'no-store',
    'x-content-type-options': 'nosniff', 'x-frame-options': 'DENY', 'referrer-policy': 'no-referrer',
    'cross-origin-resource-policy': 'same-origin', 'permissions-policy': 'camera=(), microphone=(), geolocation=()',
    'content-security-policy': `default-src 'none'; script-src 'self' 'wasm-unsafe-eval'; style-src 'self'; connect-src 'self'${socketOrigin ? ` ${socketOrigin}` : ''}; base-uri 'none'; form-action 'none'; frame-ancestors 'none'`,
  });
  res.end(req.method === 'HEAD' ? undefined : body);
}

module.exports = { iphonePairingUrl, webOrigin, webSocketTarget, serveIphoneWeb };
