// The connector and Android client use these same v1 frames. Libsodium supplies
// XChaCha20-Poly1305; no browser-specific cryptography is implemented here.
const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i;
const CHUNK = 8 * 1024;
const MAX_MESSAGE = 8 * 1024 * 1024;
export const WEB_SOCKET_PATH = '/khlink/web/socket/';

function b64(bytes) {
  let value = '';
  for (let i = 0; i < bytes.length; i += CHUNK) value += String.fromCharCode(...bytes.subarray(i, i + CHUNK));
  return btoa(value);
}
function bytes(value) {
  return Uint8Array.from(atob(value.replace(/-/g, '+').replace(/_/g, '/')), (character) => character.charCodeAt(0));
}
function aad(kind, threadId, id) {
  return encoder.encode(['v1', kind, threadId || '', id].join('|'));
}

export function parseInvitation(hash) {
  if (typeof hash !== 'string' || hash.length > 600) throw new Error('配对链接无效');
  const values = new URLSearchParams(hash.replace(/^#/, ''));
  return validatePairing({
    id: values.get('id'), key: values.get('key'), pcId: values.get('pc'), expiresAt: Number(values.get('e')),
    version: values.get('v'),
  });
}

export function validatePairing(value) {
  if (value?.version !== '1' || !UUID.test(value.id || '') ||
      !/^[A-Za-z0-9_-]{43}$/.test(value.key || '') || typeof value.pcId !== 'string' ||
      !/^[A-Za-z0-9_.:-]{1,160}$/.test(value.pcId) || !Number.isSafeInteger(value.expiresAt) || value.expiresAt <= 0 ||
      (value.paired && !UUID.test(value.deviceId || ''))) throw new Error('配对链接无效');
  return {
    version: '1', id: value.id, key: value.key, pcId: value.pcId, expiresAt: value.expiresAt,
    ...(value.paired ? { paired: true, deviceId: value.deviceId } : {}),
  };
}

export function codec(sodium, key) {
  const secret = bytes(key);
  if (secret.length !== 32) throw new Error('配对密钥无效');
  return {
    seal(kind, threadId, id, payload) {
      const nonce = crypto.getRandomValues(new Uint8Array(24));
      const ciphertext = sodium.crypto_aead_xchacha20poly1305_ietf_encrypt(
        encoder.encode(JSON.stringify(payload)), aad(kind, threadId, id), null, nonce, secret,
      );
      return { nonce: b64(nonce), ciphertext: b64(ciphertext) };
    },
    open(kind, threadId, frame) {
      if (typeof frame?.id !== 'string' || typeof frame.nonce !== 'string' || typeof frame.ciphertext !== 'string') throw new Error('直连消息无效');
      const nonce = bytes(frame.nonce);
      if (nonce.length !== 24) throw new Error('直连消息无效');
      const plaintext = sodium.crypto_aead_xchacha20poly1305_ietf_decrypt(
        null, bytes(frame.ciphertext), aad(kind, threadId, frame.id), nonce, secret,
      );
      return JSON.parse(decoder.decode(plaintext));
    },
  };
}

export function packets(raw) {
  const encoded = encoder.encode(raw);
  if (encoded.length <= 12000) return [raw];
  if (encoded.length > MAX_MESSAGE) throw new Error('直连消息过大');
  const id = crypto.randomUUID();
  const total = Math.ceil(encoded.length / CHUNK);
  return Array.from({ length: total }, (_, index) => JSON.stringify({
    type: 'chunk', id, index, total, data: b64(encoded.subarray(index * CHUNK, (index + 1) * CHUNK)),
  }));
}

export class FrameReader {
  #partial = new Map();

  read(raw) {
    if (typeof raw !== 'string' || encoder.encode(raw).length > 16 * 1024) throw new Error('直连数据帧过大');
    const packet = JSON.parse(raw);
    if (packet?.type !== 'chunk') return packet;
    const { id, index, total, data } = packet;
    if (!UUID.test(id || '') || !Number.isInteger(index) || !Number.isInteger(total) || index < 0 || index >= total ||
        total < 2 || total > MAX_MESSAGE / CHUNK || typeof data !== 'string' || data.length > 11000) throw new Error('无效的直连分片');
    const now = Date.now();
    for (const [key, entry] of this.#partial) if (now - entry.at > 30000) this.#partial.delete(key);
    let entry = this.#partial.get(id);
    if (!entry) {
      if (index !== 0 || this.#partial.size >= 4) throw new Error('直连分片顺序错误');
      entry = { parts: [], at: now, total, length: 0 };
      this.#partial.set(id, entry);
    }
    if (entry.total !== total || index !== entry.parts.length) throw new Error('直连分片顺序错误');
    const part = bytes(data);
    if (!part.length || part.length > CHUNK || entry.length + part.length > MAX_MESSAGE) throw new Error('直连分片大小无效');
    entry.parts.push(part);
    entry.length += part.length;
    entry.at = now;
    if (entry.parts.length < total) return null;
    this.#partial.delete(id);
    const message = new Uint8Array(entry.length);
    let offset = 0;
    for (const value of entry.parts) { message.set(value, offset); offset += value.length; }
    return JSON.parse(decoder.decode(message));
  }
}
