import { codec, FrameReader, packets, WEB_SOCKET_PATH } from './protocol.mjs';

const CLOSE = 3;
const OPEN = 1;
const MAX_RETRIES = 5;
const IDLE_MS = 30000;
const RETRYABLE_RESULTS = new Set(['direct.response', 'command.result']);

export class SafariDirectClient {
  constructor({ pairing, sodium, origin = location.origin, onState = () => {}, onEvent = () => {}, onPaired = () => {} }) {
    this.pairing = { ...pairing, deviceId: pairing.deviceId || crypto.randomUUID() };
    this.crypto = codec(sodium, this.pairing.key);
    this.socketOrigin = origin.replace(/^http/, 'ws');
    this.onState = onState;
    this.onEvent = onEvent;
    this.onPaired = onPaired;
    this.pending = new Map();
    this.retries = 0;
    this.online = false;
  }

  start() {
    this.stopped = false;
    this.retries = 0;
    this.connect();
  }

  connect() {
    clearTimeout(this.retryTimer);
    if (this.stopped || (this.socket && this.socket.readyState !== CLOSE)) return;
    const { paired, id, expiresAt, deviceId, pcId } = this.pairing;
    if (!paired && Date.now() > expiresAt + 60_000) {
      this.onState('offline', '配对码已过期，请在电脑上重新生成。');
      return;
    }
    this.onState(paired ? 'reconnecting' : 'pairing', paired ? '正在重新连接电脑…' : '正在和电脑配对…');
    const target = paired ? 'resume' : id;
    const socket = new WebSocket(this.socketOrigin + WEB_SOCKET_PATH + target);
    this.socket = socket;
    const reader = new FrameReader();
    const fail = () => { if (this.socket === socket) socket.close(); };
    this.connectTimer = setTimeout(fail, 14000);
    socket.addEventListener('open', () => {
      try {
        if (paired) this.send('direct.resume', null, { pcId, deviceId, sentAt: Date.now() }, { v: 1, deviceId });
        else this.send('direct.hello', null, { id, deviceId });
      } catch { fail(); }
    });
    socket.addEventListener('message', (event) => {
      if (this.socket !== socket) return;
      let frame, value;
      try {
        frame = reader.read(event.data);
        if (!frame) return;
        if (frame.sourceDeviceId !== pcId || frame.targetDeviceId !== deviceId || frame.kind === 'direct.welcome' && this.online) throw new Error();
        // Priority control frames can pass a chunked frame. Authentication
        // covers every frame; deduplicate by id rather than rejecting late sequence numbers.
        if (this.seen?.has(frame.id)) return;
        value = this.crypto.open(frame.kind, frame.threadId, frame);
        if (!this.online && (frame.kind !== 'direct.welcome' || value.pcId !== pcId)) throw new Error();
      } catch { fail(); return; }
      this.lastReceived = Date.now();
      if (!this.online) {
        clearTimeout(this.connectTimer);
        this.online = true;
        this.retries = 0;
        this.seen = new Set();
        this.pairing.paired = true;
        this.onPaired({ ...this.pairing });
        this.onState('online', value.pcName || '已连接电脑');
        this.heartbeat = setInterval(() => this.wake(), 10000);
        return;
      }
      if (this.seen.size >= 3000) this.seen.delete(this.seen.values().next().value);
      this.seen.add(frame.id);
      if (frame.kind === 'direct.pong') return;
      if (RETRYABLE_RESULTS.has(frame.kind)) {
        const request = this.pending.get(value.requestId);
        if (request?.expected !== frame.kind || (request.threadId || null) !== (frame.threadId || null)) return;
        this.pending.delete(value.requestId);
        clearTimeout(request.timer);
        if (value.ok) request.resolve(value.result ?? {});
        else request.reject(new Error(value.error || '电脑没有完成这次操作'));
        return;
      }
      this.onEvent(frame.kind, frame.threadId, value, frame.createdAt);
    });
    socket.addEventListener('close', () => {
      if (this.socket !== socket) return;
      this.clearConnection();
      if (this.stopped) return;
      if (this.retries < (this.pairing.paired ? MAX_RETRIES : 2)) {
        const delay = 1000 * 2 ** Math.min(this.retries++, 3);
        this.onState('reconnecting', '连接断开，正在尝试恢复…');
        this.retryTimer = setTimeout(() => this.connect(), delay);
      } else {
        this.onState('offline', this.pairing.paired
          ? '暂时连不上电脑。请确认电脑在线；若电脑重启或关闭了通道，请重新扫码。'
          : '配对未完成，连接码可能已过期或被使用。请在电脑上重新生成。');
      }
    });
  }

  wake() {
    if (this.stopped || (typeof document !== 'undefined' && document.visibilityState === 'hidden')) return;
    if (this.online) {
      if (Date.now() - this.lastReceived > IDLE_MS) this.socket?.close();
      else {
        try { this.send('direct.ping', null, { sentAt: Date.now() }); } catch { this.socket?.close(); }
      }
    } else if (this.pairing.paired && !this.socket && this.retries < MAX_RETRIES) this.connect();
  }

  send(kind, threadId, payload, extra = {}) {
    const socket = this.socket;
    if (!socket || socket.readyState !== OPEN || socket.bufferedAmount > 256 * 1024) throw new Error('电脑暂未连通，未发送');
    const id = crypto.randomUUID();
    const body = {
      id, kind, threadId: threadId || null, createdAt: Date.now(), ...extra,
      ...this.crypto.seal(kind, threadId, id, payload),
    };
    for (const part of packets(JSON.stringify(body))) socket.send(part);
  }

  withReply(kind, expected, threadId, payload, timeout, write = false) {
    if (!this.online) return Promise.reject(new Error('电脑暂未连通，未发送'));
    const requestId = crypto.randomUUID();
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(requestId);
        reject(new Error(write ? '电脑尚未确认是否收到，请先核对会话，勿重复发送。' : '电脑没有及时返回，请重试。'));
      }, timeout);
      this.pending.set(requestId, { expected, threadId, resolve, reject, timer, write });
      try { this.send(kind, threadId, { ...payload, requestId }); }
      catch (error) { clearTimeout(timer); this.pending.delete(requestId); reject(error); }
    });
  }

  read(path) {
    return this.withReply('direct.request', 'direct.response', null, { path }, 20000);
  }

  command(action, threadId = null, args = {}, write = false) {
    const kind = action === 'turn.start' ? 'command.control' : 'command';
    return this.withReply(kind, 'command.result', threadId,
      { action, args: { backend: 'codex', ...(threadId ? { threadId } : {}), ...args } }, 62000, write);
  }

  respond(threadId, payload) {
    if (!this.online) throw new Error('电脑暂未连通，未发送');
    this.send('approval.resolve', threadId, { ...payload, threadId });
  }

  clearConnection() {
    clearTimeout(this.connectTimer);
    clearInterval(this.heartbeat);
    this.socket = null;
    this.online = false;
    this.seen = null;
    for (const request of this.pending.values()) {
      clearTimeout(request.timer);
      request.reject(new Error(request.write ? '连接已断开，发送结果未确认。请核对会话，不会自动重发。' : '连接已断开'));
    }
    this.pending.clear();
  }

  stop({ forget = false } = {}) {
    this.stopped = true;
    clearTimeout(this.retryTimer);
    if (forget && this.online) {
      try { this.send('direct.goodbye', null, {}); } catch {}
    }
    const socket = this.socket;
    this.clearConnection();
    socket?.close();
  }
}
