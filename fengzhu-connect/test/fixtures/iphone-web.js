const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const crypto = require('node:crypto');
const { DirectHub } = require('../../src/direct-hub');
const { DirectTunnel } = require('../../src/direct-tunnel');
const { DirectPairs } = require('../../src/direct-resume');
const { ready, encryptJson, decryptJson } = require('../../src/crypto');

const threadId = '3fb7e5f5-3a26-487f-8499-092151e59127';
const title = 'iPhone 联调会话';
const dangerousMarkup = '<img src=x onerror="window.fakeSessionMarkup=1">';
const initialMessage = '这是电脑上的 Codex 消息。\n' + dangerousMarkup + '\n' + '长消息。'.repeat(1100);

class TestTunnel extends DirectTunnel {
  get running() { return Boolean(this.server); }
  async start() { await this.listen(); return 'khlink-safari-test'; }
  get origin() { return 'http://127.0.0.1:' + this.server.address().port; }
}

async function fixture() {
  await ready();
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'khlink-iphone-test-'));
  const pcId = crypto.randomUUID() + '.connector';
  const config = { deviceId: pcId, deviceName: '测试 Windows', configFile: path.join(directory, 'config.json'), directOnly: false };
  const paired = [];
  const history = [
    { id: 'original', value: { type: 'agentMessage', text: initialMessage } },
  ];
  const writes = [];
  const pending = [
    { threadId, rpcId: 'test-approval', method: 'item/commandExecution/requestApproval', request: { kind: 'command', title: '批准测试命令？', detail: 'echo 测试' }, expiresAt: 0 },
    { threadId, rpcId: 'test-answer', method: 'item/tool/requestUserInput', request: { kind: 'user_input', title: '选择测试方式',
      questions: [{ id: 'mode', title: '运行方式', options: [{ value: 'fast', label: '快速' }, { value: 'full', label: '完整' }], required: true }] }, expiresAt: 0 },
  ];
  const thread = { id: threadId, title, name: title, cwd: 'E:\\Demo', status: 'mobile_waiting_input', updatedAt: Date.now() };
  const pairs = new DirectPairs(path.join(directory, 'pairs.json'), { protect: (value) => value, unprotect: (value) => value });
  const connector = {
    config, setDirectMode: async (enabled) => { config.directOnly = enabled; paired.push(enabled); },
    isConnected: () => false, writeStatus() {}, pushCodexUsage: async () => {}, syncHistory: async () => {}, log() {},
    pendingCodexApprovals: () => [...pending],
    directHistory: {
      get(route, key) {
        if (route.startsWith('/api/v2/history/threads?')) return { items: [{ id: threadId, ...encryptJson(key, 'history.thread', threadId, threadId, thread) }] };
        if (route.startsWith('/api/v2/history/threads/' + threadId + '/items?')) return { items: [...history].reverse().map(({ id, value }) => ({
          id, ...encryptJson(key, 'history.item', threadId, id, value),
        })) };
        throw new Error('Unexpected history path');
      },
    },
    async onFrame(raw, { key }) {
      const frame = JSON.parse(raw); if (frame.type === 'ready') return;
      const data = decryptJson(key, frame);
      if (frame.kind === 'approval.resolve') {
        writes.push({ kind: frame.kind, threadId: frame.threadId, data });
        const index = pending.findIndex((item) => item.rpcId === data.rpcId);
        if (index >= 0) pending.splice(index, 1);
        hub.send('approval.resolved', frame.threadId, { rpcId: data.rpcId });
        return;
      }
      if (data.action === 'turn.start') {
        writes.push({ kind: frame.kind, threadId: frame.threadId, data });
        history.push({ id: crypto.randomUUID(), value: { type: 'userMessage', text: data.args.text } });
        hub.send('history.updated', frame.threadId, { threadId, itemCount: 1 });
      }
      const result = data.action === 'thread.list' ? { data: [thread] } : { accepted: true };
      hub.send('command.result', frame.threadId, { requestId: data.requestId, ok: true, result }, frame.sourceDeviceId);
    },
  };
  const tunnel = new TestTunnel({ binary: 'fake', accept: (...args) => hub.acceptTunnel(...args) });
  const hub = new DirectHub(connector, { pairs, tunnel, createPeer: () => { throw new Error('Safari must not create a WebRTC offer'); } });
  function location(offer) { return tunnel.origin + '/khlink/web/' + new URL(offer.payload).hash; }
  async function close() { await hub.close(); fs.rmSync(directory, { recursive: true, force: true }); }
  return { hub, tunnel, config, pairs, paired, location, pcId, writes, close };
}

module.exports = { fixture, threadId, title, dangerousMarkup, initialMessage };
