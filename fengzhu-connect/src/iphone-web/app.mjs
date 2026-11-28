import { codec, parseInvitation, validatePairing } from './protocol.mjs';
import { SafariDirectClient } from './client.mjs';

const $ = (id) => document.getElementById(id);
const STORAGE = 'khlink-safari-v1';
const threads = new Map(), approvals = new Map(), resolved = new Set(), statuses = new Map(), submitting = new Set(), drafts = new Map();
let client, cryptoFrames, selected, sending, listRequest, historyRequest = 0, historyTimer, listTimer, approvalRevision = 0;
let lastOnlineName = '';

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function storePairing(value) {
  try { if (value) sessionStorage.setItem(STORAGE, JSON.stringify(value)); else sessionStorage.removeItem(STORAGE); } catch {}
}

function setState(state, message) {
  const online = state === 'online';
  $('connection-light').classList.toggle('online', online);
  $('connection-message').textContent = online ? '已连接 · ' + message : message;
  $('retry').hidden = state !== 'offline' || !client;
  $('leave').hidden = !client?.pairing.paired;
  $('welcome').hidden = online || Boolean(lastOnlineName);
  $('sessions').hidden = Boolean(selected) || !lastOnlineName;
  $('conversation').hidden = !selected;
  $('refresh').disabled = !online;
  $('reload-thread').disabled = !online;
  $('send').disabled = !online || Boolean(sending);
  if (online) {
    resolved.clear(); ++approvalRevision;
    lastOnlineName = message;
    $('sessions').hidden = Boolean(selected);
    refreshThreads();
    refreshApprovals();
    if (selected) refreshHistory(selected);
  }
  renderApprovals();
}

function stringText(value) {
  if (typeof value === 'string') return value;
  if (!Array.isArray(value)) return '';
  return value.map((item) => typeof item === 'string' ? item : typeof item?.text === 'string' ? item.text : '').filter(Boolean).join('\n');
}

function unpack(kind, threadId, row) {
  return cryptoFrames.open(kind, threadId || row.id, row);
}

function mergeThread(row, model, cached = false) {
  if (!row?.id || row.archived || model?.archived || (model?.backend && model.backend !== 'codex')) return;
  const previous = threads.get(row.id) || {};
  const time = Number(model?.activityAt ?? model?.updatedAt ?? row.updatedAt) || 0;
  threads.set(row.id, { ...previous, ...model, id: row.id, ...(cached ? { waiting: model.waiting } : {}),
    title: model?.title || row.name || previous.title || row.preview || 'Codex 会话',
    updatedAt: time > 0 && time < 1e12 ? time * 1000 : time,
  });
}

function statusLabel(id) {
  const thread = threads.get(id);
  if ([...approvals.values()].some((value) => value.threadId === id) || thread?.waiting) return '等你处理';
  const raw = statuses.get(id)?.status ?? thread?.status;
  const value = typeof raw === 'object' && raw ? raw.type || raw.state : raw;
  if (/wait|approval|input/i.test(value || '')) return '等你处理';
  if (/active|running|progress|compact/i.test(value || '')) return '运行中';
  if (/complete|success/i.test(value || '')) return '已完成';
  return '空闲';
}

function renderThreads() {
  const rows = [...threads.values()].sort((a, b) => {
    const rank = (t) => (statusLabel(t.id) === '等你处理' ? 2 : 0) + (t.pinned ? 1 : 0);
    return rank(b) - rank(a) || b.updatedAt - a.updatedAt;
  });
  $('thread-list').replaceChildren(...rows.map((thread) => {
    const li = element('li');
    const button = element('button', null, 'thread-row'); button.type = 'button';
    const status = statusLabel(thread.id);
    button.append(element('strong', thread.title), element('small', thread.cwd || 'Codex'),
      element('span', status, status === '等你处理' ? 'badge waiting' : 'badge'));
    button.addEventListener('click', () => openThread(thread.id));
    li.append(button); return li;
  }));
  if (selected) {
    $('thread-title').textContent = threads.get(selected)?.title || 'Codex 会话';
    $('thread-state').textContent = 'Codex · ' + statusLabel(selected);
  }
}

async function refreshThreads() {
  if (!client?.online || listRequest) return;
  const current = client;
  const refresh = async () => {
    if (!threads.size) $('list-note').textContent = '正在读取电脑上的会话…';
    const [cached, live] = await Promise.allSettled([
      current.read('/api/v2/history/threads?limit=60'),
      current.command('thread.list', null, { limit: 40 }),
    ]);
    if (client !== current || !current.online) return;
    if (live.status === 'fulfilled') for (const row of live.value.data || []) mergeThread(row, row);
    if (cached.status === 'fulfilled') for (const row of cached.value.items || []) {
      try { mergeThread(row, unpack('history.thread', null, row), true); } catch {}
    }
    $('list-note').textContent = threads.size ? '' :
      (live.status === 'rejected' && cached.status === 'rejected' ? '读取失败，请刷新重试。' : '还没读到会话。请先在电脑的 Codex 打开一条会话。');
    renderThreads(); renderApprovals();
  };
  const pending = refresh();
  listRequest = pending;
  try { await pending; } finally { if (listRequest === pending) listRequest = null; }
}

function message(item) {
  const type = item?.type;
  if (!['userMessage', 'agentMessage', 'user_message', 'assistant_message', 'plan', 'error'].includes(type)) return null;
  const text = stringText(item.text ?? item.content ?? item.message);
  if (!text.trim() || /^\s*(?:<environment_context>|# AGENTS\.md instructions|<user_action>)/i.test(text)) return null;
  const user = ['userMessage', 'user_message'].includes(type);
  const li = element('li', null, user ? 'message user' : 'message');
  li.append(element('p', user ? '你' : type === 'plan' ? '计划' : type === 'error' ? '错误' : 'Codex', 'overline'), element('pre', text));
  if (item.truncated) li.append(element('p', '此处仅显示文字预览，完整内容请在电脑上查看。', 'note'));
  return li;
}

async function refreshHistory(id, fallback = false) {
  if (!client?.online || selected !== id) return;
  const request = ++historyRequest;
  const current = client;
  try {
    const result = await current.read('/api/v2/history/threads/' + encodeURIComponent(id) + '/items?limit=30');
    if (historyRequest !== request || selected !== id) return;
    let rows = (result.items || []).slice().reverse().map((row) => {
      try { return message(unpack('history.item', id, row)); } catch { return null; }
    }).filter(Boolean);
    if (!rows.length && fallback) {
      const detail = await current.command('thread.read', id);
      if (historyRequest !== request || selected !== id) return;
      rows = (detail.thread?.turns || detail.turns || []).flatMap((turn) => (turn.items || []).map(message)).filter(Boolean).slice(-30);
    }
    const nearBottom = $('messages').childElementCount > 0 && document.documentElement.scrollHeight - (scrollY + innerHeight) < 150;
    $('messages').replaceChildren(...rows);
    $('history-note').textContent = rows.length
      ? (result.hasMore ? '仅显示最近的消息；完整历史可在电脑上查看。' : '')
      : '暂时没有同步到最近消息。可以刷新，或继续这条会话。';
    if (nearBottom && rows.length) rows.at(-1).scrollIntoView({ block: 'nearest' });
  } catch (error) {
    if (historyRequest === request && selected === id) $('history-note').textContent = error.message;
  }
}

function openThread(id) {
  selected = id;
  $('sessions').hidden = true; $('conversation').hidden = false;
  $('messages').replaceChildren(); $('history-note').textContent = '正在读取最近消息…'; $('send-note').textContent = '';
  $('draft').value = drafts.get(id) || ''; renderThreads(); renderApprovals(); scrollTo(0, 0);
  if (!client?.online) { $('history-note').textContent = '连接断开后暂时无法读取。'; return; }
  refreshHistory(id, true);
}

function approvalId(threadId, rpcId) { return JSON.stringify([threadId, String(rpcId)]); }

function upsertApproval(threadId, value) {
  if (!threadId || value.rpcId === undefined || !value.request || (value.expiresAt > 0 && value.expiresAt <= Date.now())) return;
  const key = approvalId(threadId, value.rpcId);
  if (resolved.has(key)) return;
  approvals.set(key, { ...value, threadId, key });
  if (!threads.has(threadId)) mergeThread({ id: threadId }, { title: 'Codex 正在等你' });
}

async function refreshApprovals() {
  const current = client;
  const revision = approvalRevision;
  try {
    const snapshot = await current.read('/web/codex/approvals');
    if (client !== current || !current.online) return;
    const currentKeys = new Set((snapshot.items || []).map((item) => approvalId(item.threadId, item.rpcId)));
    if (revision === approvalRevision) for (const key of approvals.keys()) if (!currentKeys.has(key)) {
      approvals.delete(key); submitting.delete(key); resolved.add(key);
    }
    for (const item of snapshot.items || []) upsertApproval(item.threadId, item);
    renderThreads(); renderApprovals();
  } catch { /* Live requests still arrive over this same connection. */ }
}

function makeQuestions(form, questions, id) {
  return questions.map((question, index) => {
    const field = element('fieldset'); const legend = element('legend', question.title || question.question || '请选择');
    field.append(legend);
    if (question.description) field.append(element('p', question.description, 'note'));
    const options = (question.options || []).filter((option) => option.value !== '__custom__' && !option.custom);
    const inputs = options.map((option) => {
      const label = element('label', null, 'choice');
      const input = element('input'); input.type = question.multiple ? 'checkbox' : 'radio'; input.name = id + '-' + index; input.value = option.value ?? option.label;
      const text = element('span', option.label);
      if (option.description) text.append(element('small', option.description));
      label.append(input, text); field.append(label); return input;
    });
    const custom = question.allowCustomInput || !options.length ? element('input') : null;
    if (custom) {
      custom.type = question.secret ? 'password' : 'text'; custom.maxLength = 4000;
      custom.autocomplete = 'off'; custom.placeholder = options.length ? '或填写自己的答案' : '输入答案';
      custom.setAttribute('aria-label', (question.title || question.question || '问题') + '：自定义答案');
      field.append(custom);
    }
    form.append(field);
    return () => {
      const selected = inputs.filter((input) => input.checked).map((input) => input.value);
      const customText = custom?.value.trim() || '';
      if (question.required !== false && !selected.length && !customText) throw new Error('请先回答：' + legend.textContent);
      if (!question.multiple && selected.length && customText) throw new Error('请只选择一个选项，或只填写自定义答案。');
      return [question.id, { selected, customText }];
    };
  });
}

function promptCard(title, detail) {
  const form = element('form', null, 'prompt');
  form.append(element('h2', title));
  if (detail) form.append(element('pre', detail));
  return form;
}

function renderApprovals() {
  const parent = $('approvals'); parent.replaceChildren();
  if (!selected) return;
  const live = [...approvals.values()].filter((request) => request.threadId === selected);
  for (const value of live) {
    const { request, key, rpcId, threadId } = value;
    const form = promptCard(request.title || '需要确认', request.detail || value.method);
    const questions = request.questions || [];
    const answers = makeQuestions(form, questions, String(rpcId));
    const actions = element('div', null, 'prompt-actions');
    const note = element('p', submitting.has(key) ? '已提交，请等待电脑确认。' : '', 'note'); note.setAttribute('role', 'status');
    const submit = (response) => {
      try {
        if (selected !== threadId || submitting.has(key) || !approvals.has(key)) return;
        client.respond(threadId, { rpcId, requestId: rpcId, ...response });
        submitting.add(key); note.textContent = '已提交，请等待电脑确认。'; disable();
        setTimeout(() => {
          if (submitting.has(key) && approvals.has(key)) {
            note.textContent = '尚未收到确认。请刷新状态或在电脑上核对；不会自动重发。'; refreshApprovals();
          }
        }, 15000);
      } catch (error) { note.textContent = error.message; }
    };
    const disable = () => { for (const control of form.querySelectorAll('button,input')) control.disabled = !client?.online || submitting.has(key); };
    if (!questions.length) {
      const reject = element('button', '拒绝', 'secondary'); reject.type = 'button';
      reject.addEventListener('click', () => submit({ decision: 'decline' })); actions.append(reject);
    }
    const accept = element('button', questions.length ? '提交回答' : '批准'); accept.type = 'submit';
    actions.append(accept); form.append(actions, note);
    form.addEventListener('submit', (event) => {
      event.preventDefault();
      try { submit(questions.length ? { semanticAnswer: { answers: Object.fromEntries(answers.map((get) => get())) } } : { decision: 'accept' }); }
      catch (error) { note.textContent = error.message; }
    });
    disable(); parent.append(form);
  }
  const waiting = threads.get(selected)?.waiting;
  if (!live.length && waiting?.answerable && waiting.questions?.length === 1) {
    const threadId = selected; const identity = approvalId(threadId, waiting.requestId);
    if (!resolved.has(identity)) {
      const form = promptCard(waiting.summary || 'Codex 在等你回答', waiting.description);
      const question = waiting.questions[0];
      const [answer] = makeQuestions(form, [{ ...question, allowCustomInput: true }], waiting.requestId);
      const button = element('button', '提交回答'); button.type = 'submit';
      const note = element('p', submitting.has(identity) ? '已提交，请等待电脑确认。' : '', 'note');
      button.disabled = !client?.online || submitting.has(identity); form.append(button, note);
      form.addEventListener('submit', async (event) => {
        event.preventDefault();
        if (selected !== threadId || submitting.has(identity) || !client?.online) return;
        try {
          const [, value] = answer();
          if (value.selected.length + Number(Boolean(value.customText)) !== 1) throw new Error('选择一个选项，或只填写一个自定义答案。');
          submitting.add(identity); button.disabled = true;
          const result = await client.command('claude.desktop.answer', threadId,
            { requestId: waiting.requestId, answers: [{ labels: value.selected, other: value.customText }] }, true);
          if (!result.answered) throw new Error('没有收到电脑的确认，请在电脑上核对。');
          resolved.add(identity);
          if (threads.get(threadId)?.waiting?.requestId === waiting.requestId) delete threads.get(threadId).waiting;
          renderThreads(); renderApprovals(); refreshHistory(threadId);
        } catch (error) { note.textContent = error.message; }
        finally { submitting.delete(identity); button.disabled = !client?.online; }
      });
      parent.append(form);
    }
  } else if (!live.length && statusLabel(selected) === '等你处理') {
    parent.append(element('p', '电脑端显示有待处理事项；如果这里没有操作按钮，请在电脑上查看。', 'note'));
  }
}

function onFrame(kind, threadId, value, createdAt) {
  if (kind === 'approval.request' && (!value.backend || value.backend === 'codex')) {
    ++approvalRevision;
    upsertApproval(threadId, value); renderThreads(); if (threadId === selected) renderApprovals();
  } else if (kind === 'approval.resolved' || kind === 'approval.result') {
    ++approvalRevision;
    for (const [key, request] of approvals) {
      if (request.threadId !== threadId || (value.rpcId != null && String(value.rpcId) !== String(request.rpcId))) continue;
      submitting.delete(key);
      if (kind === 'approval.resolved' || value.expired) {
        approvals.delete(key); resolved.add(key);
        if (resolved.size > 500) resolved.delete(resolved.values().next().value);
      }
    }
    if (kind === 'approval.result' && value.message && threadId === selected) $('send-note').textContent = value.message;
    renderThreads(); if (threadId === selected) renderApprovals();
  } else if (['thread.status', 'thread.status.snapshot'].includes(kind) && threadId) {
    const at = Number(value.updatedAt || createdAt) || 0;
    if (at >= (statuses.get(threadId)?.at || 0)) statuses.set(threadId, { status: value.status, at });
    renderThreads();
  } else if (kind === 'history.updated' && threadId) {
    if (threadId === selected) {
      clearTimeout(historyTimer); historyTimer = setTimeout(() => refreshHistory(threadId), 450);
    }
    if (!threads.has(threadId) || threads.get(threadId)?.waiting) {
      clearTimeout(listTimer); listTimer = setTimeout(refreshThreads, 850);
    }
  }
}

async function boot() {
  let pairing;
  const hash = location.hash;
  if (hash) {
    history.replaceState(null, '', location.pathname);
    storePairing(null);
  }
  try {
    if (hash) pairing = parseInvitation(hash);
    else {
      const stored = sessionStorage.getItem(STORAGE);
      if (stored) pairing = validatePairing(JSON.parse(stored));
    }
  } catch { setState('offline', '配对链接无效，请在电脑上重新生成。'); return; }
  if (!pairing) { setState('offline', '尚未连接电脑'); return; }
  if (!isSecureContext || !window.crypto?.randomUUID || !window.sodium?.ready) {
    setState('offline', '网页加密组件未能加载。请用新版 Safari 打开连接码。'); return;
  }
  try {
    await window.sodium.ready;
    cryptoFrames = codec(window.sodium, pairing.key);
    client = new SafariDirectClient({ pairing, sodium: window.sodium, onState: setState, onEvent: onFrame, onPaired: storePairing });
    client.start();
  } catch { setState('offline', '网页加密组件暂不可用，请重新打开配对码。'); }
}

$('back').addEventListener('click', () => {
  selected = null; ++historyRequest; clearTimeout(historyTimer);
  $('conversation').hidden = true; $('sessions').hidden = false; scrollTo(0, 0);
});
$('retry').addEventListener('click', () => client?.start());
$('refresh').addEventListener('click', () => { refreshThreads(); refreshApprovals(); });
$('reload-thread').addEventListener('click', () => { refreshHistory(selected, true); refreshThreads(); refreshApprovals(); });
$('leave').addEventListener('click', () => {
  client?.stop({ forget: true }); client = null; selected = null; ++historyRequest; lastOnlineName = '';
  storePairing(null); threads.clear(); approvals.clear(); statuses.clear(); resolved.clear(); submitting.clear(); drafts.clear();
  $('draft').value = ''; $('messages').replaceChildren(); $('thread-list').replaceChildren();
  setState('offline', '已退出此设备');
});
$('draft').addEventListener('input', () => { if (selected) drafts.set(selected, $('draft').value); });
$('composer').addEventListener('submit', async (event) => {
  event.preventDefault();
  const text = $('draft').value.trim(), id = selected;
  if (!text || !id || sending || !client?.online) return;
  const token = Symbol(); sending = token;
  $('send').disabled = true; $('send-note').textContent = '正在发送…';
  try {
    const result = await client.command('turn.start', id, { text, title: threads.get(id)?.title }, true);
    if (selected !== id) return;
    if (result.uncertain || result.accepted === false && !result.queued && !result.deferred && !result.failed) {
      $('send-note').textContent = '结果未确认，请先核对电脑，不要重复发送。';
    } else if (result.failed || result.cancelled) {
      $('send-note').textContent = result.error || '电脑没有接收这条消息。';
    } else {
      if ($('draft').value.trim() === text) { $('draft').value = ''; drafts.delete(id); }
      $('send-note').textContent = result.queued || result.deferred ? '电脑已加入队列' : '电脑已确认';
      refreshHistory(id);
    }
  } catch (error) { if (selected === id) $('send-note').textContent = error.message; }
  finally { if (sending === token) sending = null; $('send').disabled = !client?.online; }
});
window.addEventListener('pageshow', () => client?.wake());
document.addEventListener('visibilitychange', () => client?.wake());
document.addEventListener('DOMContentLoaded', boot, { once: true });
