// Windows-host WebKit mobile emulation. Pass the installed Playwright entry
// point and (optionally) an output directory; this does not open a real tunnel
// or access Codex, user accounts, or existing khLink data.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { fixture, threadId, title, dangerousMarkup } = require('../../../fengzhu-connect/test/fixtures/iphone-web');

async function main() {
  if (!process.argv[2]) throw new Error('Pass the Playwright npm module directory');
  const { webkit, devices } = require(path.resolve(process.argv[2]));
  const output = process.argv[3] && path.resolve(process.argv[3]);
  if (output) fs.mkdirSync(output, { recursive: true });
  const env = await fixture();
  let browser;
  try {
    const offer = await env.hub.offerSafari();
    browser = await webkit.launch();
    const page = await browser.newPage({ ...devices['iPhone 15'], viewport: { width: 393, height: 852 } });
    page.setDefaultTimeout(15000);
    const errs = [];
    page.on('pageerror', (error) => errs.push(error.message));
    let requestedFragment = false;
    page.on('request', (request) => { if (request.url().includes('key=')) requestedFragment = true; });
    await page.goto(env.location(offer));
    await page.getByText('已连接 · 测试 Windows').waitFor();
    await page.getByRole('button', { name: /iPhone 联调会话/ }).waitFor();
    assert.equal(page.url().includes('#'), false);
    assert.equal(requestedFragment, false);
    if (output) await page.screenshot({ path: path.join(output, 'iphone-sessions.png') });
    await page.getByRole('button', { name: /iPhone 联调会话/ }).click();
    await page.getByRole('heading', { name: title }).waitFor();
    await page.locator('.message pre').first().waitFor();
    assert.match(await page.locator('.message pre').first().innerText(), /这是电脑上的 Codex 消息/);
    assert.ok((await page.locator('.message pre').first().innerText()).includes(dangerousMarkup));
    assert.equal(await page.locator('img[src=x]').count(), 0);
    assert.equal(await page.evaluate(() => window.fakeSessionMarkup), undefined);
    await page.getByRole('button', { name: '批准', exact: true }).waitFor();
    const titlePosition = await page.getByRole('heading', { name: '批准测试命令？' }).boundingBox();
    assert.ok(titlePosition && titlePosition.width <= 393);
    if (output) await page.screenshot({ path: path.join(output, 'iphone-conversation.png') });
    await page.getByRole('button', { name: '批准', exact: true }).click();
    await page.getByRole('heading', { name: '批准测试命令？' }).waitFor({ state: 'hidden' });
    assert.equal(env.writes[0].data.decision, 'accept');
    await page.getByRole('radio', { name: '快速' }).check();
    await page.getByRole('button', { name: '提交回答' }).click();
    await page.getByRole('heading', { name: '选择测试方式' }).waitFor({ state: 'hidden' });
    assert.deepEqual(env.writes[1].data.semanticAnswer.answers.mode, { selected: ['fast'], customText: '' });
    await page.getByRole('textbox', { name: '继续这条会话' }).fill('从 iPhone 继续');
    await page.getByRole('button', { name: '发送', exact: true }).click();
    await page.locator('.message.user').getByText('从 iPhone 继续', { exact: true }).waitFor();
    assert.equal(env.writes[2].data.args.text, '从 iPhone 继续');
    assert.equal(env.writes[2].threadId, threadId);
    // A browser reload uses the pairing already stored in this tab.
    await page.reload();
    await page.getByText('已连接 · 测试 Windows').waitFor();
    await page.getByRole('button', { name: /iPhone 联调会话/ }).waitFor();
    assert.equal(env.writes.length, 3, 'reconnect must not resend any operation');
    assert.deepEqual(errs, []);
    await page.getByRole('button', { name: '退出此设备' }).click();
    await page.getByText('已退出此设备').waitFor();
    console.log('iPhone-emulated WebKit: pairing, history, command approval, question, send, reload, and sign-out passed');
  } finally {
    await browser?.close();
    await env.close();
  }
}

main().catch((error) => { console.error(error); process.exitCode = 1; });
