// NODES=url,url,url node tests/chat-instance.mjs
// Keep A1's page, drop both the publish acknowledgement and echo, delete on A2 and B.
import { chromium } from 'playwright';
import { signup, until, sleep, CMID } from './lib/tn.mjs';

const nodes = (process.env.NODES || process.env.BASE).split(',');
const browser = await chromium.launch();
const a = await signup(nodes[1] || nodes[0]), b = await signup(nodes[2] || nodes[0]);
const check = (ok, label) => {
  if (!ok) throw new Error(label);
  console.log('PASS', label);
};
const remove = (client, other) => client.req('del', {topic: other.uid, what: 'topic'});
try {
  const original = (await a.sub(b.uid)).params.instance;
  await b.sub(a.uid);
  await a.pub(b.uid, 'editable-original');
  await b.pub(a.uid, 'before-recreation');
  const page = await browser.newPage();
  page.setDefaultTimeout(15000);
  let offline = false, connection, ack, id, publishes = 0, drop = true;
  await page.routeWebSocket(/\/v0\/channels/, ws => {
    if (offline) return ws.close({code: 1011});
    const server = ws.connectToServer();
    connection = {ws, server};
    ws.onMessage(raw => {
      const {pub} = JSON.parse(raw);
      if (pub?.topic === b.uid) {
        publishes++;
        id = pub.head[CMID];
      }
      server.send(raw);
    });
    server.onMessage(raw => {
      const pkt = JSON.parse(raw);
      if (drop && id && pkt.ctrl?.code === 202) { ack = true; return; }
      if (drop && id && pkt.data?.head?.[CMID] === id) return;
      ws.send(raw);
    });
  });
  await page.goto(nodes[0]);
  const [login, pass] = a.secret.split(':');
  await page.fill('#inputLogin', login);
  await page.fill('input[type="password"]', pass);
  await page.click('button[type="submit"]');
  await page.locator('[data-testid="contact"][data-topic="' + b.uid + '"]').first().click();
  const messages = page.locator('[data-testid="msg"]');
  await messages.filter({hasText: 'before-recreation'}).first().waitFor();
  const input = page.locator('#send-message-input');
  await input.fill('uncertain-send');
  await input.press('Enter');
  await until(() => ack && b.data.some(d => d.head?.[CMID] === id));
  await input.fill('queued-before-delete');
  await input.press('Enter');
  await messages.filter({hasText: 'queued-before-delete'}).first().waitFor();
  const editable = messages.filter({hasText: 'editable-original'}).first();
  await editable.hover();
  await editable.locator('.menuTrigger a').click();
  await page.getByRole('menuitem', {name: /^(Edit|编辑)$/}).click();
  await until(async () => (await input.inputValue()) === 'editable-original');
  await input.fill('queued-edit');
  await input.press('Enter');
  await until(async () => !(await input.inputValue()));
  await input.fill('draft-kept');
  offline = true;
  await connection.ws.close({code: 1011});
  await connection.server.close();
  check((await remove(a, b)).code === 200 && (await remove(b, a)).code === 200, '另一设备与对方删除旧段');
  const next = await b.sub(a.uid);
  check(next.params?.instance && next.params.instance !== original, '重开后标识变化');
  check((await b.pub(a.uid, 'after-recreation')).params?.seq === 1, '新段从 1 开始');
  offline = false;
  await messages.filter({hasText: 'after-recreation'}).first().waitFor({timeout: 30000});
  check(!(await messages.filter({hasText: 'before-recreation'}).count()), '保留页面清除旧正文');
  await page.locator('.pending-chats summary').click();
  await sleep(2500);
  check(publishes === 1 && (await b.history(a.uid)).length === 1, '旧待发不自动投递');
  check((await input.inputValue()) === 'draft-kept', '输入框内容保留');
  const pending = page.locator('.pending-chats > div');
  const queued = pending.filter({hasText: 'queued-before-delete'});
  const uncertain = pending.filter({hasText: 'uncertain-send'});
  const edit = pending.filter({hasText: 'queued-edit'});
  check(await pending.count() === 3 && await edit.count() === 1 && /Not sent|未发送/.test(await queued.innerText()) &&
    /May have been delivered|可能已送达/.test(await uncertain.innerText()), '区分尚未发出与可能已送达');
  await queued.locator('button').last().click();
  await uncertain.locator('button').last().click();
  await until(async () => (await pending.count()) === 1);
  check(publishes === 1, '可丢弃旧待发');
  drop = false;
  page.once('dialog', dialog => dialog.accept());
  await edit.locator('button').first().click();
  await page.locator('.pending-chats').waitFor({state: 'detached'});
  await until(() => b.data.some(d => d.head?.[CMID] === id && d.content === 'queued-edit'));
  const resent = (await b.history(a.uid)).find(d => d.head?.[CMID] === id);
  check(resent?.seq === 2 && !resent.head.replace && !resent.head.reply, '对方收到普通消息，未带旧编辑序号');
  await messages.filter({hasText: 'queued-edit'}).first().waitFor();
  check(await messages.filter({hasText: 'after-recreation'}).count() === 1 &&
    await messages.filter({hasText: 'queued-edit'}).count() === 1, '新段首条和重发的编辑稿分别显示');

  const peer = await signup(nodes.at(-1));
  try {
    await peer.sub('me');
    await page.evaluate(() => { location.hash = ''; });
    await input.waitFor({state: 'detached'});
    await page.evaluate(uid => { location.hash = '#/' + uid; }, peer.uid);
    await input.waitFor();
    await page.locator('input[type=file]:not([accept]):not([data-testid])').last().setInputFiles({
      name: 'first.bin', mimeType: 'application/octet-stream', buffer: Buffer.alloc(5 << 20)
    });
    await page.locator('#image-preview .doc-card').waitFor();
    await page.locator('#image-preview [aria-label="发送消息"], #image-preview [aria-label="Send message"]').first().click();
    const found = await until(async () => {
      const list = await peer.req('get', {topic: 'me', what: 'sub'});
      return list.sub?.find(s => s.topic === a.uid && s.seq === 1);
    }, 20000, 'first attachment');
    await peer.sub(a.uid, {instance: found.instance});
    const history = await peer.history(a.uid);
    check(!!found.instance && history.length === 1 &&
      history[0].content?.ent?.some(e => e.tp === 'EX' && e.data.size === 5 << 20),
      '新联系人第一条大文件自动建聊并只发送一次');
  } finally {
    await peer.remove(); peer.close();
  }
} finally {
  await browser.close();
  await a.remove();
  await b.remove();
  a.close();
  b.close();
}
