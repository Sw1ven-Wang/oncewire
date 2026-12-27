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
  await b.pub(a.uid, 'before-recreation');
  const page = await browser.newPage();
  page.setDefaultTimeout(15000);
  let offline = false, connection, ack, id, publishes = 0;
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
      if (id && pkt.ctrl?.code === 202) { ack = true; return; }
      if (id && pkt.data?.head?.[CMID] === id) return;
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
  await page.locator('.pending-chats button').last().click();
  await page.locator('.pending-chats').waitFor({state: 'detached'});
  check(publishes === 1, '可丢弃旧待发');
} finally {
  await browser.close();
  await a.remove();
  await b.remove();
  a.close();
  b.close();
}
