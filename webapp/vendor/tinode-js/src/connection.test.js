import Connection from './connection.js';

test('reconnects spread out and never wait for more than 48 seconds', async () => {
  jest.useFakeTimers();
  class Socket {
    constructor() { setTimeout(() => this.onclose({code: 1006}), 0); }
    close() {}
  }
  Connection.setNetworkProviders(Socket, undefined);
  const delays = [];
  for (let n = 0; n < 200; n++) {
    const c = new Connection({host: 'x', secure: false, transport: 'ws', apiKey: 'k'}, '0', true);
    const mine = [];
    c.onAutoreconnectIteration = (ms, attempt) => { attempt?.catch(() => {}); if (ms > 0) mine.push(ms); };
    c.connect().catch(() => {});
    for (let i = 0; i < 8; i++) await jest.advanceTimersByTimeAsync(50000);
    c.disconnect();
    delays.push(mine);
  }
  const first = delays.map(d => d[0]);
  expect(Math.min(...first)).toBeGreaterThanOrEqual(1000);
  expect(Math.max(...first)).toBeLessThanOrEqual(3000);
  // No second gets more than two thirds of the clients.
  for (let t = 1000; t < 3000; t += 100) {
    expect(first.filter(ms => ms >= t && ms < t + 1000).length).toBeLessThan(134);
  }
  expect(Math.max(...delays.flat())).toBeLessThanOrEqual(48000);
  expect(Math.min(...delays.map(d => d[5]))).toBeGreaterThanOrEqual(16000);
  jest.useRealTimers();
});
