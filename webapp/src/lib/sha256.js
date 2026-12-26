// Incremental SHA-256. crypto.subtle needs the whole file in memory and does
// not exist on pages opened over plain http from another computer.
const K = new Uint32Array(64);
const START = new Uint32Array(8);
for (let n = 2, i = 0; i < 64; n++) {
  let prime = true;
  for (let d = 2; d * d <= n; d++) if (n % d === 0) { prime = false; break; }
  if (!prime) continue;
  const fraction = x => (x - Math.floor(x)) * 4294967296;
  if (i < 8) START[i] = fraction(Math.sqrt(n));
  K[i++] = fraction(Math.cbrt(n));
}

export class Sha256 {
  state = START.slice();
  words = new Uint32Array(64);
  rest = new Uint8Array(64);
  held = 0;
  length = 0;

  update(bytes) {
    this.length += bytes.length;
    let at = 0;
    if (this.held) {
      at = Math.min(64 - this.held, bytes.length);
      this.rest.set(bytes.subarray(0, at), this.held);
      this.held += at;
      if (this.held < 64) return this;
      this.block(this.rest, 0);
      this.held = 0;
    }
    for (; at + 64 <= bytes.length; at += 64) this.block(bytes, at);
    this.rest.set(bytes.subarray(at));
    this.held = bytes.length - at;
    return this;
  }

  block(bytes, at) {
    const {state, words: w} = this;
    for (let i = 0; i < 16; i++, at += 4) {
      w[i] = bytes[at] << 24 | bytes[at + 1] << 16 | bytes[at + 2] << 8 | bytes[at + 3];
    }
    for (let i = 16; i < 64; i++) {
      const x = w[i - 15], y = w[i - 2];
      w[i] = w[i - 16] + w[i - 7] + ((x >>> 7 | x << 25) ^ (x >>> 18 | x << 14) ^ x >>> 3) +
        ((y >>> 17 | y << 15) ^ (y >>> 19 | y << 13) ^ y >>> 10);
    }
    let [a, b, c, d, e, f, g, h] = state;
    for (let i = 0; i < 64; i++) {
      const t = h + ((e >>> 6 | e << 26) ^ (e >>> 11 | e << 21) ^ (e >>> 25 | e << 7)) + (e & f ^ ~e & g) + K[i] + w[i] | 0;
      const u = ((a >>> 2 | a << 30) ^ (a >>> 13 | a << 19) ^ (a >>> 22 | a << 10)) + (a & b ^ a & c ^ b & c) | 0;
      h = g; g = f; f = e; e = d + t | 0; d = c; c = b; b = a; a = t + u | 0;
    }
    state[0] += a; state[1] += b; state[2] += c; state[3] += d;
    state[4] += e; state[5] += f; state[6] += g; state[7] += h;
  }

  hex() {
    const length = this.length, tail = new Uint8Array((this.held < 56 ? 64 : 128) - this.held);
    tail[0] = 0x80;
    const view = new DataView(tail.buffer);
    view.setUint32(tail.length - 8, Math.floor(length / 0x20000000));
    view.setUint32(tail.length - 4, length << 3);
    this.update(tail);
    return Array.from(this.state, x => x.toString(16).padStart(8, '0')).join('');
  }
}

const PIECE = 1 << 20;

// Hashes the file and all its chunks in one pass. Every piece is read
// asynchronously, which leaves the page responsive.
export async function hashFile(file, chunkSize, {signal, onProgress} = {}) {
  const whole = new Sha256(), chunks = [];
  let chunk = new Sha256();
  for (let at = 0; at < file.size;) {
    signal?.throwIfAborted();
    const end = Math.min(file.size, at + PIECE, (Math.floor(at / chunkSize) + 1) * chunkSize);
    const bytes = new Uint8Array(await file.slice(at, end).arrayBuffer());
    if (bytes.length !== end - at) throw new Error('File changed');
    whole.update(bytes);
    chunk.update(bytes);
    at = end;
    if (at % chunkSize === 0 || at === file.size) {
      chunks.push(chunk.hex());
      chunk = new Sha256();
    }
    onProgress?.(at / file.size);
    await new Promise(done => setTimeout(done));
  }
  return {whole: whole.hex(), chunks};
}
