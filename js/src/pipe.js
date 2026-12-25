import { sendInPieces } from './ports.js';

// byte-pipe helpers. a "socket" here is { readable, writable, close() }:
// the shape the wasm runtime (jsproxystream) consumes.

// the bridge sends a keepalive every 10 s, so a silent carrier is a dead one.
const STALL_MS = 20_000;

/**
 * Wrap a message-oriented channel (WebSocket or RTCDataChannel) as a socket.
 * `ch` must already be open and use binaryType 'arraybuffer'.
 */
export function messageChannelSocket(ch, { highWater = 1 << 20, onClose } = {}) {
  let closed = false;
  let rctl;
  let lastReceive = Date.now();
  // not every dead carrier reports it: a proxy can stop relaying, and a laptop
  // can wake up on another network.
  const watchdog = setInterval(() => {
    if (Date.now() - lastReceive < STALL_MS) return;
    finish();
    try { ch.close(); } catch {}
  }, 5000);
  const finish = (err) => {
    if (closed) return;
    closed = true;
    clearInterval(watchdog);
    try { err ? rctl.error(err) : rctl.close(); } catch {}
    onClose?.(err);
  };
  const readable = new ReadableStream({
    start(c) { rctl = c; },
    cancel() { try { ch.close(); } catch {} },
  });
  ch.onmessage = (e) => {
    if (closed) return;
    lastReceive = Date.now();
    const d = e.data;
    rctl.enqueue(d instanceof ArrayBuffer ? new Uint8Array(d) : new Uint8Array(d.buffer, d.byteOffset, d.byteLength));
  };
  ch.onclose = () => finish();
  ch.onerror = () => finish(new Error('carrier error'));

  // backpressure: wait while too much is buffered in the channel.
  const drain = () => new Promise((resolve) => {
    if (ch.bufferedAmount < highWater || closed) return resolve();
    const t = setInterval(() => {
      if (ch.bufferedAmount < highWater || closed) { clearInterval(t); resolve(); }
    }, 5);
  });
  const writable = new WritableStream({
    async write(chunk) {
      if (closed) throw new Error('carrier closed');
      await drain();
      if (typeof RTCDataChannel !== 'undefined' && ch instanceof RTCDataChannel) sendInPieces(ch, chunk);
      else ch.send(chunk);
    },
    close() { try { ch.close(); } catch {} },
    abort() { try { ch.close(); } catch {} },
  });
  return { readable, writable, close() { try { ch.close(); } catch {} finish(); } };
}
