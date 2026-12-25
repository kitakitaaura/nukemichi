// worker entry: runs the tor engine (wasm arti, tls, http) off the main
// thread. the main thread only does what workers cannot: webrtc signaling.

import { createEngine } from './engine.js';
import {
  pipeReadableToPort, portToReadable, portToWritableSink, writableToPort,
  portChannel, serializeError,
} from './ports.js';

let engine = null;
const aborts = new Map();
const services = new Map(); // hosted onion services, by the id of their host call
let rtcSeq = 0;
const rtcWaiters = new Map();

const reply = (id, value, transfer) => postMessage({ id, ok: true, value }, transfer ?? []);
const fail = (id, e) => postMessage({ id, ok: false, error: serializeError(e) });
const log = (level, target, msg) => postMessage({ log: [level, target, msg] });

// ask the main thread for a webrtc data channel; bytes come over a port.
function openRtcViaMain(fingerprint) {
  const rid = ++rtcSeq;
  return new Promise((resolve, reject) => {
    rtcWaiters.set(rid, { resolve, reject });
    postMessage({ rtc: { rid, fingerprint } });
  });
}

const ops = {
  async create(id, opts) {
    engine = await createEngine({ ...opts, log, openRtc: openRtcViaMain });
    reply(id, engine.timings);
  },
  async fetch(id, { url, init, bodyPort }) {
    const ac = new AbortController();
    aborts.set(id, ac);
    try {
      const body = bodyPort ? portToReadable(bodyPort) : init.body;
      const res = await engine.fetch(url, { ...init, body, signal: ac.signal });
      let port = null;
      if (res.body) {
        const ch = new MessageChannel();
        pipeReadableToPort(res.body, ch.port1);
        port = ch.port2;
      }
      reply(id, { status: res.status, headers: [...res.headers], port }, port ? [port] : []);
    } finally {
      aborts.delete(id);
    }
  },
  async connect(id, { host, port, options }) {
    const sock = await engine.connect(host, port, options);
    const r = new MessageChannel();
    const w = new MessageChannel();
    pipeReadableToPort(sock.readable, r.port1);
    portToWritableSink(w.port1, sock.writable);
    reply(id, { readPort: r.port2, writePort: w.port2 }, [r.port2, w.port2]);
  },
  async host(id, { key, port }) {
    const service = engine.host(key, port, (sock) => {
      const r = new MessageChannel();
      const w = new MessageChannel();
      pipeReadableToPort(sock.readable, r.port1);
      portToWritableSink(w.port1, sock.writable);
      postMessage({ stream: { service: id, readPort: r.port2, writePort: w.port2 } }, [r.port2, w.port2]);
    });
    services.set(id, service);
    reply(id, { address: service.address });
  },
  async hostStatus(id, { service }) { reply(id, services.get(service)?.status ?? 'Stopped'); },
  async hostClose(id, { service }) { services.get(service)?.free(); services.delete(service); reply(id); },
  async abort(id, { target }) { aborts.get(target)?.abort(); reply(id); },
  async stats(id) { reply(id, { ...engine.stats(), status: engine.status() }); },
  async close(id) { await engine?.close(); engine = null; reply(id); },
};

onmessage = async (ev) => {
  const m = ev.data;
  if (m.rtcResult) {
    const w = rtcWaiters.get(m.rtcResult.rid);
    rtcWaiters.delete(m.rtcResult.rid);
    if (m.rtcResult.error) w?.reject(new Error(m.rtcResult.error));
    else w?.resolve(portChannel(m.rtcResult.port));
    return;
  }
  const op = ops[m.op];
  if (!op) return fail(m.id, new Error(`unknown op ${m.op}`));
  try { await op(m.id, m.args ?? {}); } catch (e) { fail(m.id, e); }
};

// exported only so bundlers keep the module; unused.
export { writableToPort };
