// snowflake carriers: the byte pipes the wasm snowflake layer runs over.
//
// - 'webrtc': ask the snowflake broker for a volunteer proxy, open a webrtc
//   data channel to it. the proxy relays bytes to the bridge. this is how
//   tor browser uses snowflake. needs rtcpeerconnection (main thread only).
// - 'websocket': open a websocket straight to the bridge's websocket endpoint
//   (the one proxies use). no volunteer proxy involved. works in workers.
//
// both carry the same turbo tunnel / kcp / smux stream, which the wasm side
// speaks. redials after a carrier dies reuse the session.

import { messageChannelSocket } from './pipe.js';

/** Tor's built-in Snowflake bridges (bridges.torproject.org moat "builtin"). */
export const BRIDGES = {
  'snowflake-01': {
    line: '192.0.2.3:80 2B280B23E1107BB62ABFC40DDCC8824814F80A72',
    fingerprint: '2B280B23E1107BB62ABFC40DDCC8824814F80A72',
    websocket: 'wss://snowflake.torproject.net/',
  },
  'snowflake-02': {
    line: '192.0.2.4:80 8838024498816A039FCBBAB14E6F40A0843051FA',
    fingerprint: '8838024498816A039FCBBAB14E6F40A0843051FA',
    websocket: null,
  },
};

/** The broker, and the CDN address Tor's built-in bridge lines use for it. */
export const BROKERS = ['https://snowflake-broker.torproject.net/', 'https://1098762253.rsc.cdn77.org/'];
let brokerIndex = 0; // moves on when a broker does not answer

/** STUN servers from the built-in bridge lines. */
export const ICE_SERVERS = [{
  urls: [
    'stun:stun.epygi.com:3478', 'stun:stun.uls.co.za:3478', 'stun:stun.voipgate.com:3478',
    'stun:stun.mixvoip.com:3478', 'stun:stun.telnyx.com:3478', 'stun:stun.hot-chilli.net:3478',
    'stun:stun.fitauto.ru:3478', 'stun:stun.m-online.net:3478',
  ],
}];

const withTimeout = (p, ms, what) => Promise.race([
  p,
  new Promise((_, rej) => setTimeout(() => rej(new Error(`${what} timed out after ${ms} ms`)), ms)),
]);

function bridgeByAddr(addr) {
  for (const b of Object.values(BRIDGES)) if (b.line.startsWith(addr + ' ')) return b;
  throw new Error(`unknown Snowflake bridge address ${addr}`);
}

/**
 * Rendezvous with the broker and open a WebRTC data channel to a proxy.
 * Resolves to the open RTCDataChannel and its RTCPeerConnection.
 */
export async function openDataChannel(fingerprint, { iceServers = ICE_SERVERS, log } = {}) {
  const pc = new RTCPeerConnection({ iceServers });
  const dc = pc.createDataChannel(crypto.randomUUID(), { ordered: true });
  dc.binaryType = 'arraybuffer';
  try {
    await pc.setLocalDescription(await pc.createOffer());
    // snowflake does not trickle ice: send the offer with all candidates.
    await withTimeout(new Promise((resolve) => {
      if (pc.iceGatheringState === 'complete') return resolve();
      pc.addEventListener('icegatheringstatechange', () => {
        if (pc.iceGatheringState === 'complete') resolve();
      });
    }), 5000, 'ICE gathering').catch(() => {}); // use what we have
    const offer = JSON.stringify({ type: 'offer', sdp: pc.localDescription.sdp });
    const body = '1.0\n' + JSON.stringify({ offer, nat: 'unknown', fingerprint });
    const t0 = performance.now();
    const broker = BROKERS[brokerIndex % BROKERS.length];
    let msg;
    try {
      // it answers within seconds, unless the network went away under the request.
      const res = await fetch(broker + 'client', { method: 'POST', body, signal: AbortSignal.timeout(15000) });
      msg = await res.json();
    } catch (e) {
      brokerIndex++;
      throw new Error(`broker ${new URL(broker).host}: ${e.message}`);
    }
    if (msg.error) throw new Error(`broker: ${msg.error}`);
    if (!msg.answer) throw new Error('broker: no answer');
    log?.('info', 'snowflake', `broker matched a proxy in ${Math.round(performance.now() - t0)} ms`);
    const answer = JSON.parse(msg.answer);
    await pc.setRemoteDescription({ type: 'answer', sdp: answer.sdp });
    await withTimeout(new Promise((resolve, reject) => {
      if (dc.readyState === 'open') return resolve();
      dc.onopen = () => resolve();
      dc.onerror = () => reject(new Error('data channel error'));
      dc.onclose = () => reject(new Error('data channel closed before open'));
    }), 10000, 'data channel open'); // many proxies are unreachable: move on to the next
    // when a proxy vanishes, the connection fails but the channel stays "open"
    // and never fires close. say so, or the carrier is never replaced.
    pc.addEventListener('connectionstatechange', () => {
      if (pc.connectionState === 'failed') dc.dispatchEvent(new Event('close'));
    });
    return { dc, pc };
  } catch (e) {
    pc.close();
    throw e;
  }
}

/** Open a WebSocket to the bridge (no proxy). */
export async function openBridgeWebSocket(url) {
  const ws = new WebSocket(url);
  ws.binaryType = 'arraybuffer';
  await withTimeout(new Promise((resolve, reject) => {
    ws.onopen = () => resolve();
    ws.onerror = () => reject(new Error(`WebSocket to ${url} failed`));
  }), 30000, 'WebSocket open');
  return ws;
}

/**
 * Build the connect function the wasm runtime calls. It is only ever asked
 * for Snowflake carriers ("snowflake:<addr>"); any other target is refused,
 * because with bridges on, Arti must not dial relays directly.
 *
 * `openRtc(fingerprint)` returns an open RTCDataChannel-like object; it is
 * injected so that a worker can ask the main thread for one.
 */
export function makeConnectFn({ transport, log, openRtc, onCarrier }) {
  return async (target) => {
    if (!target.startsWith('snowflake:')) {
      throw new Error(`refusing direct connection to ${target}: Nukemichi only connects via Snowflake`);
    }
    const bridge = bridgeByAddr(target.slice('snowflake:'.length));
    const t0 = performance.now();
    let sock;
    if (transport === 'websocket') {
      if (!bridge.websocket) throw new Error('this bridge has no WebSocket endpoint');
      const ws = await openBridgeWebSocket(bridge.websocket);
      sock = messageChannelSocket(ws);
    } else {
      const ch = await openRtc(bridge.fingerprint);
      sock = messageChannelSocket(ch.dc ?? ch, { onClose: () => ch.pc?.close() });
    }
    const ms = Math.round(performance.now() - t0);
    log?.('info', 'snowflake', `${transport} carrier open in ${ms} ms`);
    onCarrier?.({ transport, ms });
    return sock;
  };
}
