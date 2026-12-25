// shows web pages, onion sites included, in a frame whose every request goes
// through a nukemichi client. needs the service worker in demo/onion-sw.js.

import { headerText, pipeReadableToPort } from './ports.js';
import { Mapper, decodeText, parseRefresh, rewriteCss, rewriteHtml } from './rewrite.js';

// shaped like tor browser's. if left out, the real browser's user agent is sent.
const HEADERS = {
  'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:140.0) Gecko/20100101 Firefox/140.0',
  'accept-language': 'en-US,en;q=0.5',
};
const ACCEPT = {
  navigate: 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
  style: 'text/css,*/*;q=0.1',
  image: 'image/avif,image/webp,image/png,image/svg+xml,image/*;q=0.8,*/*;q=0.5',
};
const REDIRECTS = new Set([301, 302, 303, 307, 308]);
const EMPTY = new Set([204, 205, 304]);
const PASS = ['content-range', 'accept-ranges', 'content-length'];
const encoder = new TextEncoder();
// arti's errors when it found no way to an onion service, or lost the circuit
// while opening the stream. nothing was sent yet, so trying again is safe.
const UNREACHED = /hidden service circuit|Stream not connected/;
const KEEP_TRYING_MS = 75_000;
// a volunteer's snowflake proxy can be too slow for tor. a new client gets
// another one. but give each client time to connect and to replace an old
// directory from storage.
const CLIENT_CHANCE_MS = 20_000;

const isOnion = (url) => url.hostname.endsWith('.onion');

/** Turn what someone typed into a URL, or throw an Error that says what is wrong. */
export function parseAddress(text) {
  text = text.trim();
  if (!text) throw new Error('type an address first');
  let url;
  try { url = new URL(/^[a-z][a-z0-9+.-]*:\/\//i.test(text) ? text : `http://${text}`); } catch { throw new Error('that is not a web address'); }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') throw new Error('only http and https addresses work here');
  if (isOnion(url)) {
    const name = url.hostname.split('.').at(-2) ?? '';
    if (!/^[a-z2-7]{56}$/.test(name)) throw new Error(`an onion address has 56 letters and digits (a-z, 2-7) before .onion. this one has ${name.length}${name.length === 56 ? ', but some are not allowed' : ''}`);
  } else if (!url.hostname.includes('.')) throw new Error('that is not a web address');
  return url;
}

/** Exits can read and change plain http. onion services are encrypted without it. */
function upgrade(url) {
  if (url.protocol === 'http:' && !isOnion(url)) url.protocol = 'https:';
  return url;
}

function explain(url, e) {
  if (/Invalid onion address/.test(e.message)) return 'that onion address is not valid. a letter may be wrong or missing.';
  if (e.torKind === 'OnionServiceNotFound') return `tor has no record of ${url.host}. the site is offline, or the address is wrong.`;
  if (UNREACHED.test(e.message)) return `could not reach ${url.host} through tor. it may be offline. trying again can help.`;
  if (/Timeout$/.test(e.torKind)) return `${url.host} took too long to answer.`;
  if (/^Remote(Stream|Connection)/.test(e.torKind)) return `${url.host} refused the connection.`;
  if (/certificate expired/.test(e.message)) return `the security certificate of ${url.host} has expired, so this page is not opened.`;
  if (/certificate not valid for name/.test(e.message)) return `${url.host} sent a security certificate that belongs to another address, so this page is not opened.`;
  return `could not open ${url.host}: ${e.message}`;
}

async function activeWorker(url, scope) {
  if (!navigator.serviceWorker) throw new Error('this browser window has no service workers. they need https or localhost, and some private windows turn them off');
  const reg = await navigator.serviceWorker.register(url, { scope });
  await reg.update().catch(() => {});
  const worker = reg.installing ?? reg.waiting ?? reg.active;
  if (worker.state !== 'activated') {
    await new Promise((resolve, reject) => worker.addEventListener('statechange', () => {
      if (worker.state === 'activated') resolve();
      if (worker.state === 'redundant') reject(new Error('the service worker could not start'));
    }));
  }
  return worker;
}

/**
 * Show pages in `frame`.
 *
 * @param {object} o
 * @param {HTMLIFrameElement} o.frame Must have sandbox="allow-same-origin
 *   allow-forms". Never add allow-scripts: viewed pages share your origin, so
 *   their scripts could read everything it stores.
 * @param {() => object} o.connect Returns a new nukemichi client. Called
 *   again if the first one gets stuck.
 * @param {string|URL} o.worker URL of the service worker script.
 * @param {string|URL} o.scope Folder below the worker's that viewed pages live under.
 * @param {(event: {type: 'loading'|'retrying'|'showing'|'loaded'|'failed'|'leaving', url: URL, title?: string, seconds?: number}) => void} [o.onChange]
 *   'showing': the page has arrived, but maybe not its images.
 *   'failed': the frame says why the page is not shown.
 */
export async function createViewer({ frame, connect, worker, scope, onChange = () => {} }) {
  if ([...frame.sandbox].sort().join(' ') !== 'allow-forms allow-same-origin') {
    throw new Error('viewer: the frame must have sandbox="allow-same-origin allow-forms"');
  }
  scope = new URL(scope, location.href).href;
  let client = connect();
  let since = Date.now(); // when this client was made
  let answered = 0; // when it last loaded something
  await client.ready();
  const sw = await activeWorker(worker, scope);
  const id = await new Promise((resolve) => {
    const { port1, port2 } = new MessageChannel();
    port1.onmessage = (e) => resolve(e.data);
    sw.postMessage('id', [port2]);
  });
  const map = new Mapper(`${scope}${id}/`);
  let refresh = null; // { page, seconds, url }: where the shown page asked to go
  let timer = 0;
  let failed = false; // the frame shows a note of ours, not the page
  let page = new AbortController(); // cancels the page being loaded

  const current = () => { try { return map.unwrap(frame.contentWindow.location.href); } catch { return null; } };
  const go = (url) => { frame.contentWindow.location.href = map.wrap(url.href); };

  /** Fetch a page, for as long as it takes tor to find the site. */
  async function patientFetch(url, init) {
    const start = Date.now();
    let unknown = 0; // times tor's directories had no record of the site
    for (;;) {
      // one attempt can take minutes when the site itself is slow to answer.
      const slow = setTimeout(() => { if (!init.signal.aborted) onChange({ type: 'retrying', url }); }, 30_000);
      try { return await client.fetch(url, init); } catch (e) {
        if (e.torKind === 'OnionServiceNotFound' && ++unknown === 2) throw e;
        if (!UNREACHED.test(e.message) || init.signal.aborted || Date.now() - start > KEEP_TRYING_MS) throw e;
      } finally {
        clearTimeout(slow);
      }
      onChange({ type: 'retrying', url });
      if (!unknown && Date.now() - Math.max(since, start, answered) > CLIENT_CHANCE_MS) {
        client.close().catch(() => {});
        client = connect();
        since = Date.now();
      }
      await new Promise((resolve) => setTimeout(resolve, 1000));
      init.signal.throwIfAborted();
    }
  }

  /** Fetch one request of the frame. Resolves to the message onion-sw.js turns into a response. */
  async function load(m, signal) {
    let url = map.unwrap(m.view);
    if (!url) return { status: 404, note: 'that is not a web address.' };
    const { hash } = url;
    url.hash = '';
    if (m.navigate) {
      clearTimeout(timer);
      refresh = null;
      failed = false;
      const secure = upgrade(new URL(url));
      if (secure.href !== url.href) return { status: 307, redirect: map.wrap(secure.href + hash) };
      onChange({ type: 'loading', url });
    }
    const headers = { ...HEADERS, accept: ACCEPT[m.navigate ? 'navigate' : m.destination] ?? '*/*' };
    if (m.type) headers['content-type'] = m.type;
    if (m.range) headers.range = m.range;
    // like tor browser: sites that embed the same third party cannot be linked by circuit.
    const isolationKey = (m.navigate ? url : current() ?? url).hostname;

    let res;
    for (let hop = 0; ; hop++) {
      upgrade(url);
      // only the page itself is worth waiting for. one dead image must not hold it up.
      const get = m.navigate ? patientFetch : (...args) => client.fetch(...args);
      res = await get(url, {
        method: m.method, headers, signal, redirect: 'manual', anonOptions: { isolationKey },
        body: m.body?.byteLength ? new Uint8Array(m.body) : undefined,
      });
      answered = Date.now();
      const to = REDIRECTS.has(res.status) && headerText(res.headers.get('location'));
      if (!to) break;
      res.body?.cancel().catch(() => {});
      const next = new URL(to, url);
      if (!map.wrap(next.href)) return { status: 502, note: `${url.host} sent you to an address that does not work here: ${next.href}` };
      // the browser has to follow a page's redirect itself, or it would resolve links against the old address.
      if (m.navigate) return { status: res.status, redirect: map.wrap(next.href) };
      if (hop >= 20) throw new Error('too many redirects');
      url = next;
    }

    const contentType = res.headers.get('content-type') ?? '';
    const type = contentType.split(';')[0].trim().toLowerCase();
    if (EMPTY.has(res.status)) return m.navigate ? { status: 200, note: `${url.host} sent an empty reply.` } : { status: res.status };
    const { status } = res;
    const bytes = async () => new Uint8Array(await res.arrayBuffer());
    const text = (kind, s) => ({ status, headers: { 'content-type': `text/${kind}; charset=utf-8` }, body: new Blob([encoder.encode(s)]).stream() });
    const asIs = () => {
      const out = {};
      if (type) out['content-type'] = contentType;
      for (const h of PASS) if (res.headers.has(h)) out[h] = res.headers.get(h);
      return { status, headers: out, body: res.body };
    };

    if (!m.navigate) {
      if (m.destination !== 'style') return asIs();
      if (type && type !== 'text/css') return { status: 404, note: 'not a stylesheet' };
      return text('css', rewriteCss(decodeText(await bytes(), contentType).text, url.href, map));
    }

    const attached = /^\s*attachment/i.test(res.headers.get('content-disposition') ?? '');
    if (!attached && (!type || type === 'text/html' || type === 'application/xhtml+xml')) {
      const page = decodeText(await bytes(), contentType);
      const out = rewriteHtml(page.text, { url: url.href, map, charset: page.charset });
      const next = parseRefresh(headerText(res.headers.get('refresh')) ?? 'none', url.href) ?? out.refresh;
      if (next && !signal.aborted) refresh = { page: url.href, seconds: next.seconds, url: new URL(next.url) };
      return text('html', out.html);
    }
    // as a page of its own, an svg can hold html that rewriteHtml never saw. as an image it is inert.
    if (!attached && type === 'image/svg+xml') {
      res.body?.cancel().catch(() => {});
      return text('html', rewriteHtml('<!DOCTYPE html><img alt="">', { url: url.href, map }).html.replace('alt=""', () => `alt="" src="${map.wrap(url.href)}"`));
    }
    if (!attached && /^(image|audio|video)\//.test(type)) return asIs();
    if (!attached && /^text\/|^application\/(.+\+)?(json|xml|javascript)$/.test(type)) return text('plain', decodeText(await bytes(), contentType).text);
    res.body?.cancel().catch(() => {});
    const size = Number(res.headers.get('content-length'));
    return { status: 200, note: `this link is a file to download (${type || 'unknown type'}${size ? `, ${(size / 1e6).toFixed(1)} MB` : ''}). the viewer cannot save files.` };
  }

  navigator.serviceWorker.addEventListener('message', async ({ data, ports: [port] }) => {
    if (!data?.view?.startsWith(map.prefix)) return;
    const gone = new AbortController();
    port.onmessage = (e) => { if (e.data.t === 'cancel') gone.abort(); };
    if (data.navigate) {
      page.abort();
      page = gone;
    }
    let reply;
    try { reply = await load(data, gone.signal); } catch (e) {
      reply = { status: 502, note: explain(map.unwrap(data.view), e) };
    }
    const { body, ...head } = reply;
    if (data.navigate && !head.redirect && !gone.signal.aborted) {
      failed = !!head.note;
      onChange({ type: 'showing', url: map.unwrap(data.view) });
    }
    port.postMessage({ ...head, body: !!body });
    if (body) pipeReadableToPort(body, port);
  });
  navigator.serviceWorker.startMessages();

  frame.addEventListener('load', () => {
    const url = current();
    if (!url) return;
    onChange({ type: failed ? 'failed' : 'loaded', url, title: frame.contentDocument?.title });
    const next = refresh;
    refresh = null;
    if (!next || next.page !== url.href.replace(/#.*/s, '')) return;
    const seconds = Math.max(next.seconds, 1);
    if (next.url.href !== next.page) onChange({ type: 'leaving', url: next.url, seconds });
    timer = setTimeout(() => go(next.url), Math.min(seconds * 1000, 2 ** 31 - 1));
  });

  /** A request the worker misses would show the address to whoever hosts this page, so ask it first. */
  async function checkWorker() {
    const probe = document.createElement('iframe');
    probe.sandbox = 'allow-same-origin';
    probe.hidden = true;
    probe.src = `${map.prefix}_ready`;
    const loaded = new Promise((resolve) => { probe.onload = resolve; });
    document.body.append(probe);
    await loaded;
    const ok = probe.contentDocument?.title === 'ready';
    probe.remove();
    if (!ok) throw new Error('the service worker is not running. reload this tab');
  }

  return {
    /** Open a URL from parseAddress(). */
    async open(url) {
      await checkWorker();
      go(url);
    },
    reload() { if (current()) frame.contentWindow.location.reload(); },
    /** Stop loading, and stay on this page even if it asked to go elsewhere. */
    stop() {
      clearTimeout(timer);
      refresh = null;
      page.abort();
      frame.contentWindow.stop();
    },
  };
}
