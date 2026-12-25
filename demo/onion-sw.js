// answers every request a viewed page makes, by asking the viewer's tab
// (js/src/viewer.js), which fetches it through tor.
//
// this worker must never let a request through to the network: the addresses
// under its scope contain the onion address being viewed.

const SCOPE = registration.scope; // .../demo/view/
const VIEWER = new URL('onion.html', self.location.href);

self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', (e) => e.waitUntil(clients.claim()));
// a tab asks for its own id, which then goes in the address of its pages.
self.addEventListener('message', (e) => { if (e.data === 'id') e.ports[0].postMessage(e.source.id); });
self.addEventListener('fetch', (e) => {
  const done = answer(e.request).catch(() => note(502, 'the viewer could not answer. reload its tab.'));
  e.respondWith(done);
});

/** Headers for everything shown in the frame. None of the site's own headers are passed on but these. */
function headersFor(prefix, extra = {}) {
  return {
    'content-security-policy': [
      'sandbox allow-same-origin allow-forms', // no allow-scripts: the page shares this origin
      "default-src 'none'", "script-src 'none'", "base-uri 'none'",
      `img-src ${prefix} data:`, `media-src ${prefix} data:`, `font-src ${prefix} data:`,
      `style-src ${prefix} 'unsafe-inline'`, `form-action ${prefix}`, "frame-ancestors 'self'",
    ].join('; '),
    'x-content-type-options': 'nosniff',
    'x-dns-prefetch-control': 'off',
    'referrer-policy': 'no-referrer',
    'cache-control': 'no-store',
    ...extra,
  };
}

const escape = (s) => String(s).replace(/[&<>"]/g, (c) => `&#${c.charCodeAt(0)};`);
function note(status, text, prefix = SCOPE) {
  const html = `<!DOCTYPE html><meta name="viewport" content="width=device-width"><title>${escape(text)}</title>
<style>:root{color-scheme:light dark}body{font:15px/1.6 ui-monospace,Menlo,Consolas,monospace;max-width:40rem;margin:2rem auto;padding:0 1.25rem;overflow-wrap:anywhere}</style>
<p>${escape(text)}</p>`;
  return new Response(html, { status, headers: headersFor(prefix, { 'content-type': 'text/html; charset=utf-8' }) });
}

/** The receiving end of pipeReadableToPort() in js/src/ports.js. */
function bodyFrom(port) {
  const WINDOW = 16;
  let due = WINDOW;
  return new ReadableStream({
    start(c) {
      port.onmessage = ({ data: m }) => {
        if (m.t === 'chunk') { due--; c.enqueue(new Uint8Array(m.buf)); }
        else if (m.t === 'end') { c.close(); port.close(); }
        else if (m.t === 'error') { c.error(new Error(m.error.message)); port.close(); }
      };
      port.postMessage({ t: 'credit', n: WINDOW });
    },
    pull() {
      if (due >= WINDOW / 2) return;
      port.postMessage({ t: 'credit', n: WINDOW - due });
      due = WINDOW;
    },
    cancel() { port.postMessage({ t: 'cancel' }); port.close(); },
  }, { highWaterMark: WINDOW });
}

async function answer(request) {
  if (!request.url.startsWith(SCOPE)) return note(404, 'this address is outside the viewer.');
  const [, id, rest] = /^([^/]*)\/?(.*)$/s.exec(request.url.slice(SCOPE.length));
  const prefix = `${SCOPE}${id}/`;
  if (rest === '_ready') return note(200, 'ready', prefix);

  // opened outside the frame, for example in a new tab. show it in a viewer.
  if (request.mode === 'navigate' && request.destination === 'document') {
    const to = new URL(VIEWER);
    to.hash = rest.replace(/^(https?)\//, '$1://');
    return Response.redirect(to.href, 302);
  }

  const tab = id && await clients.get(id);
  if (!tab) return note(410, 'the tab that opened this page is gone. open the address again.', prefix);

  const body = request.method === 'GET' || request.method === 'HEAD' ? null : await request.arrayBuffer();
  const { port1: port, port2 } = new MessageChannel();
  const reply = new Promise((resolve) => { port.onmessage = (e) => resolve(e.data); });
  request.signal?.addEventListener('abort', () => port.postMessage({ t: 'cancel' }));
  tab.postMessage({
    view: request.url, method: request.method, body,
    type: request.headers.get('content-type'), range: request.headers.get('range'),
    navigate: request.mode === 'navigate', destination: request.destination,
  }, [port2, ...(body ? [body] : [])]);

  const r = await reply;
  if (r.note) return note(r.status, r.note, prefix);
  if (r.redirect) return Response.redirect(r.redirect, r.status);
  return new Response(r.body ? bodyFrom(port) : null, { status: r.status, headers: headersFor(prefix, r.headers) });
}
