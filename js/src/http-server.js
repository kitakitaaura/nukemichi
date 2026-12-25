// a small http/1.1 server for one connection at a time, over the
// { readable, writable } pairs that client.host() delivers.
//
// GET and HEAD only: a request with a body is refused.

const MAX_HEAD = 16 * 1024;
const IDLE_MS = 60_000;

const REASONS = {
  200: 'OK', 206: 'Partial Content', 301: 'Moved Permanently', 400: 'Bad Request', 404: 'Not Found',
  405: 'Method Not Allowed', 416: 'Range Not Satisfiable', 431: 'Request Header Fields Too Large',
  500: 'Internal Server Error',
};

/** A plain-text reply for a status code. */
export function textReply(status, headers = {}) {
  return { status, headers: { 'content-type': 'text/plain; charset=utf-8', ...headers }, body: new Blob([`${status} ${REASONS[status]}\n`]) };
}

/** Index just past the blank line that ends the request head, or -1. */
function headEnd(buf) {
  for (let i = 3; i < buf.length; i++) {
    if (buf[i] === 10 && buf[i - 1] === 13 && buf[i - 2] === 10 && buf[i - 3] === 13) return i + 1;
  }
  return -1;
}

/** Parse a request head. Returns null if it is malformed. */
export function parseHead(text) {
  const [first, ...lines] = text.split('\r\n');
  const m = /^([A-Z]+) (\S+) HTTP\/1\.([01])$/.exec(first);
  if (!m) return null;
  const headers = new Headers();
  for (const line of lines) {
    if (!line) continue;
    const colon = line.indexOf(':');
    if (colon < 1) return null;
    try { headers.append(line.slice(0, colon), line.slice(colon + 1).trim()); } catch { return null; }
  }
  let path;
  try {
    // resolves "." and ".."; also accepts the absolute form (GET http://host/x).
    path = new URL(m[2].startsWith('/') ? `http://site${m[2]}` : m[2]).pathname;
  } catch { return null; }
  const connection = (headers.get('connection') ?? '').toLowerCase();
  return { method: m[1], path, headers, keepAlive: m[3] === '1' ? !connection.includes('close') : connection.includes('keep-alive') };
}

/** Apply a single-range Range header to a 200 reply. */
export function applyRange(reply, range) {
  const size = reply.body.size;
  const m = /^bytes=(\d*)-(\d*)$/.exec(range ?? '');
  if (reply.status !== 200 || !m || (!m[1] && !m[2])) return reply;
  const start = m[1] ? Number(m[1]) : Math.max(0, size - Number(m[2]));
  const end = m[1] && m[2] ? Math.min(Number(m[2]), size - 1) : size - 1;
  if (start > end || start >= size) return textReply(416, { 'content-range': `bytes */${size}` });
  return {
    status: 206,
    headers: { ...reply.headers, 'content-range': `bytes ${start}-${end}/${size}` },
    body: reply.body.slice(start, end + 1),
  };
}

/**
 * Answer requests on one connection until either side is done with it.
 *
 * @param {{readable: ReadableStream<Uint8Array>, writable: WritableStream<Uint8Array>}} socket
 * @param {(req: {method: string, path: string, headers: Headers}) => Promise<{status: number, headers: object, body: Blob}>} handler
 *   `path` is still percent-encoded, with "." and ".." resolved.
 * @param {object} [options]
 * @param {(r: {method: string, path: string, status: number, bytes: number}) => void} [options.onRequest]
 * @param {AbortSignal} [options.signal] cuts the connection, even mid-reply.
 */
export async function serveHttp({ readable, writable }, handler, { onRequest, signal } = {}) {
  const reader = readable.getReader();
  const writer = writable.getWriter();
  let buf = new Uint8Array(0);
  let idle;
  const cut = () => {
    reader.cancel().catch(() => {});
    writer.abort().catch(() => {});
  };
  signal?.addEventListener('abort', cut);
  if (signal?.aborted) cut();
  try {
    for (;;) {
      let end;
      while ((end = headEnd(buf)) < 0 && buf.length <= MAX_HEAD) {
        idle = setTimeout(() => reader.cancel().catch(() => {}), IDLE_MS);
        const { value, done } = await reader.read();
        clearTimeout(idle);
        if (done) return;
        const next = new Uint8Array(buf.length + value.length);
        next.set(buf);
        next.set(value, buf.length);
        buf = next;
      }

      let req = null;
      let reply;
      if (end < 0 || end > MAX_HEAD) {
        reply = textReply(431);
      } else {
        req = parseHead(new TextDecoder('latin1').decode(buf.subarray(0, end - 4)));
        buf = buf.slice(end);
        if (!req) reply = textReply(400);
        else if (req.method !== 'GET' && req.method !== 'HEAD') reply = textReply(405, { allow: 'GET, HEAD' });
        // the body would be read as the next request.
        else if (req.headers.has('transfer-encoding') || Number(req.headers.get('content-length') ?? 0) !== 0) reply = textReply(400);
        else {
          try {
            reply = await handler(req);
            if (req.method === 'GET') reply = applyRange(reply, req.headers.get('range'));
          } catch (e) {
            console.error('nukemichi: request handler failed', e);
            reply = textReply(500);
          }
        }
      }

      const keepAlive = !!req?.keepAlive && ![400, 405, 431].includes(reply.status);
      const head = [`HTTP/1.1 ${reply.status} ${REASONS[reply.status]}`];
      for (const [k, v] of Object.entries(reply.headers)) head.push(`${k}: ${v}`);
      head.push(`content-length: ${reply.body.size}`, 'accept-ranges: bytes', `connection: ${keepAlive ? 'keep-alive' : 'close'}`, '', '');
      await writer.write(new TextEncoder().encode(head.join('\r\n')));
      if (req?.method !== 'HEAD') {
        for await (const chunk of chunks(reply.body)) await writer.write(chunk);
      }
      onRequest?.({ method: req?.method ?? '?', path: req?.path ?? '?', status: reply.status, bytes: req?.method === 'HEAD' ? 0 : reply.body.size });
      if (!keepAlive) return;
    }
  } finally {
    clearTimeout(idle);
    signal?.removeEventListener('abort', cut);
    // both halves must go before the tor stream closes.
    await writer.close().catch(() => {});
    await reader.cancel().catch(() => {});
  }
}

// webkit has no async iteration over readablestream.
async function* chunks(blob) {
  const reader = blob.stream().getReader();
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) return;
      yield value;
    }
  } finally {
    reader.cancel().catch(() => {});
  }
}
