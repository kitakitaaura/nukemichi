// the hosted site: its files (in the origin private file system), its onion
// key (in indexeddb), and the request handler that serves the files.

import { IndexedDBStorage } from './storage.js';
import { textReply } from './http-server.js';

const TYPES = {
  html: 'text/html; charset=utf-8', htm: 'text/html; charset=utf-8', css: 'text/css; charset=utf-8',
  js: 'text/javascript; charset=utf-8', mjs: 'text/javascript; charset=utf-8', json: 'application/json',
  txt: 'text/plain; charset=utf-8', md: 'text/plain; charset=utf-8', xml: 'application/xml', wasm: 'application/wasm',
  svg: 'image/svg+xml', png: 'image/png', jpg: 'image/jpeg', jpeg: 'image/jpeg', gif: 'image/gif',
  webp: 'image/webp', avif: 'image/avif', ico: 'image/x-icon', woff: 'font/woff', woff2: 'font/woff2',
  ttf: 'font/ttf', otf: 'font/otf', mp3: 'audio/mpeg', ogg: 'audio/ogg', wav: 'audio/wav', flac: 'audio/flac',
  mp4: 'video/mp4', webm: 'video/webm', pdf: 'application/pdf', zip: 'application/zip',
};
const typeOf = (name) => TYPES[name.split('.').pop().toLowerCase()] ?? 'application/octet-stream';

const escapeHtml = (s) => s.replace(/[&<>"']/g, (c) => `&#${c.charCodeAt(0)};`);

/** Look up a path in a directory handle. Returns a handle, or null. */
async function lookup(root, segments) {
  let here = root;
  for (const [i, name] of segments.entries()) {
    try {
      here = await here.getDirectoryHandle(name);
    } catch (e) {
      if (e.name !== 'TypeMismatchError' || i !== segments.length - 1) return null;
      return here.getFileHandle(name);
    }
  }
  return here;
}

async function listing(dir, path) {
  const rows = [];
  for await (const [name, handle] of dir.entries()) rows.push(name + (handle.kind === 'directory' ? '/' : ''));
  rows.sort();
  if (path !== '/') rows.unshift('../');
  const title = escapeHtml(decodeURIComponent(path));
  const links = rows.map((r) => `<li><a href="./${escapeHtml(r === '../' ? r : encodeURIComponent(r).replace(/%2F$/, '/'))}">${escapeHtml(r)}</a></li>`);
  return `<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>${title}</title><h1>${title}</h1><ul>${links.join('')}</ul>\n`;
}

/** A serveHttp() handler for the files under a FileSystemDirectoryHandle. */
export function folderHandler(root) {
  return async ({ path }) => {
    let segments;
    try { segments = path.split('/').slice(1).map(decodeURIComponent); } catch { return textReply(400); }
    const wantsDir = segments.at(-1) === '';
    if (wantsDir) segments.pop();
    if (segments.some((s) => !s || s === '.' || s === '..' || s.includes('/'))) return textReply(404);

    let found = await lookup(root, segments);
    if (!found || (found.kind === 'file' && wantsDir)) return textReply(404);
    if (found.kind === 'directory') {
      // relative links inside the page need the slash.
      if (!wantsDir) return textReply(301, { location: `${path}/` });
      const index = await lookup(found, ['index.html']);
      if (index?.kind !== 'file') {
        return { status: 200, headers: { 'content-type': TYPES.html }, body: new Blob([await listing(found, path)]) };
      }
      found = index;
    }
    return { status: 200, headers: { 'content-type': typeOf(found.name) }, body: await found.getFile() };
  };
}

// reading what the user picked: both return [{ path: string[], file: File }].

const readEntries = (reader) => new Promise((resolve, reject) => reader.readEntries(resolve, reject));

/** Files from a drop event. Call it before the event handler returns. */
export function filesFromDrop(dataTransfer) {
  const entries = [...dataTransfer.items].map((i) => i.webkitGetAsEntry?.()).filter(Boolean);
  return (async () => {
    const out = [];
    const walk = async (entry, path) => {
      if (entry.isFile) {
        out.push({ path: [...path, entry.name], file: await new Promise((resolve, reject) => entry.file(resolve, reject)) });
        return;
      }
      const reader = entry.createReader();
      // each call returns a batch; an empty one is the end.
      for (let batch; (batch = await readEntries(reader)).length;) {
        for (const e of batch) await walk(e, [...path, entry.name]);
      }
    };
    for (const e of entries) await walk(e, []);
    // one dropped folder is the site itself, not a folder inside it.
    if (entries.length === 1 && entries[0].isDirectory) for (const f of out) f.path.shift();
    return out;
  })();
}

/** Files from an <input type="file" webkitdirectory>. */
export function filesFromInput(input) {
  return [...input.files].map((file) => ({ path: file.webkitRelativePath.split('/').slice(1), file }));
}

/** The saved site and key of this origin. One tab may hold it at a time. */
export class SiteStore {
  constructor(name = 'nukemichi-host') {
    this.name = name;
    this.kv = new IndexedDBStorage(name);
  }

  /** Resolves to false if another tab has the site open. */
  open() { return this.kv.tryLock(); }

  /** The 32-byte key behind the address; made on first use. */
  async key() {
    let key = await this.kv.get('key');
    if (!key) {
      key = crypto.getRandomValues(new Uint8Array(32));
      await this.kv.set('key', key);
      // ask the browser not to evict it: losing the key loses the address.
      await navigator.storage.persist?.().catch(() => {});
    }
    return key;
  }

  async #parent() {
    return (await navigator.storage.getDirectory()).getDirectoryHandle(this.name, { create: true });
  }

  /** `{ root, files, bytes }` of the saved site, or null. */
  async load() {
    const site = await this.kv.get('site');
    if (!site) return null;
    return { ...site, root: await (await this.#parent()).getDirectoryHandle(site.dir) };
  }

  /**
   * Replace the site. Hidden files (.git, .env, ...) are left out.
   * The old site stays in place until the new one is complete.
   */
  async save(picked, onProgress) {
    const files = picked.filter((f) => !f.path.some((p) => p.startsWith('.')));
    if (!files.length) throw new Error('there are no files to host in there');
    const parent = await this.#parent();
    const dir = `site-${crypto.randomUUID()}`;
    let bytes = 0;
    try {
      const root = await parent.getDirectoryHandle(dir, { create: true });
      for (const [i, { path, file }] of files.entries()) {
        let here = root;
        for (const name of path.slice(0, -1)) here = await here.getDirectoryHandle(name, { create: true });
        const out = await (await here.getFileHandle(path.at(-1), { create: true })).createWritable();
        await file.stream().pipeTo(out);
        bytes += file.size;
        onProgress?.(i + 1, files.length);
      }
    } catch (e) {
      await parent.removeEntry(dir, { recursive: true }).catch(() => {});
      throw e;
    }
    await this.kv.set('site', { dir, files: files.length, bytes, hidden: picked.length - files.length });
    await this.#sweep(dir);
    return this.load();
  }

  /** Delete the files. The key stays, so the next site gets the same address. */
  async remove() {
    await this.kv.delete('site');
    await this.#sweep(null);
  }

  /** Delete every stored site but `keep`, including any a crash left half-copied. */
  async #sweep(keep) {
    const parent = await this.#parent();
    const names = [];
    for await (const name of parent.keys()) if (name !== keep) names.push(name);
    for (const name of names) await parent.removeEntry(name, { recursive: true }).catch(() => {});
  }
}
