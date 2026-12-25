// makes a web page safe to show in the viewer's frame (viewer.js).
//
// the frame runs no scripts and its content security policy blocks most
// direct requests, but not all of them: preconnect, dns-prefetch, ping and
// attributionsrc bypass it. so html attributes are kept only if they are on a
// list, and every url is pointed back into the viewer.

/** Maps urls to and from their address inside the viewer. */
export class Mapper {
  /** @param {string} prefix Absolute URL, ending in a slash, that all viewed pages live under. */
  constructor(prefix) { this.prefix = prefix; }

  /** The viewer's address for `value`, or null if it is not a web URL. */
  wrap(value, base) {
    let u;
    try { u = new URL(value, base); } catch { return null; }
    if (u.href.startsWith(this.prefix)) return u.href;
    if (u.protocol !== 'http:' && u.protocol !== 'https:') return null;
    return `${this.prefix}${u.protocol.slice(0, -1)}/${u.host}${u.pathname}${u.search}${u.hash}`;
  }

  /** The real URL behind a viewer address, or null. */
  unwrap(href) {
    if (!href.startsWith(this.prefix)) return null;
    const m = /^(https?)\/([^/?#]+)(.*)$/s.exec(href.slice(this.prefix.length));
    try { return m && new URL(`${m[1]}://${m[2]}${m[3]}`); } catch { return null; }
  }
}

// text decoding

const CHARSET = /charset\s*=\s*["']?\s*([\w.:-]+)/i;

function decoder(label, options) {
  try { return new TextDecoder(label, options); } catch { return null; }
}

/** Decode a page or stylesheet the way a browser would. */
export function decodeText(bytes, contentType = '') {
  const head = new TextDecoder('latin1').decode(bytes.subarray(0, 1024));
  const bom = bytes[0] === 0xef && bytes[1] === 0xbb && bytes[2] === 0xbf ? 'utf-8'
    : bytes[0] === 0xfe && bytes[1] === 0xff ? 'utf-16be'
    : bytes[0] === 0xff && bytes[1] === 0xfe ? 'utf-16le' : null;
  const inText = /<meta[^>]*?charset\s*=\s*["']?\s*([\w.:-]+)/i.exec(head)?.[1] ?? /^@charset "([^"]+)"/.exec(head)?.[1];
  // utf-16 was readable enough to find a label in, so it cannot be utf-16.
  const known = decoder(bom ?? CHARSET.exec(contentType)?.[1] ?? 'none') ?? decoder(inText?.replace(/^utf-16.*/i, 'utf-8') ?? 'none');
  if (known) return { text: known.decode(bytes), charset: known.encoding };
  try {
    return { text: new TextDecoder('utf-8', { fatal: true }).decode(bytes), charset: 'utf-8' };
  } catch {
    return { text: new TextDecoder('windows-1252').decode(bytes), charset: 'windows-1252' };
  }
}

// css

const CSS_URL = new RegExp([
  '(@namespace[^;]*;)', // its url is a name, not an address
  '(@import\\s*)(?:"((?:[^"\\\\]|\\\\[^])*)"|\'((?:[^\'\\\\]|\\\\[^])*)\')',
  'url\\(\\s*(?:"((?:[^"\\\\]|\\\\[^])*)"|\'((?:[^\'\\\\]|\\\\[^])*)\'|([^()"\'\\s]*))\\s*\\)',
].join('|'), 'gi');
const cssUnescape = (s) => s.replace(/\\(?:([0-9a-f]{1,6})\s?|(\r\n|[^]))/gi, (_, hex, ch) => {
  if (!hex) return /[\r\n\f]/.test(ch) ? '' : ch;
  const code = parseInt(hex, 16);
  return code && code <= 0x10ffff ? String.fromCodePoint(code) : '\ufffd';
});

/** Point every url() and @import in `css` into the viewer. */
export function rewriteCss(css, base, map) {
  return css.replace(CSS_URL, (all, namespace, atImport, i1, i2, u1, u2, u3) => {
    if (namespace) return all;
    const value = cssUnescape(i1 ?? i2 ?? u1 ?? u2 ?? u3 ?? '').trim();
    if (!atImport && (value === '' || value.startsWith('#'))) return all;
    // quotes are already percent-encoded in a parsed url; backslashes may not be.
    const url = /^data:/i.test(value) ? value.replace(/["\\\r\n\f]/g, encodeURIComponent)
      : (map.wrap(value, base) ?? 'about:invalid').replaceAll('\\', '%5C');
    return `${atImport ?? ''}url("${url}")`;
  });
}

// html

const words = (s) => new Set(s.trim().split(/\s+/));
const HTML = 'http://www.w3.org/1999/xhtml';

const REMOVE = words('script base template embed portal fencedframe param');
const UNWRAP = words('noscript object applet');
// attributes that never load or run anything.
const PLAIN = words(`
  abbr accept accept-charset align alink alt autocomplete axis bgcolor border cellpadding cellspacing char charoff
  checked class clear color cols colspan compact controls coords datetime decoding default dir dirname disabled
  enctype face for frame headers height hidden high hreflang hspace id inputmode ismap kind label lang link list
  loading loop low max maxlength media method min minlength multiple muted name nohref noshade novalidate nowrap open
  optimum pattern placeholder preload readonly required reversed role rows rowspan rules scope selected shape size
  sizes span spellcheck srclang start step summary tabindex text title translate type usemap valign value vlink
  vspace width wrap
`);
// attributes that hold one url, and the elements they mean something on.
const URLS = {
  href: words('a area link'),
  src: words('img input audio video source track'),
  poster: words('video'),
  background: words('body table thead tbody tfoot tr td th'),
  action: words('form'),
  formaction: words('button input'),
};
const EMBEDS = words('src poster background'); // these may also be data: urls

function rewriteSrcset(value, base, map) {
  const out = [];
  for (const [, url, size] of value.matchAll(/\s*([^\s,]\S*[^\s,]|[^\s,])(\s+[^,]+)?\s*(?:,|$)/g)) {
    const to = /^data:/i.test(url) ? url : map.wrap(url, base);
    if (to) out.push(to + (size ? ` ${size.trim()}` : ''));
  }
  return out.join(', ');
}

function cleanHtmlAttribute(el, name, value, ctx) {
  const { base, map, hasBase } = ctx;
  if (PLAIN.has(name) || name.startsWith('data-') || name.startsWith('aria-')) return value;
  if (name === 'style') return rewriteCss(value, base, map);
  if (name === 'srcset') return el.localName === 'img' || el.localName === 'source' ? rewriteSrcset(value, base, map) : null;
  if (!URLS[name]?.has(el.localName)) return null;
  value = value.trim();
  if (EMBEDS.has(name) && /^data:/i.test(value)) return value;
  if (name === 'href' && !hasBase && value.startsWith('#')) return value;
  // a form with no action submits to its own page, which is not what it asked for.
  return map.wrap(value, base) ?? (name.endsWith('action') ? 'about:invalid' : null);
}

const SVG_LINKED = words('a image feImage use');
function cleanForeignAttribute(el, name, value, { base, map }) {
  if (/^on|^(ping|attributionsrc|xml:base|target|download|rel)$/i.test(name)) return null;
  if (/^(xlink:)?href$/i.test(name)) {
    value = value.trim();
    if (value.startsWith('#')) return value;
    if (/^data:/i.test(value) && el.localName !== 'a') return value;
    return SVG_LINKED.has(el.localName) ? map.wrap(value, base) : null;
  }
  return rewriteCss(value, base, map);
}

const REFRESH = /^\s*(\d*)(?:\.[\d.]*)?\s*(?:[;,\s]\s*(?:url\s*=\s*)?(?:"([^"]*).*|'([^']*).*|(.*)))?$/is;
/** Parse a Refresh header or meta tag into { seconds, url }. No url means the page itself. */
export function parseRefresh(content, base) {
  const m = REFRESH.exec(content);
  if (!m) return null;
  const url = (m[2] ?? m[3] ?? m[4] ?? '').trim();
  try { return { seconds: Number(m[1] || 0), url: new URL(url || base, base).href }; } catch { return null; }
}

/** Clean one parsed document in place. */
function clean(doc, ctx) {
  const comments = doc.createTreeWalker(doc, NodeFilter.SHOW_COMMENT | NodeFilter.SHOW_PROCESSING_INSTRUCTION);
  const drop = [];
  while (comments.nextNode()) drop.push(comments.currentNode);
  for (const n of drop) n.remove();

  const framed = (el) => {
    const url = map.wrap(el.getAttribute('src') ?? '', base);
    if (!el.getAttribute('src') || !url) return [];
    const a = doc.createElement('a');
    a.href = url;
    a.textContent = `[embedded page: ${map.unwrap(url)?.host ?? 'open'}]`;
    return [a];
  };
  const { base, map } = ctx;

  const frameset = doc.querySelector('frameset');
  if (frameset) {
    const body = doc.createElement('body');
    for (const f of doc.querySelectorAll('frame')) {
      const p = doc.createElement('p');
      p.append(...framed(f));
      body.append(p);
    }
    frameset.replaceWith(body);
  }

  for (const el of doc.querySelectorAll('*')) {
    const tag = el.localName.toLowerCase();
    if (REMOVE.has(tag)) { el.remove(); continue; }
    if (UNWRAP.has(tag)) { el.replaceWith(...el.childNodes); continue; }
    if (tag === 'iframe' || tag === 'frame') { el.replaceWith(...framed(el)); continue; }
    if (tag === 'plaintext') {
      const pre = doc.createElement('pre');
      pre.append(...el.childNodes);
      el.replaceWith(pre);
      continue;
    }
    if (tag === 'meta') {
      if (/^refresh$/i.test(el.getAttribute('http-equiv') ?? '')) ctx.refresh ??= parseRefresh(el.getAttribute('content') ?? '', base);
      const name = el.getAttribute('name')?.toLowerCase();
      const content = el.getAttribute('content') ?? '';
      if (name !== 'viewport' && name !== 'color-scheme') { el.remove(); continue; }
      for (const a of [...el.attributes]) el.removeAttributeNode(a);
      el.setAttribute('name', name);
      el.setAttribute('content', content);
      continue;
    }
    if (tag === 'link') {
      const rel = words((el.getAttribute('rel') ?? '').toLowerCase());
      if (!rel.has('stylesheet') || rel.has('alternate')) { el.remove(); continue; }
    }
    // svg can animate a link's address after it was cleaned.
    if ((tag === 'animate' || tag === 'set') && /href/i.test(el.getAttribute('attributeName') ?? '')) { el.remove(); continue; }

    const attribute = el.namespaceURI === HTML ? cleanHtmlAttribute : cleanForeignAttribute;
    for (const a of [...el.attributes]) {
      const value = attribute(el, a.name, a.value, ctx);
      if (value === null) el.removeAttributeNode(a);
      else if (value !== a.value) a.value = value;
    }
    if (tag === 'link') el.setAttribute('rel', 'stylesheet');
    if (tag === 'style') el.textContent = rewriteCss(el.textContent, base, map);
    if (tag === 'form' && ctx.charset !== 'utf-8' && !el.hasAttribute('accept-charset')) el.setAttribute('accept-charset', ctx.charset);
    // the parser drops one leading newline here, so give it one to drop.
    if ((tag === 'pre' || tag === 'textarea' || tag === 'listing') && el.firstChild?.nodeType === 3 && el.firstChild.data.startsWith('\n')) el.firstChild.data = `\n${el.firstChild.data}`;
  }
}

/**
 * Rewrite a page for the viewer.
 * @param {string} text
 * @param {{url: string, map: Mapper, charset?: string}} options
 * @returns {{html: string, refresh: {seconds: number, url: string} | null}}
 *   refresh: where the page asked to go next. The frame ignores such requests.
 */
export function rewriteHtml(text, { url, map, charset = 'utf-8' }) {
  const parser = new DOMParser();
  let refresh;
  let base = url;
  let html = text;
  // markup can be written so that it parses to something else the second time.
  // clean until parsing our own output again changes nothing.
  for (let pass = 0; pass < 8; pass++) {
    const doc = parser.parseFromString(html, 'text/html');
    const baseEl = pass === 0 && doc.querySelector('base[href]');
    if (baseEl) try { base = new URL(baseEl.getAttribute('href'), url).href; } catch {}
    const ctx = { base, map, charset, hasBase: !!baseEl, refresh };
    clean(doc, ctx);
    refresh = ctx.refresh;
    const out = (doc.compatMode === 'BackCompat' ? '' : '<!DOCTYPE html>') + doc.documentElement.outerHTML;
    if (out === html) return { html, refresh: refresh ?? null };
    html = out;
  }
  throw new Error('this page is written in a way that cannot be cleaned safely');
}
