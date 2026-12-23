// Packages Tessera's TV apps: the Roku sideload zip, a Tizen .wgt (unsigned) and a webOS .ipk, each linted first.
// `node tv/package.mjs [--out DIR] [--edge URL] [--backend-url URL] [--playback-id ID]`
import { deflateRawSync, inflateRawSync, deflateSync, gzipSync } from "node:zlib";
import { readFileSync, readdirSync, statSync, mkdirSync, writeFileSync } from "node:fs";
import { dirname, join, relative, sep } from "node:path";
import { fileURLToPath } from "node:url";
import { tmpdir } from "node:os";

export const TV = dirname(fileURLToPath(import.meta.url));
const PLAYER = join(TV, "..", "player", "tessera-player.js");

// ---- archives ----

const CRC = new Int32Array(256).map((_, n) => {
  let c = n;
  for (let k = 0; k < 8; k++) c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
  return c;
});
export function crc32(buf) {
  let c = -1;
  for (const b of buf) c = CRC[(c ^ b) & 0xff] ^ (c >>> 8);
  return (c ^ -1) >>> 0;
}

/** A zip (deflate, fixed 1980-01-01 timestamps so builds are reproducible). `files`: `[{name, data}]`. */
export function zip(files) {
  const locals = [];
  const central = [];
  let offset = 0;
  for (const { name, data } of files) {
    const n = Buffer.from(name, "utf8");
    const raw = Buffer.from(data);
    const packed = deflateRawSync(raw);
    const crc = crc32(raw);
    const head = Buffer.alloc(30);
    head.writeUInt32LE(0x04034b50, 0);
    head.writeUInt16LE(20, 4);
    head.writeUInt16LE(0x0800, 6); // UTF-8 names
    head.writeUInt16LE(8, 8);
    head.writeUInt16LE(0, 10);
    head.writeUInt16LE(0x21, 12);
    head.writeUInt32LE(crc, 14);
    head.writeUInt32LE(packed.length, 18);
    head.writeUInt32LE(raw.length, 22);
    head.writeUInt16LE(n.length, 26);
    locals.push(head, n, packed);
    const c = Buffer.alloc(46);
    c.writeUInt32LE(0x02014b50, 0);
    c.writeUInt16LE(20, 4);
    head.copy(c, 6, 4, 30);
    c.writeUInt32LE(offset, 42);
    central.push(c, n);
    offset += head.length + n.length + packed.length;
  }
  const cd = Buffer.concat(central);
  const end = Buffer.alloc(22);
  end.writeUInt32LE(0x06054b50, 0);
  end.writeUInt16LE(files.length, 8);
  end.writeUInt16LE(files.length, 10);
  end.writeUInt32LE(cd.length, 12);
  end.writeUInt32LE(offset, 16);
  return Buffer.concat([...locals, cd, end]);
}

/** Read a zip back through its central directory, checking every entry's CRC and sizes. */
export function readZip(buf) {
  const eocd = buf.lastIndexOf(Buffer.from([0x50, 0x4b, 0x05, 0x06]));
  if (eocd < 0) throw new Error("zip: no end of central directory");
  const count = buf.readUInt16LE(eocd + 10);
  let p = buf.readUInt32LE(eocd + 16);
  const out = [];
  for (let i = 0; i < count; i++) {
    if (buf.readUInt32LE(p) !== 0x02014b50) throw new Error("zip: bad central header");
    const [method, crc, csize, size, nlen, xlen, clen, local] = [buf.readUInt16LE(p + 10), buf.readUInt32LE(p + 16), buf.readUInt32LE(p + 20), buf.readUInt32LE(p + 24), buf.readUInt16LE(p + 28), buf.readUInt16LE(p + 30), buf.readUInt16LE(p + 32), buf.readUInt32LE(p + 42)];
    const name = buf.subarray(p + 46, p + 46 + nlen).toString("utf8");
    if (buf.readUInt32LE(local) !== 0x04034b50) throw new Error(`zip: ${name}: bad local header`);
    const start = local + 30 + buf.readUInt16LE(local + 26) + buf.readUInt16LE(local + 28);
    const packed = buf.subarray(start, start + csize);
    const data = method === 8 ? inflateRawSync(packed) : method === 0 ? Buffer.from(packed) : null;
    if (!data || data.length !== size || crc32(data) !== crc) throw new Error(`zip: ${name}: corrupt`);
    out.push({ name, data });
    p += 46 + nlen + xlen + clen;
  }
  return out;
}

/** A ustar archive (parent directories added); `files`: `[{name, data}]`. */
export function tar(files) {
  const blocks = [];
  const dirs = new Set();
  const header = (name, size, type) => {
    const h = Buffer.alloc(512);
    let prefix = "";
    if (Buffer.byteLength(name) > 99) {
      const cut = name.lastIndexOf("/", 154);
      [prefix, name] = [name.slice(0, cut), name.slice(cut + 1)];
    }
    h.write(name, 0, 100);
    h.write(type === "5" ? "0000755\0" : "0000644\0", 100);
    h.write("0000000\0", 108);
    h.write("0000000\0", 116);
    h.write(size.toString(8).padStart(11, "0") + "\0", 124);
    h.write("00000000000\0", 136);
    h.write("        ", 148);
    h.write(type, 156);
    h.write("ustar\0" + "00", 257);
    h.write("root", 265);
    h.write("root", 297);
    h.write(prefix, 345, 155);
    let sum = 0;
    for (const b of h) sum += b;
    h.write(sum.toString(8).padStart(6, "0") + "\0 ", 148);
    return h;
  };
  for (const { name, data } of files) {
    const parts = name.split("/");
    for (let i = 1; i < parts.length; i++) {
      const d = parts.slice(0, i).join("/") + "/";
      if (!dirs.has(d)) {
        dirs.add(d);
        blocks.push(header(d, 0, "5"));
      }
    }
    const b = Buffer.from(data);
    blocks.push(header(name, b.length, "0"), b, Buffer.alloc((512 - (b.length % 512)) % 512));
  }
  blocks.push(Buffer.alloc(1024));
  return Buffer.concat(blocks);
}

export function readTar(buf) {
  const out = [];
  for (let p = 0; p + 512 <= buf.length; ) {
    const h = buf.subarray(p, p + 512);
    if (h.every((b) => b === 0)) break;
    const str = (a, n) => h.subarray(a, a + n).toString("utf8").replace(/\0.*$/s, "");
    const name = [str(345, 155), str(0, 100)].filter(Boolean).join("/");
    const size = parseInt(str(124, 12).trim() || "0", 8);
    let sum = 0;
    h.forEach((b, i) => (sum += i >= 148 && i < 156 ? 32 : b));
    if (sum !== parseInt(str(148, 8).trim(), 8)) throw new Error(`tar: ${name}: bad checksum`);
    out.push({ name, type: str(156, 1) || "0", data: buf.subarray(p + 512, p + 512 + size) });
    p += 512 + Math.ceil(size / 512) * 512;
  }
  return out;
}

/** An `ar` archive (what opkg/ipk packages are). */
export function ar(members) {
  const parts = [Buffer.from("!<arch>\n")];
  for (const { name, data } of members) {
    const b = Buffer.from(data);
    const h = name.padEnd(16) + "0".padEnd(12) + "0".padEnd(6) + "0".padEnd(6) + "100644".padEnd(8) + String(b.length).padEnd(10) + "`\n";
    parts.push(Buffer.from(h, "ascii"), b);
    if (b.length % 2) parts.push(Buffer.from("\n"));
  }
  return Buffer.concat(parts);
}

export function readAr(buf) {
  if (buf.subarray(0, 8).toString("ascii") !== "!<arch>\n") throw new Error("ar: bad magic");
  const out = [];
  for (let p = 8; p + 60 <= buf.length; ) {
    const h = buf.subarray(p, p + 60).toString("ascii");
    if (h.slice(58, 60) !== "`\n") throw new Error("ar: bad header");
    const size = Number(h.slice(48, 58).trim());
    out.push({ name: h.slice(0, 16).trim().replace(/\/$/, ""), data: buf.subarray(p + 60, p + 60 + size) });
    p += 60 + size + (size % 2);
  }
  return out;
}

/** A solid-colour RGB PNG (icons and splash screens; no binaries in the repository). */
export function png(w, h, [r, g, b]) {
  const chunk = (type, data) => {
    const len = Buffer.alloc(4);
    len.writeUInt32BE(data.length);
    const td = Buffer.concat([Buffer.from(type, "ascii"), data]);
    const crc = Buffer.alloc(4);
    crc.writeUInt32BE(crc32(td));
    return Buffer.concat([len, td, crc]);
  };
  const ihdr = Buffer.alloc(13);
  ihdr.writeUInt32BE(w, 0);
  ihdr.writeUInt32BE(h, 4);
  ihdr.set([8, 2, 0, 0, 0], 8);
  const row = Buffer.alloc(1 + w * 3);
  for (let x = 0; x < w; x++) row.set([r, g, b], 1 + x * 3);
  const raw = Buffer.concat(Array.from({ length: h }, () => row));
  return Buffer.concat([Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]), chunk("IHDR", ihdr), chunk("IDAT", deflateSync(raw)), chunk("IEND", Buffer.alloc(0))]);
}

export function pngSize(buf) {
  return buf.subarray(1, 4).toString("ascii") === "PNG" ? [buf.readUInt32BE(16), buf.readUInt32BE(20)] : null;
}

// ---- app files ----

function walk(root, dir = root) {
  return readdirSync(dir).flatMap((n) => {
    const p = join(dir, n);
    return statSync(p).isDirectory() ? walk(root, p) : [{ name: relative(root, p).split(sep).join("/"), data: readFileSync(p) }];
  });
}
const BRAND = [0x10, 0x18, 0x2a];

/** The Roku channel: `manifest` at the zip root (what the sideload installer requires), settings filled in. */
export function rokuFiles(opts = {}) {
  const files = walk(join(TV, "roku")).map((f) => {
    if (f.name !== "manifest") return f;
    const set = { tessera_backend_url: opts.backendUrl, tessera_edge: opts.edge, tessera_playback_id: opts.playbackId };
    const text = f.data.toString("utf8").replace(/^(tessera_[a-z_]+)=.*$/gm, (line, k) => (set[k] !== undefined ? `${k}=${set[k]}` : line));
    return { name: f.name, data: Buffer.from(text) };
  });
  const images = { "images/icon_focus_hd.png": [290, 218], "images/icon_focus_fhd.png": [540, 405], "images/splash_hd.png": [1280, 720], "images/splash_fhd.png": [1920, 1080] };
  for (const [name, [w, h]] of Object.entries(images)) files.push({ name, data: png(w, h, BRAND) });
  return files.sort((a, b) => (a.name === "manifest" ? -1 : b.name === "manifest" ? 1 : a.name.localeCompare(b.name)));
}

/** The shared TV web app plus `tessera-player.js`, `config.js` and one platform's manifest and icons. */
export function webFiles(platform, opts = {}) {
  const cfg = { backendUrl: opts.backendUrl ?? "", edge: opts.edge ?? "https://edge.tessera.example", playbackId: opts.playbackId ?? "", title: opts.title ?? "Tessera" };
  const files = walk(join(TV, "web")).filter((f) => f.name !== "config.js");
  files.push({ name: "config.js", data: Buffer.from(`window.TESSERA_CONFIG = ${JSON.stringify(cfg)};\n`) });
  files.push({ name: "tessera-player.js", data: readFileSync(PLAYER) });
  files.push(...walk(join(TV, platform)));
  if (platform === "tizen") files.push({ name: "icon.png", data: png(512, 423, BRAND) });
  else files.push({ name: "icon.png", data: png(80, 80, BRAND) }, { name: "largeIcon.png", data: png(130, 130, BRAND) });
  return files.sort((a, b) => a.name.localeCompare(b.name));
}

// ---- lint ----

/** Tags of a small XML document, checked for balance: `{tags: [{name, attrs}], errors}`. */
export function parseXml(text) {
  const errors = [];
  const tags = [];
  const stack = [];
  const body = text.replace(/<!--[\s\S]*?-->/g, "").replace(/<\?[\s\S]*?\?>/g, "");
  for (const m of body.matchAll(/<(\/?)([A-Za-z_][\w:.-]*)((?:\s+[\w:.-]+\s*=\s*(?:"[^"]*"|'[^']*'))*)\s*(\/?)>/g)) {
    const [, close, name, rawAttrs, selfClose] = m;
    if (close) {
      const open = stack.pop();
      if (open !== name) errors.push(`</${name}> closes <${open ?? "nothing"}>`);
      continue;
    }
    const attrs = Object.fromEntries(Array.from(rawAttrs.matchAll(/([\w:.-]+)\s*=\s*(?:"([^"]*)"|'([^']*)')/g), (a) => [a[1], a[2] ?? a[3]]));
    tags.push({ name, attrs });
    if (!selfClose) stack.push(name);
  }
  if (stack.length) errors.push(`unclosed <${stack.join(">, <")}>`);
  if (/<(?![/?!A-Za-z_])/.test(body)) errors.push("stray <");
  return { tags, errors };
}

/** BrightScript without comments or string contents, one statement per line. */
function brsCode(text) {
  return text.split(/\r?\n/).map((line) => {
    let out = "";
    let inStr = false;
    for (let i = 0; i < line.length; i++) {
      const ch = line[i];
      if (inStr) {
        if (ch === '"') inStr = false;
        continue;
      }
      if (ch === '"') {
        inStr = true;
        out += '""';
        continue;
      }
      if (ch === "'") break;
      out += ch;
    }
    return /^\s*rem\b/i.test(out) ? "" : out.trim();
  });
}

/** Block structure of a BrightScript file: `{subs: [names], errors}` (sub/function, if, for, while). */
export function lintBrightScript(text, file = "") {
  const errors = [];
  const subs = [];
  const stack = [];
  brsCode(text).forEach((l, i) => {
    const at = `${file}:${i + 1}`;
    const low = l.toLowerCase();
    const close = (kind) => {
      const top = stack.pop();
      if (top !== kind) errors.push(`${at}: end ${kind} closes ${top ?? "nothing"}`);
    };
    let m;
    if ((m = low.match(/^(sub|function)\s+([a-z_][\w]*)\s*\(/))) {
      if (stack.length) errors.push(`${at}: ${m[1]} ${m[2]} inside a ${stack[0]}`);
      stack.push(m[1]);
      subs.push(l.match(/^(?:sub|function)\s+([A-Za-z_]\w*)/i)[1]);
    } else if ((m = low.match(/^end\s*(sub|function|if|for|while)\b/))) close(m[1]);
    else if (/^next\b/.test(low)) close("for");
    else if (/^(else\s*if|elseif)\b/.test(low) || low === "else") {
      if (stack.at(-1) !== "if") errors.push(`${at}: else outside an if block`);
    } else if (/^if\b/.test(low)) {
      // A block if ends with `then` or has no `then`; `if c then stmt` is a single line.
      const then = low.match(/\bthen\b(.*)$/);
      if (!then || then[1].trim() === "") stack.push("if");
    } else if (/^for\b/.test(low)) stack.push("for");
    else if (/^while\b/.test(low)) stack.push("while");
    const quotes = (l.match(/"/g) || []).length;
    if (quotes % 2) errors.push(`${at}: unbalanced quotes`);
  });
  if (stack.length) errors.push(`${file}: unclosed ${stack.join(", ")}`);
  return { subs, errors };
}

const ROKU_NODES = new Set(["Scene", "Group", "Task", "Video", "Label", "Timer", "ContentNode", "Poster", "Rectangle", "LayoutGroup", "BusySpinner", "Node"]);

/** Roku package checks: manifest keys and pkg:/ files, component XML, scripts, callbacks and node ids. */
export function lintRoku(files) {
  const errors = [];
  const byName = new Map(files.map((f) => [f.name, f.data]));
  const pkg = (uri) => byName.has(uri.replace(/^pkg:\//, ""));
  const manifest = byName.get("manifest")?.toString("utf8");
  if (!manifest) return ["no manifest at the package root"];
  const keys = Object.fromEntries(manifest.split(/\r?\n/).filter((l) => l.includes("=")).map((l) => [l.slice(0, l.indexOf("=")), l.slice(l.indexOf("=") + 1)]));
  for (const k of ["title", "major_version", "minor_version", "build_version"]) if (!keys[k]) errors.push(`manifest: no ${k}`);
  for (const k of ["major_version", "minor_version", "build_version"]) if (keys[k] && !/^\d+$/.test(keys[k])) errors.push(`manifest: ${k} is not a number`);
  for (const [k, v] of Object.entries(keys)) if (v.startsWith("pkg:/") && !pkg(v)) errors.push(`manifest: ${k} -> missing ${v}`);
  if (keys.ui_resolutions && !keys.ui_resolutions.split(",").every((r) => ["sd", "hd", "fhd"].includes(r))) errors.push("manifest: ui_resolutions");
  const brs = new Map();
  for (const [name, data] of byName) {
    if (!name.endsWith(".brs")) continue;
    const r = lintBrightScript(data.toString("utf8"), name);
    errors.push(...r.errors);
    brs.set(name, r);
  }
  if (!brs.get("source/main.brs")?.subs.some((s) => s.toLowerCase() === "main")) errors.push("source/main.brs: no sub Main");
  const components = new Map();
  for (const [name, data] of byName) {
    if (!name.startsWith("components/") || !name.endsWith(".xml")) continue;
    const { tags, errors: xmlErrors } = parseXml(data.toString("utf8"));
    errors.push(...xmlErrors.map((e) => `${name}: ${e}`));
    const comp = tags.find((t) => t.name === "component");
    if (!comp?.attrs.name || !comp.attrs.extends) {
      errors.push(`${name}: no <component name extends>`);
      continue;
    }
    const scripts = tags.filter((t) => t.name === "script").map((t) => t.attrs.uri);
    for (const s of scripts) if (!s || !pkg(s)) errors.push(`${name}: script ${s} is missing`);
    const code = scripts.map((s) => byName.get(s?.replace(/^pkg:\//, ""))?.toString("utf8") ?? "").join("\n");
    const subs = new Set(scripts.flatMap((s) => brs.get(s?.replace(/^pkg:\//, ""))?.subs ?? []).map((s) => s.toLowerCase()));
    const ids = new Set(tags.map((t) => t.attrs.id).filter(Boolean));
    const callbacks = [...tags.map((t) => t.attrs.onChange).filter(Boolean), ...Array.from(code.matchAll(/observeField\(\s*"[^"]+"\s*,\s*"([^"]+)"/g), (m) => m[1]), ...Array.from(code.matchAll(/functionName\s*=\s*"([^"]+)"/g), (m) => m[1])];
    for (const cb of callbacks) if (!subs.has(cb.toLowerCase())) errors.push(`${name}: callback ${cb} is not defined`);
    for (const m of code.matchAll(/findNode\(\s*"([^"]+)"\s*\)/g)) if (!ids.has(m[1])) errors.push(`${name}: findNode("${m[1]}") has no such id`);
    components.set(comp.attrs.name, { file: name, extends: comp.attrs.extends, tags });
  }
  for (const [n, c] of components) if (!ROKU_NODES.has(c.extends) && !components.has(c.extends)) errors.push(`${c.file}: extends unknown ${c.extends}`);
  const known = (n) => ROKU_NODES.has(n) || components.has(n);
  for (const [name, data] of byName) {
    if (!name.endsWith(".brs")) continue;
    for (const m of data.toString("utf8").matchAll(/(?:CreateScene\(|CreateObject\(\s*"roSGNode"\s*,)\s*"([^"]+)"/g)) if (!known(m[1])) errors.push(`${name}: no component ${m[1]}`);
  }
  for (const c of components.values()) for (const t of c.tags) if (/^[A-Z]/.test(t.name) && !known(t.name)) errors.push(`${c.file}: <${t.name}> is not a node type`);
  return errors;
}

/** Files referenced by the web app's HTML and module imports. */
function webRefs(byName, errors) {
  const html = byName.get("index.html")?.toString("utf8");
  if (!html) return errors.push("no index.html");
  for (const m of html.matchAll(/(?:src|href)="([^"]+)"/g)) if (!/^https?:/.test(m[1]) && !byName.has(m[1])) errors.push(`index.html: ${m[1]} is missing`);
  for (const [name, data] of byName) {
    if (!name.endsWith(".js")) continue;
    for (const m of data.toString("utf8").matchAll(/^\s*import\s[^"]*"(\.\/[^"]+)"/gm)) if (!byName.has(m[1].slice(2))) errors.push(`${name}: imports missing ${m[1]}`);
  }
}

export function lintTizen(files) {
  const errors = [];
  const byName = new Map(files.map((f) => [f.name, f.data]));
  const xml = byName.get("config.xml")?.toString("utf8");
  if (!xml) return ["no config.xml at the package root"];
  const { tags, errors: xmlErrors } = parseXml(xml);
  errors.push(...xmlErrors.map((e) => `config.xml: ${e}`));
  const tag = (n) => tags.find((t) => t.name === n);
  const w = tag("widget");
  if (w?.attrs.xmlns !== "http://www.w3.org/ns/widgets" || w.attrs["xmlns:tizen"] !== "http://tizen.org/ns/widgets") errors.push("config.xml: <widget> namespaces");
  if (!/^\d+\.\d+\.\d+$/.test(w?.attrs.version ?? "")) errors.push("config.xml: version must be x.y.z");
  const app = tag("tizen:application");
  if (!/^[0-9A-Za-z]{10}$/.test(app?.attrs.package ?? "")) errors.push("config.xml: package must be 10 letters or digits");
  if (!app?.attrs.id?.startsWith(`${app?.attrs.package}.`) || !/^[0-9A-Za-z]{10}\.[0-9A-Za-z]{1,52}$/.test(app.attrs.id)) errors.push("config.xml: application id must be <package>.<name>");
  if (tag("tizen:profile")?.attrs.name !== "tv-samsung") errors.push("config.xml: profile must be tv-samsung");
  for (const [t, a] of [["content", "src"], ["icon", "src"]]) if (!byName.has(tag(t)?.attrs[a])) errors.push(`config.xml: <${t} ${a}> is missing from the package`);
  const privileges = tags.filter((t) => t.name === "tizen:privilege").map((t) => t.attrs.name);
  for (const p of ["http://tizen.org/privilege/internet", "http://tizen.org/privilege/tv.inputdevice"]) if (!privileges.includes(p)) errors.push(`config.xml: no privilege ${p}`);
  webRefs(byName, errors);
  return errors;
}

export function lintWebos(files) {
  const errors = [];
  const byName = new Map(files.map((f) => [f.name, f.data]));
  let info;
  try {
    info = JSON.parse(byName.get("appinfo.json")?.toString("utf8"));
  } catch {
    return ["no valid appinfo.json at the package root"];
  }
  if (!/^[a-z0-9][a-z0-9.+-]*$/.test(info.id ?? "") || /^(com\.palm|com\.webos|com\.lge|com\.palmdts)\./.test(info.id)) errors.push("appinfo.json: id must be lowercase reverse-DNS outside reserved prefixes");
  if (!/^\d+\.\d+\.\d+$/.test(info.version ?? "")) errors.push("appinfo.json: version must be x.y.z");
  if (info.type !== "web") errors.push("appinfo.json: type must be web");
  for (const k of ["main", "icon", "largeIcon"]) if (!byName.has(info[k])) errors.push(`appinfo.json: ${k} ${info[k]} is missing from the package`);
  if (info.disableBackHistoryAPI !== true) errors.push("appinfo.json: disableBackHistoryAPI must be true (back reaches the app as key 461)");
  if (!info.title) errors.push("appinfo.json: no title");
  webRefs(byName, errors);
  return errors;
}

// ---- build ----

function lintOrThrow(kind, errors) {
  if (errors.length) throw new Error(`${kind} package:\n  ${errors.join("\n  ")}`);
}

function stage(dir, files) {
  for (const f of files) {
    mkdirSync(dirname(join(dir, f.name)), { recursive: true });
    writeFileSync(join(dir, f.name), f.data);
  }
}

/** `tessera-roku.zip`: upload it on the Roku's developer page (http://<roku-ip>, after enabling developer mode). */
export function buildRoku(out, opts = {}) {
  const files = rokuFiles(opts);
  lintOrThrow("roku", lintRoku(files));
  mkdirSync(out, { recursive: true });
  const p = join(out, "tessera-roku.zip");
  writeFileSync(p, zip(files));
  return p;
}

/** `tessera-tizen.wgt`, unsigned, plus the staged folder `tizen/` that `tizen package -t wgt -s <profile>` signs. */
export function buildTizen(out, opts = {}) {
  const files = webFiles("tizen", opts);
  lintOrThrow("tizen", lintTizen(files));
  stage(join(out, "tizen"), files);
  const p = join(out, "tessera-tizen.wgt");
  writeFileSync(p, zip(files));
  return p;
}

/** `<id>_<version>_all.ipk` (what `ares-package` makes), plus the staged folder `webos/`. */
export function buildWebos(out, opts = {}) {
  const files = webFiles("webos", opts);
  lintOrThrow("webos", lintWebos(files));
  stage(join(out, "webos"), files);
  const info = JSON.parse(files.find((f) => f.name === "appinfo.json").data);
  const appDir = `usr/palm/applications/${info.id}`;
  const packageInfo = { app: info.id, id: info.id, loc_name: info.title, package_format_version: 2, vendor: info.vendor, version: info.version };
  const data = [...files.map((f) => ({ name: `./${appDir}/${f.name}`, data: f.data })), { name: `./usr/palm/packages/${info.id}/packageinfo.json`, data: Buffer.from(JSON.stringify(packageInfo, null, 2)) }];
  const size = files.reduce((n, f) => n + f.data.length, 0);
  const control = `Package: ${info.id}\nVersion: ${info.version}\nSection: misc\nPriority: optional\nArchitecture: all\nInstalled-Size: ${size}\nMaintainer: ${info.vendor}\nDescription: ${info.title}\nwebOS-Package-Format-Version: 2\n`;
  const ipk = ar([
    { name: "debian-binary", data: Buffer.from("2.0\n") },
    { name: "control.tar.gz", data: gzipSync(tar([{ name: "./control", data: Buffer.from(control) }])) },
    { name: "data.tar.gz", data: gzipSync(tar(data)) },
  ]);
  const p = join(out, `${info.id}_${info.version}_all.ipk`);
  writeFileSync(p, ipk);
  return p;
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  const args = process.argv.slice(2);
  const arg = (k) => {
    const i = args.indexOf(k);
    return i >= 0 ? args[i + 1] : undefined;
  };
  const out = arg("--out") || join(tmpdir(), "tessera-tv");
  const opts = { edge: arg("--edge"), backendUrl: arg("--backend-url"), playbackId: arg("--playback-id") };
  for (const build of [buildRoku, buildTizen, buildWebos]) console.log(build(out, opts));
}
