import { createHash } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { mkdir, rename, rm, stat, writeFile } from 'node:fs/promises';
import { spawn } from 'node:child_process';
import { Readable, Transform } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import path from 'node:path';

const cdn = 'https://sborochka-launcher-cdn.shuxgo.workers.dev';
const repo = 'shuxgo/sborochkalauncher-mirror';
const releases = `https://github.com/${repo}/releases`;
const cataloguePath = '/pack/remote-config.json';
const digestOf = bytes => createHash('sha256').update(bytes).digest('hex');
const shaPattern = /^[a-f0-9]{64}$/;
const execute = process.argv.includes('--publish');

function gh(args) {
  return new Promise((resolve, reject) => {
    const child = spawn('gh', [...args, '--repo', repo], { windowsHide: true, stdio: ['ignore', 'pipe', 'inherit'] });
    const stdout = [];
    child.stdout.on('data', data => stdout.push(data));
    child.on('error', reject);
    child.on('close', code => code === 0 ? resolve(Buffer.concat(stdout).toString('utf8')) :
      reject(new Error(`gh ${args.slice(0, 2).join(' ')} failed (${code})`)));
  });
}

function fromPack(value) {
  const url = new URL(value);
  if (url.origin !== cdn || url.username || url.password || url.search || url.hash ||
      !url.pathname.startsWith('/pack/') || /%2f|%5c/i.test(url.pathname))
    throw new Error(`Unexpected pack URL: ${url.href}`);
  return url;
}

async function readJson(url, limit) {
  const response = await fetch(url, { signal: AbortSignal.timeout(25_000) });
  if (!response.ok || !response.body) throw new Error(`Could not read ${url}: HTTP ${response.status}`);
  const chunks = [];
  let count = 0;
  for await (const chunk of response.body) {
    count += chunk.length;
    if (count > limit) throw new Error(`JSON exceeds size limit: ${url}`);
    chunks.push(chunk);
  }
  const bytes = Buffer.concat(chunks);
  return { json: JSON.parse(bytes), bytes };
}

const catalogue = await readJson(cdn + cataloguePath, 64 * 1024);
const tag = 'packs-' + digestOf(catalogue.bytes).slice(0, 24);
const directory = path.resolve('dist', 'github-mirror', tag);
await mkdir(directory, { recursive: true });

let previous = {};
try {
  previous = (await readJson(releases + '/latest/download/mirror-index.json', 4 * 1024 * 1024)).json.files;
} catch (error) { console.log(`Previous index unavailable: ${error.message}`); }
const previousAssets = new Map();
for (const value of Object.values(previous ?? {})) {
  if (typeof value !== 'string' || !value.startsWith(releases + '/download/')) continue;
  const suffix = value.slice(releases.length + '/download/'.length);
  const match = /^packs-[a-f0-9]{24}\/(file-[a-f0-9]{64}\.bin)$/.exec(suffix);
  if (match && !suffix.startsWith(tag + '/')) previousAssets.set(match[1], value);
}

const index = {};
const assets = new Map();
const assetUrl = name => `${releases}/download/${tag}/${name}`;

function add(url, name, size, sha256, bytes) {
  const key = decodeURIComponent(fromPack(url).pathname);
  const mirror = previousAssets.get(name) ?? assetUrl(name);
  if (index[key] && index[key] !== mirror) throw new Error(`Conflicting mirror metadata: ${key}`);
  index[key] = mirror;
  if (!previousAssets.has(name) && !assets.has(name)) assets.set(name, { url, size, sha256, bytes });
}

add(cdn + cataloguePath, 'remote-config.json', catalogue.bytes.length, digestOf(catalogue.bytes), catalogue.bytes);
const manifests = new Set(catalogue.json.profiles?.map(profile => profile.manifestUrl) ?? []);
if (catalogue.json.packManifest) manifests.add(catalogue.json.packManifest);
for (const url of manifests) {
  const manifest = await readJson(fromPack(url), 16 * 1024 * 1024);
  const hash = digestOf(manifest.bytes);
  add(url, 'manifest-' + hash + '.json', manifest.bytes.length, hash, manifest.bytes);
  for (const file of manifest.json.files) {
    const sha = file.sha256?.toLowerCase();
    if (!shaPattern.test(sha ?? '') || !Number.isSafeInteger(file.size) || file.size < 0 || file.size >= 2 ** 31)
      throw new Error(`Invalid size or SHA-256 for ${file.path}`);
    add(file.url, 'file-' + sha + '.bin', file.size, sha);
  }
}
for (const profile of catalogue.json.profiles ?? []) {
  if (profile.imageUrl && !index[decodeURIComponent(fromPack(profile.imageUrl).pathname)])
    throw new Error(`Cover missing from the manifests: ${profile.id}`);
}
const indexBytes = Buffer.from(JSON.stringify({ schemaVersion: 1, files: index }, null, 2) + '\n');
assets.set('mirror-index.json', { size: indexBytes.length, sha256: digestOf(indexBytes), bytes: indexBytes });

async function verify(file, asset) {
  try {
    if ((await stat(file)).size !== asset.size) return false;
    const hash = createHash('sha256');
    for await (const chunk of createReadStream(file)) hash.update(chunk);
    return hash.digest('hex') === asset.sha256;
  } catch (error) {
    if (error.code === 'ENOENT') return false;
    throw error;
  }
}

async function stage(name, asset) {
  const target = path.join(directory, name);
  if (await verify(target, asset)) return;
  if (asset.bytes) { await writeFile(target, asset.bytes); return; }
  const temporary = target + '.part';
  for (let attempt = 1; ; attempt++) {
    try {
      const signal = AbortSignal.timeout(120_000);
      const response = await fetch(fromPack(asset.url), { signal, redirect: 'error' });
      if (!response.ok || !response.body) throw new Error(`HTTP ${response.status}: ${asset.url}`);
      let size = 0;
      const hash = createHash('sha256');
      const measure = new Transform({ transform(chunk, _, callback) {
        size += chunk.length;
        hash.update(chunk);
        callback(size > asset.size ? new Error('Asset exceeds its declared size') : null, chunk);
      } });
      await pipeline(Readable.fromWeb(response.body), measure, createWriteStream(temporary), { signal });
      if (size !== asset.size || hash.digest('hex') !== asset.sha256)
        throw new Error(`Size or SHA-256 mismatch: ${asset.url}`);
      await rename(temporary, target);
      return;
    } catch (error) {
      await rm(temporary, { force: true });
      if (attempt >= 3) throw error;
      await new Promise(resolve => setTimeout(resolve, 1000 * attempt));
    }
  }
}

if (assets.size > 1000) throw new Error('Snapshot exceeds the GitHub asset limit.');
const existing = await gh(['release', 'list', '--limit', '100', '--json', 'tagName,isDraft']);
const known = JSON.parse(existing).find(release => release.tagName === tag);
if (known && !known.isDraft) {
  console.log(`Mirror is already current: ${releases}/tag/${tag}`);
  process.exit(0);
}
console.log(`Snapshot ${tag}: ${assets.size} assets, ${Object.keys(index).length} paths`);
const tasks = [...assets];
let next = 0;
let finished = 0;
await Promise.all(Array.from({ length: 8 }, async () => {
  while (next < tasks.length) {
    await stage(...tasks[next++]);
    if (++finished % 40 === 0 || finished === tasks.length) console.log(`Verified locally: ${finished}/${tasks.length}`);
  }
}));
if (!execute) {
  console.log(`Prepared only: ${directory}. Add --publish to upload.`);
  process.exit(0);
}

if (!known) await gh(['release', 'create', tag, '--draft', '--title', `Sborochka pack mirror ${tag}`,
  '--notes', 'Verified mirror of the public Sborochka Launcher pack catalogue and assets.']);
const staged = JSON.parse(await gh(['release', 'view', tag, '--json', 'assets']));
for (const item of staged.assets) {
  const expected = assets.get(item.name);
  if (!expected || item.size !== expected.size || item.digest !== 'sha256:' + expected.sha256)
    throw new Error(`Unexpected existing draft asset: ${item.name}`);
}
const uploaded = new Set(staged.assets.map(asset => asset.name));
const pending = [...assets.keys()].filter(name => !uploaded.has(name));
for (let start = 0; start < pending.length; start += 12) {
  const batch = pending.slice(start, start + 12).map(name => path.join(directory, name));
  await gh(['release', 'upload', tag, ...batch]);
  console.log(`Uploaded ${uploaded.size + Math.min(start + batch.length, pending.length)}/${assets.size}`);
}
const verified = JSON.parse(await gh(['release', 'view', tag, '--json', 'assets'])).assets;
if (verified.length !== assets.size || verified.some(item => {
  const expected = assets.get(item.name);
  return !expected || item.state !== 'uploaded' || item.size !== expected.size || item.digest !== 'sha256:' + expected.sha256;
})) throw new Error('GitHub asset verification failed. The release remains a draft.');
await gh(['release', 'edit', tag, '--draft=false', '--latest']);
console.log(`Published: ${releases}/tag/${tag}`);
