/**
 * Nuvio Master Muxer Scraper (muxer.js)
 *
 * Single master wrapper scraper executed by Nuvio instead of each individual
 * provider. Fans out to every registered provider in parallel (bounded concurrency
 * pool of 8, Promise.allSettled semantics), applies strict per-source and overall
 * timeouts, deduplicates direct and torrent streams, and returns ONE unified,
 * sorted flat Array of stream objects:
 *
 *   resolution tier desc (4K/2160p > 1080p > 720p > 480p > unknown)
 *   -> English audio first
 *   -> direct before torrent within same tier
 *   -> seeders desc (torrents only)
 *   -> provider priority asc
 *   -> name asc
 *
 * Design rules (per request):
 * - Pure client-side JS, CommonJS require() for sibling providers. No DOM, no
 *   document, no <script> injection (safe for Hermes/React Native & Tizen).
 * - No HEAD probes on video URLs (avoids latency + token expiration).
 * - No retry pass (keeps Samsung Tizen TV CPU & rate limits safe).
 * - Never throws, never fabricates a stream, never hangs indefinitely.
 * - Existing provider files are left untouched (enabled=false in manifest).
 */

'use strict';

const HAS_ABORT = typeof AbortController !== 'undefined';

// ---------------------------------------------------------------------------
// Provider registry. id -> {filename, languages, priority, mode, activeByDefault}
//   mode: 'direct' (http(s) m3u8/mp4/mpd) or 'torrent' (magnet:/btih/.torrent)
//   torrentio is the only confirmed torrent emitter in this repo; hdhub4u
//   explicitly excludes magnets, and the other 64 providers are direct-only.
//   No torrent sources are fabricated.
//   activeByDefault: providers whose contentLanguage includes "en" run by
//   default; non-English-only providers are registered but inactive unless
//   enabled via settings.
//   priority: lower = ranked higher / considered more reliable.
// ---------------------------------------------------------------------------
const PROVIDERS = [
  { id: '4khdhub', filename: '4khdhub.js', languages: ['en'], activeByDefault: true, priority: 1, mode: 'direct' },
  { id: 'dahmermovies', filename: 'dahmermovies.js', languages: ['en'], activeByDefault: true, priority: 2, mode: 'direct' },
  { id: 'moviesdrive', filename: 'moviesdrive.js', languages: ['en'], activeByDefault: true, priority: 3, mode: 'direct' },
  { id: 'showbox', filename: 'showbox.js', languages: ['en'], activeByDefault: true, priority: 4, mode: 'direct' },
  { id: 'uhdmovies', filename: 'uhdmovies.js', languages: ['en'], activeByDefault: true, priority: 5, mode: 'direct' },
  { id: 'hdhub4u', filename: 'hdhub4u.js', languages: ['en', 'hin'], activeByDefault: true, priority: 6, mode: 'direct' },
  { id: 'cinefreak', filename: 'cinefreak.js', languages: ['en', 'hi'], activeByDefault: true, priority: 7, mode: 'direct' },
  { id: 'movies4u', filename: 'movies4u.js', languages: ['en', 'hi', 'ta'], activeByDefault: true, priority: 8, mode: 'direct' },
  { id: 'movieshunt', filename: 'movieshunt.js', languages: ['hi', 'en'], activeByDefault: true, priority: 9, mode: 'direct' },
  { id: 'torrentio', filename: 'torrentio.js', languages: ['en', 'hi'], activeByDefault: true, priority: 10, mode: 'torrent' },
  { id: 'allanime', filename: 'allanime.js', languages: ['en', 'ja'], activeByDefault: true, priority: 11, mode: 'direct' },
  { id: 'hianime', filename: 'hianime.js', languages: ['ja', 'en'], activeByDefault: true, priority: 12, mode: 'direct' },
  { id: 'animekai', filename: 'animekai.js', languages: ['en'], activeByDefault: true, priority: 13, mode: 'direct' },
  { id: 'animepahe', filename: 'animepahe.js', languages: ['en', 'ja'], activeByDefault: true, priority: 14, mode: 'direct' },
  { id: 'anidb', filename: 'anidb.js', languages: ['en', 'ja', 'ko'], activeByDefault: true, priority: 15, mode: 'direct' },
  { id: 'reanime', filename: 'reanime.js', languages: ['en'], activeByDefault: true, priority: 16, mode: 'direct' },
  { id: 'animetsu', filename: 'animetsu.js', languages: ['en', 'ja'], activeByDefault: true, priority: 17, mode: 'direct' },
  { id: 'animesalt', filename: 'animesalt.js', languages: ['hi', 'ta', 'te', 'en', 'ja'], activeByDefault: true, priority: 18, mode: 'direct' },
  { id: 'animedekho', filename: 'animedekho.js', languages: ['hi', 'en', 'ja'], activeByDefault: true, priority: 19, mode: 'direct' },
  { id: 'animeworld', filename: 'animeworld.js', languages: ['hi', 'en', 'ja'], activeByDefault: true, priority: 20, mode: 'direct' },
  { id: 'anizone', filename: 'anizone.js', languages: ['en', 'ja'], activeByDefault: true, priority: 21, mode: 'direct' },
  { id: 'animezey', filename: 'animezey.js', languages: ['en', 'pt'], activeByDefault: true, priority: 22, mode: 'direct' },
  { id: 'anime-sama', filename: 'anime-sama.js', languages: ['fr'], activeByDefault: false, priority: 60, mode: 'direct' },
  { id: 'allmovieland', filename: 'allmovieland.js', languages: ['en', 'hi', 'ta', 'te'], activeByDefault: true, priority: 23, mode: 'direct' },
  { id: 'desiflix', filename: 'desiflix.js', languages: ['en', 'hi'], activeByDefault: true, priority: 24, mode: 'direct' },
  { id: 'castle', filename: 'castle.js', languages: ['en'], activeByDefault: true, priority: 25, mode: 'direct' },
  { id: 'Cineby', filename: 'cineby.js', languages: ['ar', 'en'], activeByDefault: true, priority: 26, mode: 'direct' },
  { id: 'moonflix', filename: 'moonflix.js', languages: ['en', 'hi'], activeByDefault: true, priority: 27, mode: 'direct' },
  { id: 'cinemacity', filename: 'cinemacity.js', languages: ['en', 'hi', 'ar'], activeByDefault: true, priority: 28, mode: 'direct' },
  { id: 'ctgmovies', filename: 'ctgmovies.js', languages: ['en', 'hi'], activeByDefault: true, priority: 29, mode: 'direct' },
  { id: 'dahmermovies-tv', filename: 'dahmermovies-4k.js', languages: ['en'], activeByDefault: true, priority: 30, mode: 'direct' },
  { id: 'dooflix', filename: 'dooflix.js', languages: ['en', 'es'], activeByDefault: true, priority: 31, mode: 'direct' },
  { id: 'einthusan', filename: 'einthusan.js', languages: ['hi', 'ta', 'te', 'ba'], activeByDefault: false, priority: 61, mode: 'direct' },
  { id: 'fibwatch', filename: 'fibwatch.js', languages: ['hi', 'bn', 'en'], activeByDefault: true, priority: 32, mode: 'direct' },
  { id: 'goated', filename: 'goated.js', languages: ['en', 'hi', 'ru', 'es'], activeByDefault: true, priority: 33, mode: 'direct' },
  { id: 'gramcinema', filename: 'gramcinema.js', languages: ['en', 'hi', 'ta', 'ru'], activeByDefault: true, priority: 34, mode: 'direct' },
  { id: 'hdghartv', filename: 'hdghartv.js', languages: ['en', 'hi'], activeByDefault: true, priority: 35, mode: 'direct' },
  { id: 'hindmoviez', filename: 'hindmoviez.js', languages: ['en', 'hi'], activeByDefault: true, priority: 36, mode: 'direct' },
  { id: 'kurage', filename: 'kurage.js', languages: ['en', 'ja'], activeByDefault: true, priority: 37, mode: 'direct' },
  { id: 'moviebox', filename: 'moviebox.js', languages: ['en', 'hin', 'tam', 'tel'], activeByDefault: true, priority: 38, mode: 'direct' },
  { id: 'movieblast', filename: 'movieblast.js', languages: ['en', 'hi', 'ta', 'te'], activeByDefault: true, priority: 39, mode: 'direct' },
  { id: 'moviesmod', filename: 'moviesmod.js', languages: ['en'], activeByDefault: true, priority: 40, mode: 'direct' },
  { id: 'movix', filename: 'movix.js', languages: ['en', 'fr'], activeByDefault: true, priority: 41, mode: 'direct' },
  { id: 'nakios', filename: 'nakios.js', languages: ['fr', 'en'], activeByDefault: true, priority: 42, mode: 'direct' },
  { id: 'netmirror', filename: 'netmirror.js', languages: ['en'], activeByDefault: true, priority: 43, mode: 'direct' },
  { id: 'persianstremio', filename: 'persianstremio.js', languages: ['en', 'pe'], activeByDefault: true, priority: 44, mode: 'direct' },
  { id: 'peachify', filename: 'peachify.js', languages: ['en', 'hi', 'te', 'ta', 'pt'], activeByDefault: true, priority: 45, mode: 'direct' },
  { id: 'playimdb', filename: 'playimdb.js', languages: ['en', 'hi'], activeByDefault: true, priority: 46, mode: 'direct' },
  { id: 'purstream', filename: 'purstream.js', languages: ['en', 'fr'], activeByDefault: true, priority: 47, mode: 'direct' },
  { id: 'topcartoons', filename: 'topcartoons.js', languages: ['en'], activeByDefault: true, priority: 48, mode: 'direct' },
  { id: 'vidrock', filename: 'vidrock.js', languages: ['en'], activeByDefault: true, priority: 49, mode: 'direct' },
  { id: 'vegamovies', filename: 'vegamovies.js', languages: ['en', 'hi'], activeByDefault: true, priority: 50, mode: 'direct' },
  { id: 'vidlink', filename: 'vidlink.js', languages: ['en'], activeByDefault: true, priority: 51, mode: 'direct' },
  { id: 'videasy', filename: 'videasy.js', languages: ['en'], activeByDefault: true, priority: 52, mode: 'direct' },
  { id: 'vidsrc', filename: 'vidsrc.js', languages: ['en'], activeByDefault: true, priority: 53, mode: 'direct' },
  { id: 'vixsrc', filename: 'vixsrc.js', languages: ['en', 'Ita'], activeByDefault: true, priority: 54, mode: 'direct' },
  { id: 'vidfast', filename: 'vidfast.js', languages: ['en'], activeByDefault: true, priority: 55, mode: 'direct' },
  { id: 'vidlove', filename: 'vidlove.js', languages: ['en'], activeByDefault: true, priority: 56, mode: 'direct' },
  { id: 'xpass', filename: 'xpass.js', languages: ['en', 'hi'], activeByDefault: true, priority: 57, mode: 'direct' },
  { id: 'zinkmovies', filename: 'zinkmovies.js', languages: ['en', 'hi', 'ta', 'te'], activeByDefault: true, priority: 58, mode: 'direct' },
  { id: 'mapple', filename: 'mapple.js', languages: ['en'], activeByDefault: true, priority: 59, mode: 'direct' },
  { id: '1shows', filename: '1shows.js', languages: ['en', 'hi'], activeByDefault: true, priority: 64, mode: 'direct' },
  { id: 'allwish', filename: 'allwish.js', languages: ['en', 'ja'], activeByDefault: true, priority: 65, mode: 'direct' },
  { id: 'anikototv', filename: 'anikototv.js', languages: ['en', 'ja'], activeByDefault: true, priority: 66, mode: 'direct' },
  { id: 'onlykdrama', filename: 'onlykdrama.js', languages: ['ko'], activeByDefault: false, priority: 62, mode: 'direct' },
  { id: 'kisskh', filename: 'kisskh.js', languages: ['ko', 'ch', 'ja', 'th'], activeByDefault: false, priority: 63, mode: 'direct' }
];

const REGISTRY = PROVIDERS;

// ---------------------------------------------------------------------------
// Tunables
// ---------------------------------------------------------------------------
const CONCURRENCY = 8;
const PER_SOURCE_TIMEOUT_MS = 8000;
const OVERALL_TIMEOUT_MS = 20000;
const MAX_OUTPUT_STREAMS = 24;
const CIRCUIT_BREAKER_THRESHOLD = 3; // consecutive failures before cooldown
const CIRCUIT_COOLDOWN_MS = 300000;  // 5 minutes

// ---------------------------------------------------------------------------
// Circuit breaker state (module-level, persists across calls)
// ---------------------------------------------------------------------------
const failCount = new Map();
const cooldownUntil = new Map();

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------
function normalizeMediaType(mediaType) {
  const m = String(mediaType || '').toLowerCase();
  if (m === 'tv' || m === 'series' || m === 'show') return 'tv';
  if (m === 'anime') return 'tv';
  return 'movie';
}

function tierOf(value) {
  const s = String(value || '').toLowerCase();
  if (/2160p|4k|4 k/.test(s)) return 4;
  if (/1080p|1080/.test(s)) return 3;
  if (/720p|720/.test(s)) return 2;
  if (/480p|480/.test(s)) return 1;
  if (/360p/.test(s)) return 0;
  if (/sd|standard/.test(s)) return 0;
  if (/hd|high/.test(s) && !/1080|720|4k|2160/.test(s)) return 2;
  return 0;
}

function textOf(stream) {
  return String(stream.name || stream.title || '');
}

function isEnglishStream(stream) {
  const t = textOf(stream).toLowerCase();
  const english = /eng|english|dual|multi|multi-language|multi audio|\[en\]|hindi-eng|original/i.test(t);
  const nonEnglishOnly = /(?:^|[^\w])(hindi|tamil|telugu|french|korean|japanese|chinese|thai|persian|arabic|spanish|russian|bengali|marathi|gujarati|punjabi|malayalam|kannada)(?:[^\w]|$)/i.test(t);
  return english && !nonEnglishOnly;
}

function isTorrentUrl(url) {
  const u = String(url || '').toLowerCase();
  return u.startsWith('magnet:') || u.endsWith('.torrent') || u.indexOf('btih') !== -1;
}

function extractInfoHash(url) {
  const u = String(url || '');
  const m = u.match(/btih\/([a-f0-9]{40})/i) || u.match(/btih=([a-f0-9]{40})/i);
  return m ? m[1].toLowerCase() : '';
}

function normalizeUrl(url) {
  try {
    let u = String(url || '').toLowerCase();
    if (u.endsWith('/')) u = u.slice(0, -1);
    u = u.replace(/[?&](utm_source|utm_medium|utm_campaign|ref)=[^&]*/gi, '');
    return u;
  } catch (e) {
    return String(url || '').toLowerCase();
  }
}

function registryFind(id) {
  for (let i = 0; i < REGISTRY.length; i++) {
    if (REGISTRY[i].id === id) return REGISTRY[i];
  }
  return null;
}

// ---------------------------------------------------------------------------
// Timeout wrapper: AbortController + Promise.race (fallback to plain race when
// AbortController is unavailable). Providers do not honor the signal; the abort
// is for semantics/cleanup, the timeout rejection is the real enforcement.
// ---------------------------------------------------------------------------
function withTimeout(promise, ms) {
  let timer;
  let controller = null;
  if (HAS_ABORT) {
    try { controller = new AbortController(); } catch (e) { controller = null; }
  }
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => {
      if (controller) {
        try { controller.abort(); } catch (e2) {}
      }
      reject(new Error('provider timeout ' + ms + 'ms'));
    }, ms);
  });
  return Promise.race([promise, timeout]).finally(() => {
    clearTimeout(timer);
    if (controller) {
      try { controller.abort(); } catch (e2) {}
    }
  });
}

// ---------------------------------------------------------------------------
// Safe provider loader (CommonJS require relative to providers/muxer.js).
//   - Wraps require in try/catch; missing/unreadable modules are skipped.
//   - Snapshots/restores globalThis/global/self.getStreams around each load so
//     providers that mutate the global (e.g. anime-sama.js) cannot
//     cross-contaminate parallel fan-out.
//   - Dispatches via the captured per-provider function reference only.
// ---------------------------------------------------------------------------
const loaded = new Map();

function loadProvider(id) {
  if (loaded.has(id)) return loaded.get(id);
  const entry = registryFind(id);
  if (!entry) { loaded.set(id, null); return null; }

  let mod = null;
  let fn = null;

  // Resolve host global object for snapshot/restore
  let host = null;
  if (typeof globalThis !== 'undefined') host = globalThis;
  else if (typeof global !== 'undefined') host = global;
  else if (typeof self !== 'undefined') host = self;

  const prevGetStreams = host ? host.getStreams : undefined;
  const prevGlobalGetStreams = typeof global !== 'undefined' ? global.getStreams : undefined;
  const prevSelfGetStreams = typeof self !== 'undefined' ? self.getStreams : undefined;

  try {
    try {
      mod = require('./' + entry.filename);
    } catch (e) {
      mod = null;
    }
  } finally {
    // Restore global getStreams to prevent cross-provider contamination
    try {
      if (host) host.getStreams = prevGetStreams;
    } catch (e) {}
    try {
      if (typeof global !== 'undefined') global.getStreams = prevGlobalGetStreams;
    } catch (e) {}
    try {
      if (typeof self !== 'undefined') self.getStreams = prevSelfGetStreams;
    } catch (e) {}
  }

  if (mod && mod.getStreams && typeof mod.getStreams === 'function') {
    fn = mod.getStreams;
  } else if (mod && mod.default && mod.default.getStreams && typeof mod.default.getStreams === 'function') {
    fn = mod.default.getStreams;
  }

  const result = fn
    ? { id, filename: entry.filename, fn, priority: entry.priority, languages: entry.languages, mode: entry.mode }
    : null;
  loaded.set(id, result);
  return result;
}

function getActiveProviders() {
  const now = Date.now();
  const out = [];
  for (let i = 0; i < REGISTRY.length; i++) {
    const entry = REGISTRY[i];
    if (!entry.activeByDefault) continue;
    if (cooldownUntil.has(entry.id) && cooldownUntil.get(entry.id) > now) continue;
    const p = loadProvider(entry.id);
    if (p) out.push(p);
  }
  out.sort((a, b) => a.priority - b.priority);
  return out;
}

// ---------------------------------------------------------------------------
// Single provider call with timeout + circuit breaker (cooldown)
// ---------------------------------------------------------------------------
async function callProvider(p, tmdbId, mediaType, season, episode) {
  const now = Date.now();
  if (cooldownUntil.has(p.id) && cooldownUntil.get(p.id) > now) {
    return { id: p.id, streams: [], ok: false, skipped: true, reason: 'cooldown' };
  }
  let streams;
  try {
    streams = await withTimeout(p.fn(tmdbId, mediaType, season, episode), PER_SOURCE_TIMEOUT_MS);
  } catch (e) {
    streams = [];
  }
  if (!Array.isArray(streams)) streams = [];
  const ok = streams.length > 0;
  if (ok) {
    failCount.set(p.id, 0);
    cooldownUntil.delete(p.id);
  } else {
    const c = (failCount.get(p.id) || 0) + 1;
    failCount.set(p.id, c);
    if (c >= CIRCUIT_BREAKER_THRESHOLD) {
      cooldownUntil.set(p.id, now + CIRCUIT_COOLDOWN_MS);
    }
  }
  return { id: p.id, streams, ok };
}

// ---------------------------------------------------------------------------
// Bounded concurrency pool with Promise.allSettled semantics.
// Runs at most CONCURRENCY tasks at a time; individual failures never reject.
// ---------------------------------------------------------------------------
async function runPoolSettled(tasks, concurrency) {
  const results = new Array(tasks.length);
  let index = 0;
  const workerCount = Math.min(concurrency, tasks.length);
  const workers = [];
  for (let w = 0; w < workerCount; w++) {
    workers.push((async () => {
      while (index < tasks.length) {
        const idx = index++;
        try {
          results[idx] = { status: 'fulfilled', value: await tasks[idx]() };
        } catch (e) {
          results[idx] = { status: 'rejected', reason: e };
        }
      }
    })());
  }
  await Promise.all(workers);
  return results;
}

// ---------------------------------------------------------------------------
// Classification, labeling, dedup, sort
// ---------------------------------------------------------------------------
function applyLabels(stream) {
  const isTorrent = isTorrentUrl(stream.url);
  stream.sourceMode = isTorrent ? 'torrent' : 'direct';
  stream.infoHash = isTorrent ? extractInfoHash(stream.url) : '';
  stream.seeders = isTorrent ? (stream.seeders || 0) : 0;
  const baseName = stream.name || stream.title || '';
  stream.name = (isTorrent ? '[TORRENT] ' : '[DIRECT] ') + baseName;
  return stream;
}

function dedupe(streams) {
  const seen = new Map();
  for (const s of streams) {
    const key = isTorrentUrl(s.url)
      ? ('ih:' + (extractInfoHash(s.url) || normalizeUrl(s.url)))
      : ('url:' + normalizeUrl(s.url));
    const existing = seen.get(key);
    if (!existing) {
      seen.set(key, s);
    } else if (compareStreams(s, existing) < 0) {
      seen.set(key, s);
    }
  }
  return Array.from(seen.values());
}

function compareStreams(a, b) {
  // 1. resolution tier desc
  const ta = tierOf(a.quality || textOf(a));
  const tb = tierOf(b.quality || textOf(b));
  if (tb !== ta) return tb - ta;
  // 2. English first
  const ea = isEnglishStream(a) ? 0 : 1;
  const eb = isEnglishStream(b) ? 0 : 1;
  if (ea !== eb) return ea - eb;
  // 3. direct before torrent within same tier
  const ma = isTorrentUrl(a.url) ? 1 : 0;
  const mb = isTorrentUrl(b.url) ? 1 : 0;
  if (ma !== mb) return ma - mb;
  // 4. seeders desc (torrents only)
  const sa = a.seeders || 0;
  const sb = b.seeders || 0;
  if (sb !== sa) return sb - sa;
  // 5. provider priority asc
  const pa = a._providerPriority || 99;
  const pb = b._providerPriority || 99;
  if (pa !== pb) return pa - pb;
  // 6. name asc
  return textOf(a).localeCompare(textOf(b));
}

function applySourceMode(streams, sourceMode) {
  if (sourceMode === 'all') return streams;
  const isDirect = (s) => !isTorrentUrl(s.url);
  const isTorrent = (s) => isTorrentUrl(s.url);
  let filtered;
  if (sourceMode === 'direct') filtered = streams.filter(isDirect);
  else if (sourceMode === 'torrent') filtered = streams.filter(isTorrent);
  else return streams;

  if (filtered.length > 0) return filtered;

  // Never-drop fallback: use the other mode and prefix entries so the UI never
  // mislabels fallback streams as the requested mode.
  const fallback = sourceMode === 'direct' ? 'TORRENT' : 'DIRECT';
  const prefix = '[FALLBACK ' + fallback + '] ';
  const fallbackStreams = sourceMode === 'direct' ? streams.filter(isTorrent) : streams.filter(isDirect);
  return fallbackStreams.map((s) => {
    const clone = Object.assign({}, s);
    const base = clone.name || clone.title || '';
    // strip any existing [DIRECT]/[TORRENT] prefix then prepend fallback label
    const clean = base.replace(/^(?:\[DIRECT\]\s*|\[TORRENT\]\s*)/i, '');
    clone.name = prefix + clean;
    return clone;
  });
}

// ---------------------------------------------------------------------------
// getStreams (Nuvio signature: tmdbId, mediaType, season, episode[, settings])
// Returns flat Array<stream>, sorted, capped, never throws.
// ---------------------------------------------------------------------------
async function getStreams(tmdbId, mediaType, season, episode, settings) {
  let result = [];
  try {
    const sourceMode = (settings && settings.sourceMode) || 'all';
    const providers = getActiveProviders();
    if (providers.length === 0) return [];

    const tasks = providers.map((p) => async () => {
      const res = await callProvider(p, tmdbId, normalizeMediaType(mediaType), season, episode);
      const out = [];
      for (const s of res.streams || []) {
        if (!s || !s.url) continue;
        const clone = Object.assign({}, s);
        clone._providerId = p.id;
        clone._providerPriority = p.priority;
        applyLabels(clone);
        out.push(clone);
      }
      return { id: p.id, streams: out, ok: res.ok };
    });

    const settled = await withTimeout(runPoolSettled(tasks, CONCURRENCY), OVERALL_TIMEOUT_MS);

    const all = [];
    for (const item of settled) {
      if (!item) continue;
      if (item.status === 'fulfilled') {
        for (const s of item.value.streams || []) all.push(s);
      }
    }

    const unique = dedupe(all);
    unique.sort(compareStreams);

    const filtered = applySourceMode(unique, sourceMode);

    result = filtered.slice(0, MAX_OUTPUT_STREAMS).map((s) => {
      const { _providerId, _providerPriority, ...clean } = s;
      return clean;
    });
  } catch (e) {
    // Safety net: never throw, never crash Nuvio
    result = [];
  }
  return result;
}

// Defensive settings descriptor for Nuvio hosts that expose per-scraper settings.
function getSettings() {
  return [
    {
      id: 'sourceMode',
      type: 'select',
      label: 'Source Mode',
      description: 'Which stream sources the muxer returns.',
      options: ['all', 'direct', 'torrent'],
      default: 'all'
    }
  ];
}

module.exports = {
  getStreams,
  getSettings,
  name: 'All-in-One Nuvio Muxer',
  version: '1.1.0',
  description: 'Master muxer scraper: 4K->1080p->720p, English-first, direct before torrent, parallel fallback across all providers.'
};
