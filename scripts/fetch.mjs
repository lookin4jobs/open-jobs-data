#!/usr/bin/env node
// Standalone, zero-dependency fetcher for the open-jobs-data dataset.
//
// Reads companies.json (a fixed, curated list of companies + their ATS platform
// and slug/board URL), fetches each company's public job postings feed, and
// normalizes everything into one schema. Writes data/jobs.json, data/jobs.csv,
// and data/summary.json.
//
// This is intentionally narrow: it only works for the platforms and companies
// listed in companies.json. It does not auto-detect a company's ATS, does not
// dedupe across platforms, and does not accept an arbitrary company list at
// runtime. For that, see the paid Apify actor linked in the README.

import { readFile, writeFile, mkdir } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import path from 'node:path';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, '..');

const CONCURRENCY = 5;
const REQUEST_DELAY_MS = 150;
const MAX_RETRIES = 3;
const RETRY_BASE_MS = 500;
const FETCH_TIMEOUT_MS = 20000;
const USER_AGENT = 'open-jobs-data/1.0 (+https://github.com/) polite-bot';
// Workday tenants all sit on the same Workday infrastructure, so they are
// fetched one tenant at a time with a longer pause, and a 403 is retried after
// a few seconds instead of being treated as a missing board.
const WORKDAY_DELAY_MS = 400;
const WORKDAY_403_BACKOFF_MS = 5000;
// Companies that fail on the first pass get one more try at the end of the run.
const RETRY_PASS_WAIT_MS = 60000;
// Longest Retry-After wait honored for one request.
const RETRY_AFTER_CAP_MS = 60000;
// Circuit breaker: once this many Workday tenants in a row end on HTTP 429,
// the rest of that pass skips Workday at once instead of waiting out every
// backoff (62 tenants x long retries could run past the job time limit).
// The retry pass starts with the breaker reset.
const WORKDAY_429_TRIP = 3;
let workday429Streak = 0;
const ARGS = process.argv.slice(2);
const argList = (name) =>
  (ARGS.find((a) => a.startsWith(`--${name}=`)) ?? '').split('=').slice(1).join('=').split(',').map((s) => s.trim().toLowerCase()).filter(Boolean);
const DRY_RUN = ARGS.includes('--dry-run');
const ONLY_PLATFORMS = argList('only');
const ONLY_COMPANIES = argList('company');
const PROBE_SLUGS = argList('probe');

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------

// NOTE: the abort timeout must stay armed until the response body has been
// fully read, not just until headers arrive. fetch() resolving only means
// headers are in; the body is read lazily via res.text(), and if we clear the
// timeout as soon as fetch() resolves, that body read has no timeout
// protection at all and can hang forever on a stalled connection. So we read
// the body *inside* the try block, still under the same AbortController, and
// only clear the timeout once that's done (success or failure).
async function fetchWithRetryText(url, options = {}) {
  let lastErr;
  let lastStatus = null;
  let retryAfterMs = 0;
  const { retry403, maxRetries = MAX_RETRIES, ...fetchOptions } = options;
  for (let attempt = 0; attempt <= maxRetries; attempt++) {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), FETCH_TIMEOUT_MS);
    try {
      const res = await fetch(url, {
        ...fetchOptions,
        redirect: 'manual',
        signal: controller.signal,
        headers: { 'User-Agent': USER_AGENT, Accept: 'application/json,text/xml,*/*', ...(fetchOptions.headers || {}) },
      });
      // Some platforms (Personio, BambooHR) 302 to a marketing page for an
      // unknown/inactive slug instead of returning a real 404.
      if (res.status >= 300 && res.status < 400) {
        clearTimeout(timeout);
        return { notFound: true, status: res.status };
      }
      if (res.status === 404 || res.status === 422) {
        clearTimeout(timeout);
        return { notFound: true, status: res.status };
      }
      if (res.status === 429 || res.status >= 500 || (options.retry403 && res.status === 403)) {
        lastStatus = res.status;
        // Honor a Retry-After header (seconds) when the server sends one, capped.
        const ra = Number(res.headers.get('retry-after'));
        retryAfterMs = Number.isFinite(ra) && ra > 0 ? Math.min(ra * 1000, RETRY_AFTER_CAP_MS) : 0;
        throw new Error(`HTTP ${res.status}`);
      }
      if (!res.ok) {
        clearTimeout(timeout);
        return { notFound: true, status: res.status };
      }
      const text = await res.text();
      clearTimeout(timeout);
      if (options.retry403) workday429Streak = 0;
      return { text };
    } catch (err) {
      clearTimeout(timeout);
      lastErr = err;
      if (attempt < maxRetries) {
        // Workday (retry403) gets the long backoff for 429 as well as 403: every
        // tenant shares Workday's rate limit, so a short retry only burns attempts.
        const slow = lastStatus === 403 || (options.retry403 && lastStatus === 429);
        const base = slow ? WORKDAY_403_BACKOFF_MS : RETRY_BASE_MS;
        const backoff = base * 2 ** attempt + Math.random() * 200;
        await sleep(Math.max(backoff, retryAfterMs));
        continue;
      }
    }
  }
  // A 403 that never cleared is reported as not-found with its status, so the
  // summary shows that the board refused us rather than that it is gone.
  if (lastStatus === 403) return { notFound: true, status: 403 };
  if (options.retry403 && lastStatus === 429) workday429Streak += 1;
  throw lastErr ?? new Error('fetch failed');
}

async function getJson(url) {
  const { text, notFound, status } = await fetchWithRetryText(url);
  if (notFound) return { notFound: true, status };
  try {
    return { data: JSON.parse(text) };
  } catch {
    return { notFound: true, status: 'bad-json' };
  }
}

async function getText(url) {
  const { text, notFound, status } = await fetchWithRetryText(url);
  if (notFound) return { notFound: true, status };
  return { data: text };
}

async function postJson(url, body, extra = {}) {
  const { headers: extraHeaders, ...rest } = extra;
  const { text, notFound, status } = await fetchWithRetryText(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', ...(extraHeaders || {}) },
    body: JSON.stringify(body),
    ...rest,
  });
  if (notFound) return { notFound: true, status };
  try {
    return { data: JSON.parse(text) };
  } catch {
    return { notFound: true, status: 'bad-json' };
  }
}

// Lets only one Workday tenant fetch at a time while other platforms run in parallel.
let workdayQueue = Promise.resolve();
function workdayGate() {
  let release;
  const next = new Promise((r) => (release = r));
  const wait = workdayQueue;
  workdayQueue = workdayQueue.then(() => next);
  return wait.then(() => release);
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// ---------------------------------------------------------------------------
// Small shared utilities (mirrors the paid actor's logic, reimplemented)
// ---------------------------------------------------------------------------

function detectRemote(locations, explicit) {
  if (typeof explicit === 'boolean') return explicit;
  if (locations.some((l) => /remote/i.test(l))) return true;
  return null;
}

function stripHtml(html) {
  if (!html) return null;
  return html
    .replace(/<[^>]+>/g, ' ')
    .replace(/&amp;/g, '&')
    .replace(/&nbsp;/g, ' ')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&#39;/g, "'")
    .replace(/&quot;/g, '"')
    .replace(/\s+/g, ' ')
    .trim();
}

function nowIso() {
  return new Date().toISOString();
}

function baseJob(overrides) {
  return {
    company: null,
    platform: null,
    jobId: null,
    title: null,
    department: null,
    locations: [],
    isRemote: null,
    employmentType: null,
    applyUrl: null,
    postedAt: null,
    scrapedAt: nowIso(),
    ...overrides,
  };
}

// ---------------------------------------------------------------------------
// Platform fetchers — each returns { jobs, notFound, error }
// ---------------------------------------------------------------------------

// Workday sitemap route (11/2026). Each Workday career site publishes
// /<site>/siteMap.xml for machines: every open posting's URL in one request.
// Paging the cxs search API (20 jobs a page, one search per searchTexts term)
// sends hundreds of requests per large tenant, and Workday began answering
// those bursts with HTTP 429 in 11/2026. The sitemap is tried first. Titles
// and locations come from the URL slug (punctuation is lost), and when the
// company has searchTexts only postings whose slug holds every word of one
// term are kept, the same filter the search applied. Any sitemap failure
// falls back to the cxs search below, so nothing the search did is lost.
// Set WORKDAY_SITEMAP=0 to skip it.
const WORKDAY_SITEMAP = process.env.WORKDAY_SITEMAP !== '0';
// Pause (11/2026): Workday refused even single sitemap requests from the
// runner on 11/20, so the feed leaves Workday alone until this UTC date to let
// the block clear. Set WORKDAY_PAUSE_UNTIL to '' (env) to lift it early.
// 11/24: the first sitemap-mode night got HTTP 429 on its first read (Alteryx), so the pause runs to 12/08.
// 12/09: soft mode got HTTP 429 on its first read on 12/08 and 12/09, so the pause runs one more week, to 12/16.
const WORKDAY_PAUSE_UNTIL = process.env.WORKDAY_PAUSE_UNTIL ?? '2026-12-16';
// Soft mode after the pause: sitemap only, no retries on a sitemap request,
// a long pause between tenants, and the paged search only when a site has no
// sitemap at all (404). Any 429 trips the breaker for the rest of the pass.
const WORKDAY_SITEMAP_GAP_MS = 8000;
// Workday daily plan (Kevin, 12/21/2026). It replaces the rotation trial of
// 12/16, ended early after three independent reviews of its results: in nine
// runs since 12/08 the first request was usually answered and the second was
// refused every time, whatever the spacing, and wd1 and wd5 sites refused far
// more often than the others. So each run reads at most two tenants, 30
// seconds apart: one on the shards that answer, then one on wd1 or wd5. The
// priority names go first, and every fifth run gives the second read to the
// other wd1 and wd5 tenants. Any refusal ends Workday for the run, and three
// refused runs in a row rest wd1 and wd5 for a week. One batch per refresh
// only: extra runs are never used to get more reads. Tenants not read keep
// their last read jobs (marked carriedFrom). data/workday-rotation.json keeps
// the record. Set WORKDAY_ROTATION=0 to read every tenant as before.
// 12/26/2026 (Kevin approved the retro's fix): the second request of a run was
// refused 7 times out of 7 since 12/17 while the first was answered 7 times out
// of 11, so the wd1 and wd5 tenants, which always went second, were rested
// without a fair try. Each run now reads ONE tenant: the one most overdue for
// its turn. Priority names are due every WORKDAY_DUE_DAYS.priority days, other
// open-shard tenants every .open days and the other wd1 and wd5 tenants every
// .other days (63 tenants and about one read a day do not allow more). While
// wd1 and wd5 rest, only open-shard tenants are read. A rest resets the refusal
// count, so after a rest it again takes three refused turns in a row to rest.
// Tenants not read keep their last jobs (WORKDAY_CARRY_MAX_DAYS).
const WORKDAY_PLAN = { name: 'daily: one tenant a run, alternating a due priority tenant (every 21 days, 3 after a refusal) and the rest (never tried first, open shards 45, other wd1 and wd5 180)', gapMs: 30000 };
const WORKDAY_DUE_DAYS = { priority: 21, open: 45, other: 180 };
const WORKDAY_STRICT_SHARDS = ['wd1', 'wd5'];
const WORKDAY_PRIORITY = ['Centene', 'Humana', 'The Cigna Group', 'CVS Health', 'CrowdStrike', 'CareSource', 'WellSky',
  'Highmark Health', 'CDW', 'Elevance Health', 'McKesson', 'Teladoc Health', 'Netsmart'];
const WORKDAY_MIN_HOURS = 5; // a run dispatched by hand soon after another reads no Workday
const WORKDAY_REST_AFTER = 3;
const WORKDAY_REST_DAYS = 7;
const workdayStrict = (c) => WORKDAY_STRICT_SHARDS.includes(c.workday?.shard);
// 12/27/2026 (Kevin): priority order fixed. Before, a never-tried tenant counted
// as most overdue, so about 40 low-value never-tried tenants went ahead of the
// priority names, and a 429 restarted a priority tenant's 21-day clock (Centene
// would next have been tried about 02/13). Now runs alternate: when the last
// run did not try a priority tenant, the most overdue DUE priority tenant goes
// first. A priority tenant whose last try was refused (429 or 403) is due again
// after WORKDAY_REFUSED_RETRY_DAYS, not 21. Every other run takes the rest in
// the old order (never tried first, then most overdue). Still one tenant a run.
// 12/27/2026: Blue KC (Blue Cross and Blue Shield of Kansas City) joined Highmark Health. bluekc.com careers
// redirect to careers.highmarkhealth.org/blue-kc and the bcbskc tenant serves Workday's maintenance page,
// so Highmark Health took its priority slot and the bcbskc entry left companies.json.
const WORKDAY_REFUSED_RETRY_DAYS = 3;
function pickWorkday(all, state, now = Date.now()) {
  const last = Date.parse((state.runs ?? []).at(-1)?.at ?? '') || 0;
  if (now - last < WORKDAY_MIN_HOURS * 3600000) return [];
  // Skipped turns are not tries: before 12/21 they were stamped like one.
  const tried = (c) => { const t = state.tenants?.[c.name]; return !t || /breaker open/.test(t.lastOutcome ?? '') ? '' : t.lastTriedAt ?? ''; };
  const isPri = (c) => WORKDAY_PRIORITY.includes(c.name);
  const rank = (c) => { const i = WORKDAY_PRIORITY.indexOf(c.name); return i < 0 ? WORKDAY_PRIORITY.length : i; };
  const refused = (c) => /\b(429|403)\b/.test(state.tenants?.[c.name]?.lastOutcome ?? '') && !/breaker open/.test(state.tenants?.[c.name]?.lastOutcome ?? '');
  const resting = Date.parse(state.strict?.restUntil ?? '') > now;
  const dueDays = (c) => isPri(c) ? (refused(c) ? WORKDAY_REFUSED_RETRY_DAYS : WORKDAY_DUE_DAYS.priority) : workdayStrict(c) ? WORKDAY_DUE_DAYS.other : WORKDAY_DUE_DAYS.open;
  // How far past its due date a tenant is, as a share of its interval. Never tried counts as most overdue.
  const overdue = (c) => { const t = Date.parse(tried(c)); return Number.isFinite(t) ? (now - t) / (dueDays(c) * 86400000) : Infinity; };
  const pool = all.filter((c) => !(resting && workdayStrict(c)));
  const byOverdue = (x, y) => (x === y ? 0 : x > y ? -1 : 1); // Infinity-safe, most overdue first
  const order = (list) => [...list].sort((a, b) => byOverdue(overdue(a), overdue(b)) || rank(a) - rank(b) || a.name.localeCompare(b.name));
  const lastTried = ((state.runs ?? []).at(-1)?.tried ?? []).filter((t) => !/breaker open/.test(t.status ?? ''));
  const lastWasPri = lastTried.some((t) => WORKDAY_PRIORITY.includes(t.company));
  const priDue = order(pool.filter((c) => isPri(c) && overdue(c) >= 1));
  const rest = order(pool.filter((c) => !isPri(c)));
  const pick = (!lastWasPri && priDue[0]) || rest[0] || priDue[0];
  return [pick].filter(Boolean);
}
let workdayGapMs = WORKDAY_SITEMAP_GAP_MS;
function slugWords(s) {
  return decodeURIComponent(s).replace(/_[A-Za-z0-9-]+$/, '').replace(/-+/g, ' ').trim();
}
async function workdaySitemapJobs(company, origin, site, searches, reqOpts) {
  const headers = { ...reqOpts.headers, Accept: 'application/xml,text/xml,*/*' };
  const read = async (url) => {
    const r = await fetchWithRetryText(url, { retry403: true, maxRetries: 0, headers });
    if (r.status === 403) throw new Error('HTTP 403'); // a refusal, like 429
    if (r.notFound) return r.status === 404 ? { missing: true } : null;
    return r.text;
  };
  const first = await read(`${origin}/${site}/siteMap.xml`);
  if (first && first.missing) return null;
  if (typeof first !== 'string' || !/<(urlset|sitemapindex)/i.test(first)) throw new Error('sitemap unreadable');
  let xmls = [first];
  if (/<sitemapindex/i.test(first)) {
    xmls = [];
    for (const m of first.matchAll(/<loc>\s*([^<\s]+)\s*<\/loc>/gi)) {
      await sleep(WORKDAY_DELAY_MS);
      const part = await read(m[1].replace(/&amp;/g, '&'));
      if (typeof part !== 'string') throw new Error('sitemap part unreadable');
      xmls.push(part);
    }
  }
  const terms = searches.filter(Boolean).map((t) => t.toLowerCase().split(/\s+/).filter(Boolean));
  const jobs = new Map();
  for (const xml of xmls) {
    for (const m of xml.matchAll(/<url>([\s\S]*?)<\/url>/gi)) {
      const loc = (m[1].match(/<loc>\s*([^<\s]+)\s*<\/loc>/i) || [])[1];
      if (!loc) continue;
      const path = new URL(loc.replace(/&amp;/g, '&')).pathname;
      const at = path.indexOf('/job/');
      if (at < 0) continue;
      const externalPath = path.slice(at);
      if (jobs.has(externalPath)) continue;
      const parts = externalPath.split('/').filter(Boolean);
      const title = slugWords(parts[parts.length - 1] || '');
      const where = parts.length > 2 ? slugWords(parts[1]) : '';
      if (terms.length) {
        const words = new Set(title.toLowerCase().split(/\s+/));
        const hay = title.toLowerCase();
        if (!terms.some((t) => t.every((w) => words.has(w) || hay.includes(w)))) continue;
      }
      const lastmod = (m[1].match(/<lastmod>\s*([^<\s]+)\s*<\/lastmod>/i) || [])[1] ?? null;
      const locations = where ? [where] : [];
      jobs.set(externalPath, baseJob({
        company: company.name,
        platform: 'workday',
        jobId: externalPath,
        title,
        department: null,
        locations,
        isRemote: detectRemote(locations, /remote/i.test(where) ? true : null),
        employmentType: null,
        applyUrl: `${origin}/${site}${externalPath}`,
        postedAt: lastmod,
      }));
    }
  }
  return { jobs: [...jobs.values()], source: 'sitemap' };
}

// Generic sitemap route (12/2026). Some employers move to a careers site with
// no public job API (ServiceNow moved to Avature in 12/2026) but publish a
// standard sitemap.xml that robots.txt offers to every reader. One request a
// night reads every job URL. The company's "sitemap" block names the sitemap
// URL and a pattern for job paths whose first group is the job id and second
// the title slug. Titles come from the slug and no location is known, so
// these jobs carry locations [] and isRemote null (details.mjs reads the
// posting page for jobs whose title fits the search).
async function sitemapJobs(company) {
  const { url, jobPattern } = company.sitemap ?? {};
  if (!url || !jobPattern) return { jobs: [], notFound: true, status: 'bad-config' };
  const r = await fetchWithRetryText(url, { headers: { Accept: 'application/xml,text/xml,*/*' } });
  if (r.notFound) return { jobs: [], notFound: true, status: r.status };
  const xml = r.text;
  if (typeof xml !== 'string' || !/<urlset/i.test(xml)) throw new Error('sitemap unreadable');
  const re = new RegExp(jobPattern);
  const jobs = new Map();
  let urlCount = 0;
  for (const m of xml.matchAll(/<url\b[^>]*>([\s\S]*?)<\/url>/gi)) {
    const loc = (m[1].match(/<loc>\s*(?:<!\[CDATA\[)?\s*([^<\s\]]+)\s*(?:\]\]>)?\s*<\/loc>/i) || [])[1];
    if (!loc) continue;
    urlCount++;
    const href = loc.replace(/&amp;/g, '&');
    const hit = new URL(href).pathname.match(re);
    if (!hit || jobs.has(hit[1])) continue;
    const lastmod = (m[1].match(/<lastmod>\s*([^<\s]+)\s*<\/lastmod>/i) || [])[1] ?? null;
    jobs.set(hit[1], baseJob({
      company: company.name,
      platform: 'sitemap',
      jobId: hit[1],
      title: slugWords(hit[2] || ''),
      applyUrl: href,
      postedAt: lastmod,
    }));
  }
  // A sitemap full of URLs with no job match means the site changed its paths.
  // Report an error rather than ok with 0 jobs, so the gone diff does not
  // list every job of this company as closed.
  if (urlCount > 0 && jobs.size === 0) throw new Error(`sitemap has ${urlCount} URLs but none match jobPattern`);
  return { jobs: [...jobs.values()] };
}

const platforms = {
  async sitemap(company) {
    return sitemapJobs(company);
  },

  async greenhouse(company) {
    const slug = company.slug;
    const url = `https://boards-api.greenhouse.io/v1/boards/${encodeURIComponent(slug)}/jobs?content=false`;
    const { data, notFound } = await getJson(url);
    if (notFound) return { jobs: [], notFound: true };
    return {
      jobs: (data.jobs ?? []).map((job) => {
        const locations = job.location?.name ? [job.location.name] : [];
        return baseJob({
          company: company.name,
          platform: 'greenhouse',
          jobId: String(job.id),
          title: job.title,
          department: job.departments?.[0]?.name ?? null,
          locations,
          isRemote: detectRemote(locations),
          employmentType: null,
          applyUrl: job.absolute_url,
          postedAt: job.first_published ?? null,
        });
      }),
    };
  },

  async lever(company) {
    const slug = company.slug;
    const url = `https://api.lever.co/v0/postings/${encodeURIComponent(slug)}?mode=json`;
    const { data, notFound } = await getJson(url);
    if (notFound) return { jobs: [], notFound: true };
    if (!Array.isArray(data)) return { jobs: [], notFound: true };
    return {
      jobs: data.map((job) => {
        const locations = job.categories?.allLocations?.length
          ? job.categories.allLocations
          : job.categories?.location
          ? [job.categories.location]
          : [];
        const workplaceRemote =
          job.workplaceType === 'remote' ? true : job.workplaceType === 'on-site' ? false : null;
        return baseJob({
          company: company.name,
          platform: 'lever',
          jobId: job.id,
          title: job.text,
          department: job.categories?.department ?? null,
          locations,
          isRemote: detectRemote(locations, workplaceRemote),
          employmentType: job.categories?.commitment ?? null,
          applyUrl: job.applyUrl ?? job.hostedUrl,
          postedAt: job.createdAt ? new Date(job.createdAt).toISOString() : null,
        });
      }),
    };
  },

  async ashby(company) {
    const slug = company.slug;
    const url = `https://api.ashbyhq.com/posting-api/job-board/${encodeURIComponent(slug)}`;
    const { data, notFound } = await getJson(url);
    if (notFound) return { jobs: [], notFound: true };
    return {
      jobs: (data.jobs ?? []).map((job) => {
        const locations = [
          ...(job.location ? [job.location] : []),
          ...(job.secondaryLocations?.map((l) => l.location) ?? []),
        ];
        return baseJob({
          company: company.name,
          platform: 'ashby',
          jobId: job.id,
          title: job.title.trim(),
          department: job.department ?? null,
          locations,
          isRemote: detectRemote(locations, job.isRemote ?? null),
          employmentType: job.employmentType ?? null,
          applyUrl: job.applyUrl ?? job.jobUrl,
          postedAt: job.publishedAt ?? null,
        });
      }),
    };
  },

  async workday(company) {
    const { tenant, site, shard, searchTexts } = company.workday ?? {};
    if (!tenant || !site || !shard) return { jobs: [], notFound: true, status: 'bad-config' };
    const release = await workdayGate();
    try {
    if (WORKDAY_PAUSE_UNTIL && new Date().toISOString().slice(0, 10) < WORKDAY_PAUSE_UNTIL)
      throw new Error(`paused until ${WORKDAY_PAUSE_UNTIL} (Workday rate limit cool-off)`);
    if (workday429Streak >= WORKDAY_429_TRIP) throw new Error('HTTP 429 (skipped: Workday rate limit breaker open)');
    await sleep(workdayGapMs);
    const origin = `https://${tenant}.${shard}.myworkdayjobs.com`;
    const reqOpts = {
      retry403: true,
      headers: { Accept: 'application/json', 'Accept-Language': 'en-US', Origin: origin, Referer: `${origin}/${site}` },
    };
    const baseUrl = `https://${tenant}.${shard}.myworkdayjobs.com/wday/cxs/${tenant}/${site}`;
    if (WORKDAY_SITEMAP) {
      const viaSitemap = await workdaySitemapJobs(
        company, origin, site, Array.isArray(searchTexts) && searchTexts.length ? searchTexts : [''], reqOpts
      ).catch((err) => {
        // A refused or broken sitemap is reported as an error. Falling back to
        // the paged search here would send far more requests to a site that is
        // already refusing us.
        if (/429|403/.test(String(err?.message))) workday429Streak = WORKDAY_429_TRIP;
        throw new Error(`sitemap: ${err?.message ?? err}`);
      });
      if (viaSitemap) return viaSitemap;
      console.log(`  ${company.name}: no Workday sitemap (404), using the search`);
    }
    const PAGE_SIZE = 20;
    const MAX_JOBS = 500;
    // Large tenants list thousands of jobs and the 500 cap cuts most of them off.
    // An optional searchTexts array runs one keyword search per term (each capped
    // at 500) and merges the results, so the roles we care about stay in range.
    const searches = Array.isArray(searchTexts) && searchTexts.length ? searchTexts : [''];
    const byPath = new Map();
    let anyFound = false;
    let lastStatus = null;
    const failedSearches = [];
    for (const searchText of searches) {
      let offset = 0;
      let total = Infinity;
      let fetched = 0;
      while (offset < total && fetched < MAX_JOBS) {
        const limit = Math.min(PAGE_SIZE, MAX_JOBS - fetched);
        const { data, notFound, status } = await postJson(`${baseUrl}/jobs`, { appliedFacets: {}, limit, offset, searchText }, reqOpts);
        if (notFound) {
          lastStatus = status;
          failedSearches.push({ searchText, offset, status });
          break;
        }
        anyFound = true;
        if (offset === 0) total = data.total ?? 0;
        if (!data.jobPostings || data.jobPostings.length === 0) break;
        for (const p of data.jobPostings) {
          if (p.externalPath && !byPath.has(p.externalPath)) byPath.set(p.externalPath, p);
        }
        fetched += data.jobPostings.length;
        offset += data.jobPostings.length;
        await sleep(WORKDAY_DELAY_MS);
      }
    }
    if (!anyFound) return { jobs: [], notFound: true, status: lastStatus };
    const postings = [...byPath.values()];
    return {
      // Non-empty when some searches or pages failed after others worked. The
      // company is then incomplete, so a missing job is not evidence it closed.
      failedSearches,
      jobs: postings.map((posting) => {
        const locations = posting.locationsText ? [posting.locationsText] : [];
        const explicitRemote =
          posting.remoteType === 'Remote' ? true : posting.remoteType === 'On-Site' || posting.remoteType === 'Onsite' ? false : null;
        return baseJob({
          company: company.name,
          platform: 'workday',
          jobId: posting.externalPath,
          title: posting.title,
          department: null,
          locations,
          isRemote: detectRemote(locations, explicitRemote),
          employmentType: posting.timeType ?? null,
          applyUrl: `https://${tenant}.${shard}.myworkdayjobs.com/${site}${posting.externalPath}`,
          postedAt: null,
        });
      }),
    };
    } finally {
      release();
    }
  },

  async smartrecruiters(company) {
    const slug = company.slug;
    const PAGE_SIZE = 100;
    const MAX_JOBS = 500;
    const searches = Array.isArray(company.searchTexts) && company.searchTexts.length ? company.searchTexts : [''];
    const byId = new Map();
    let anyFound = false;
    let capped = false;
    for (const q of searches) {
      let offset = 0;
      let totalFound = Infinity;
      let fetched = 0;
      while (offset < totalFound && fetched < MAX_JOBS) {
        const limit = Math.min(PAGE_SIZE, MAX_JOBS - fetched);
        const qs = q ? `&q=${encodeURIComponent(q)}` : '';
        const url = `https://api.smartrecruiters.com/v1/companies/${encodeURIComponent(slug)}/postings?limit=${limit}&offset=${offset}${qs}`;
        const { data, notFound } = await getJson(url);
        if (notFound) break;
        anyFound = true;
        totalFound = data.totalFound ?? 0;
        if (!data.content || data.content.length === 0) break;
        for (const j of data.content) if (!byId.has(j.id)) byId.set(j.id, j);
        fetched += data.content.length;
        offset += data.content.length;
        await sleep(REQUEST_DELAY_MS);
      }
      // Stopped at MAX_JOBS with more postings left: the list is a moving
      // window, so a posting missing from it says nothing (12/10/2026).
      if (fetched >= MAX_JOBS && totalFound > fetched) capped = true;
    }
    if (!anyFound) return { jobs: [], notFound: true };
    const jobs = [...byId.values()];
    return {
      capped,
      jobs: jobs.map((job) => {
        const locations = job.location?.fullLocation ? [job.location.fullLocation] : [];
        return baseJob({
          company: company.name,
          platform: 'smartrecruiters',
          jobId: job.id,
          title: job.name,
          department: job.department?.label ?? job.function?.label ?? null,
          locations,
          isRemote: detectRemote(locations, job.location?.remote ?? null),
          employmentType: job.typeOfEmployment?.label ?? null,
          applyUrl: `https://jobs.smartrecruiters.com/${encodeURIComponent(job.company?.identifier ?? slug)}/${job.id}`,
          postedAt: job.releasedDate ?? null,
        });
      }),
    };
  },

  // Rippling (added 11/2026). Its public job-board API is not documented, so
  // two known shapes are tried in turn: the platform API list and the ATS
  // board list. Either one answering with a list counts as the board.
  async rippling(company) {
    const slug = company.slug;
    const attempts = [
      `https://api.rippling.com/platform/api/ats/v1/board/${encodeURIComponent(slug)}/jobs`,
      `https://ats.rippling.com/api/v2/board/${encodeURIComponent(slug)}/jobs?page=0&pageSize=100`,
    ];
    let items = null;
    let lastStatus = null;
    for (const url of attempts) {
      const { data, notFound, status } = await getJson(url);
      if (notFound) {
        lastStatus = status;
        continue;
      }
      const list = Array.isArray(data) ? data : data?.items ?? data?.results ?? data?.jobs ?? data?.content ?? null;
      if (Array.isArray(list)) {
        items = list;
        // The ATS list is paged; follow later pages when it says there are more.
        const pages = data?.totalPages ?? data?.numPages ?? 1;
        for (let p = 1; p < Math.min(pages, 20) && url.includes('page=0'); p++) {
          const more = await getJson(url.replace('page=0', `page=${p}`));
          const next = more.data?.items ?? more.data?.results ?? more.data?.jobs ?? more.data?.content;
          if (!Array.isArray(next) || !next.length) break;
          items.push(...next);
          await sleep(REQUEST_DELAY_MS);
        }
        break;
      }
      lastStatus = 'bad-shape';
    }
    if (!items) return { jobs: [], notFound: true, status: lastStatus };
    const label = (v) => (typeof v === 'string' ? v : v?.label ?? v?.name ?? v?.value ?? null);
    // The list repeats a posting once per location; merge those into one row.
    const merged = new Map();
    for (const job of items) {
      const id = String(job.uuid ?? job.id);
      const seen = merged.get(id);
      if (!seen) merged.set(id, { ...job, _locs: [label(job.workLocation), label(job.location)] });
      else seen._locs.push(label(job.workLocation), label(job.location));
    }
    return {
      jobs: [...merged.values()].map((job) => {
        const id = job.uuid ?? job.id;
        const locs = [
          ...(Array.isArray(job.locations) ? job.locations.map(label) : []),
          ...(Array.isArray(job.workLocations) ? job.workLocations.map(label) : []),
          ...job._locs,
        ].filter(Boolean);
        const locations = [...new Set(locs)];
        return baseJob({
          company: company.name,
          platform: 'rippling',
          jobId: String(id),
          title: (job.name ?? job.title ?? '').trim(),
          department: label(job.department),
          locations,
          isRemote: detectRemote(locations, typeof job.isRemote === 'boolean' ? job.isRemote : null),
          employmentType: label(job.employmentType),
          applyUrl: job.url ?? `https://ats.rippling.com/${slug}/jobs/${id}`,
          postedAt: job.createdAt ?? job.postedAt ?? null,
        });
      }),
    };
  },

  async workable(company) {
    const slug = company.slug;
    const url = `https://apply.workable.com/api/v1/widget/accounts/${encodeURIComponent(slug)}?details=false`;
    const { data, notFound } = await getJson(url);
    if (notFound) return { jobs: [], notFound: true };
    return {
      jobs: (data.jobs ?? []).map((job) => {
        const locations = [job.city, job.state, job.country].filter(Boolean);
        return baseJob({
          company: company.name,
          platform: 'workable',
          jobId: job.shortcode,
          title: job.title,
          department: job.department ?? null,
          locations,
          isRemote: detectRemote(locations, job.telecommuting ?? null),
          employmentType: job.employment_type ?? null,
          applyUrl: job.application_url ?? job.shortlink ?? job.url ?? `https://apply.workable.com/j/${job.shortcode}`,
          postedAt: job.published_on ?? null,
        });
      }),
    };
  },

  async recruitee(company) {
    const slug = company.slug;
    const url = `https://${encodeURIComponent(slug)}.recruitee.com/api/offers/`;
    const { data, notFound } = await getJson(url);
    if (notFound) return { jobs: [], notFound: true };
    return {
      jobs: (data.offers ?? []).map((offer) => {
        const locations = offer.locations?.length
          ? offer.locations.map((l) => l.name).filter(Boolean)
          : offer.location
          ? [offer.location]
          : [];
        const explicitRemote = offer.remote === true ? true : offer.hybrid === true ? null : offer.remote === false ? false : null;
        return baseJob({
          company: company.name,
          platform: 'recruitee',
          jobId: String(offer.id),
          title: offer.title,
          department: offer.department ?? null,
          locations,
          isRemote: detectRemote(locations, explicitRemote),
          employmentType: offer.employment_type_code ?? null,
          applyUrl: offer.careers_url,
          postedAt: offer.published_at ?? null,
        });
      }),
    };
  },

  async personio(company) {
    const slug = company.slug;
    const url = `https://${encodeURIComponent(slug)}.jobs.personio.de/xml`;
    const { data: xml, notFound } = await getText(url);
    if (notFound || !xml || !xml.includes('<position>')) return { jobs: [], notFound: true };
    const positions = parsePersonioXml(xml);
    return {
      jobs: positions.map((position) =>
        baseJob({
          company: company.name,
          platform: 'personio',
          jobId: position.id,
          title: position.name,
          department: position.department,
          locations: position.locations,
          isRemote: detectRemote(position.locations),
          employmentType: position.employmentType,
          applyUrl: `https://${slug}.jobs.personio.de/job/${position.id}`,
          postedAt: position.createdAt,
        })
      ),
    };
  },

  async bamboohr(company) {
    const slug = company.slug;
    const url = `https://${encodeURIComponent(slug)}.bamboohr.com/careers/list`;
    const { data: body, notFound } = await getText(url);
    if (notFound) return { jobs: [], notFound: true };
    let data;
    try {
      data = JSON.parse(body);
    } catch {
      return { jobs: [], notFound: true };
    }
    if (!Array.isArray(data.result)) return { jobs: [], notFound: true };
    return {
      jobs: data.result.map((job) => {
        const location = job.location ?? {};
        const atsLocation = job.atsLocation ?? {};
        const locations = [location.city, location.state, atsLocation.city, atsLocation.province, atsLocation.state, atsLocation.country]
          .filter((v, i, all) => Boolean(v) && all.indexOf(v) === i);
        return baseJob({
          company: company.name,
          platform: 'bamboohr',
          jobId: job.id,
          title: job.jobOpeningName.trim(),
          department: job.departmentLabel ?? null,
          locations,
          isRemote: detectRemote(locations, job.isRemote ?? null),
          employmentType: job.employmentStatusLabel ?? null,
          applyUrl: `https://${slug}.bamboohr.com/careers/${job.id}`,
          postedAt: null,
        });
      }),
    };
  },
};

function parsePersonioXml(xml) {
  const positions = [];
  const blocks = xml.match(/<position>[\s\S]*?<\/position>/g) ?? [];
  for (const block of blocks) {
    const id = matchTag(block, 'id');
    const name = matchTag(block, 'name');
    if (!id || !name) continue;
    const officeValues = [...block.matchAll(/<office>([\s\S]*?)<\/office>/g)].map((m) => m[1].trim());
    const locations = officeValues.flatMap((v) => v.split(',')).map((p) => p.trim()).filter(Boolean);
    positions.push({
      id,
      name: decodeEntities(name).trim(),
      department: matchTag(block, 'department'),
      employmentType: matchTag(block, 'employmentType'),
      locations,
      createdAt: matchTag(block, 'createdAt'),
    });
  }
  return positions;
}

function matchTag(block, tag) {
  const m = block.match(new RegExp(`<${tag}>([\\s\\S]*?)<\\/${tag}>`));
  if (!m) return null;
  const value = decodeEntities(m[1]).trim();
  return value.length > 0 ? value : null;
}

function decodeEntities(text) {
  return text
    .replace(/&amp;/g, '&')
    .replace(/&nbsp;/g, ' ')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&#39;/g, "'")
    .replace(/&quot;/g, '"');
}

// ---------------------------------------------------------------------------
// Runner: bounded concurrency over companies.json, never let one failure sink the run
// ---------------------------------------------------------------------------

async function mapWithConcurrency(items, limit, fn) {
  const results = new Array(items.length);
  let next = 0;
  async function worker() {
    while (next < items.length) {
      const i = next++;
      results[i] = await fn(items[i], i);
      await sleep(REQUEST_DELAY_MS);
    }
  }
  const workers = Array.from({ length: Math.min(limit, items.length) }, worker);
  await Promise.all(workers);
  return results;
}

function xmlEscape(str) {
  return String(str == null ? '' : str)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&apos;');
}

function jobKey(job) {
  return `${job.platform}:${job.jobId}`;
}

function toRss(newJobs, meta) {
  const items = newJobs
    .map((job) => {
      const title = xmlEscape(`${job.title ?? 'Untitled role'} — ${job.company ?? 'Unknown company'}`);
      const link = xmlEscape(job.applyUrl ?? '');
      const locations = Array.isArray(job.locations) ? job.locations.join(', ') : '';
      const description = xmlEscape(
        [job.company, locations, job.platform].filter(Boolean).join(' · ')
      );
      const pubDate = new Date(job.firstSeenAt ?? Date.now()).toUTCString();
      const guid = xmlEscape(jobKey(job));
      return `    <item>
      <title>${title}</title>
      <link>${link}</link>
      <description>${description}</description>
      <pubDate>${pubDate}</pubDate>
      <guid isPermaLink="false">${guid}</guid>
    </item>`;
    })
    .join('\n');

  return `<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>open-jobs-data — new postings since last snapshot</title>
    <link>https://github.com/ConorsCode/open-jobs-data</link>
    <description>Postings that appeared since the previous daily snapshot (${xmlEscape(
      meta.previousSnapshotAt ?? 'no previous snapshot'
    )}). This means "newly appeared in our data," not necessarily "posted today" — a company added to our tracked list will show all its jobs as new on that first run.</description>
    <language>en-us</language>
    <lastBuildDate>${new Date(meta.generatedAt).toUTCString()}</lastBuildDate>
${items}
  </channel>
</rss>
`;
}

function toCsv(rows) {
  const headers = ['company', 'platform', 'jobId', 'title', 'department', 'locations', 'isRemote', 'employmentType', 'applyUrl', 'postedAt', 'scrapedAt'];
  const escape = (v) => {
    if (v === null || v === undefined) return '';
    const s = Array.isArray(v) ? v.join('; ') : String(v);
    if (/[",\n]/.test(s)) return `"${s.replace(/"/g, '""')}"`;
    return s;
  };
  const lines = [headers.join(',')];
  for (const row of rows) {
    lines.push(headers.map((h) => escape(row[h])).join(','));
  }
  return lines.join('\n') + '\n';
}

async function readPreviousSnapshot() {
  try {
    const raw = await readFile(path.join(ROOT, 'data', 'jobs.json'), 'utf8');
    const jobs = JSON.parse(raw);
    if (!Array.isArray(jobs)) return null;
    return jobs;
  } catch (err) {
    if (err.code === 'ENOENT') return null;
    // Malformed previous file — treat like "no previous snapshot" rather than
    // crashing the whole run, but this is unusual enough to be worth a log.
    console.error('Could not parse previous data/jobs.json, treating as no previous snapshot:', err.message);
    return null;
  }
}

async function readPreviousSummary() {
  try {
    const raw = await readFile(path.join(ROOT, 'data', 'summary.json'), 'utf8');
    return JSON.parse(raw);
  } catch {
    return null;
  }
}

// Moved-board search (Kevin, 12/21/2026). A board that reads not-found, or
// answers but lists no jobs, often means the company changed job platform. A
// few such companies a run are looked up by name on the other board platforms.
// Finds are candidates for a person to confirm (another company can own the
// same slug): companies.json is never changed here. Each company is looked up
// again after two weeks. The record is data/moved-boards.json.
const MOVED_PER_RUN = 4;
const MOVED_RECHECK_DAYS = 14;
const MOVED_PLATFORMS = ['greenhouse', 'lever', 'ashby', 'workable', 'recruitee', 'rippling'];
// 12/26/2026 (retro): finds a person has ruled out as another company, as "platform slug".
// Ghost Foundation is not the Ghost on greenhouse (ghst.io) or on ashby.
const MOVED_IGNORE = { 'Ghost Foundation': ['greenhouse ghost', 'ashby ghost'] };
const ATS_HOSTS = /(?:^|\.)(?:greenhouse\.io|lever\.co|ashbyhq\.com|workable\.com|recruitee\.com|rippling\.com)$/i;
// A find is named after the company when the board's own name (Greenhouse gives one) or a
// careers site of its own (an apply link off the ATS host) carries a word of the company's
// name. nameCheck: "match", "mismatch" (dropped) or "unknown" (kept for a person to confirm).
// "mismatch" only when every sign there is disagrees: the board name (Greenhouse) and an
// off-ATS host. One sign that agrees is "match", no sign either way is "unknown".
async function movedNameCheck(c, platform, slug, sampleUrl) {
  // Words in parentheses count too: "Sword Health (Headspace)" can move under either name.
  const words = c.name.toLowerCase().replace(/\.(com|ai|io)\b/g, ' ').replace(/[^a-z0-9]+/g, ' ').trim().split(' ');
  const strong = words.filter((w) => w.length > 2 && !['inc', 'the', 'and', 'labs', 'group', 'health', 'technologies', 'company'].includes(w));
  if (!strong.length) return 'unknown'; // N, Ro, BD: too short to judge
  const has = (s) => strong.some((w) => String(s ?? '').toLowerCase().replace(/[^a-z0-9]+/g, '').includes(w));
  const signs = [];
  if (platform === 'greenhouse') {
    try {
      const { data, notFound } = await getJson(`https://boards-api.greenhouse.io/v1/boards/${encodeURIComponent(slug)}`);
      if (!notFound && data?.name) signs.push(has(data.name));
    } catch { /* no board name */ }
  }
  let host = '';
  try { host = new URL(sampleUrl).host; } catch { /* no link */ }
  if (host && !ATS_HOSTS.test(host)) signs.push(has(host));
  if (!signs.length) return 'unknown';
  return signs.some(Boolean) ? 'match' : 'mismatch';
}
async function findMovedBoards(companies, statuses) {
  const FILE = path.join(ROOT, 'data', 'moved-boards.json');
  let state = {};
  try { state = JSON.parse(await readFile(FILE, 'utf8')); } catch { /* first run */ }
  try {
    const missing = new Map(statuses.filter((s) => MOVED_PLATFORMS.concat('smartrecruiters').includes(s.platform)
      && ((s.status === 'not-found' && s.httpStatus !== 403) || (s.status === 'ok' && !s.jobs))).map((s) => [s.company, s.status === 'ok' ? 'empty' : 'not-found']));
    for (const name of Object.keys(state)) if (!missing.has(name)) delete state[name]; // fixed, or listing jobs again
    // A company is looked up again after MOVED_RECHECK_DAYS, or at once when its reason changed
    // (an empty board that now reads not-found, as Coursera did on 12/24).
    const due = companies.filter((c) => missing.has(c.name) && (state[c.name]?.reason !== missing.get(c.name)
      || !(Date.now() - Date.parse(state[c.name]?.checkedAt ?? '') < MOVED_RECHECK_DAYS * 86400000)))
      .sort((a, b) => (missing.get(a.name) === 'empty') - (missing.get(b.name) === 'empty') || (state[a.name]?.checkedAt ?? '').localeCompare(state[b.name]?.checkedAt ?? ''))
      .slice(0, MOVED_PER_RUN);
    for (const c of due) {
      const words = c.name.toLowerCase().replace(/\(.*?\)/g, ' ').replace(/\.(com|ai|io)\b/g, ' ').replace(/[^a-z0-9]+/g, ' ').trim().split(' ');
      const slugs = [...new Set([String(c.slug ?? '').toLowerCase(), words.join(''), words.join('-')].filter((s) => s.length > 2))];
      const found = [];
      for (const platform of MOVED_PLATFORMS) {
        for (const slug of slugs) {
          if (platform === c.platform && slug === String(c.slug ?? '').toLowerCase()) continue;
          if ((MOVED_IGNORE[c.name] ?? []).includes(`${platform} ${slug}`)) continue;
          await sleep(500);
          try {
            const r = await platforms[platform]({ name: c.name, platform, slug });
            if (!r.notFound && r.jobs?.length) {
              const nameCheck = await movedNameCheck(c, platform, slug, r.jobs[0].applyUrl);
              if (nameCheck === 'mismatch') { console.log(`  ${c.name}: ${platform} ${slug} belongs to another company, skipped`); continue; }
              found.push({ platform, slug, jobs: r.jobs.length, sample: r.jobs[0].title, sampleUrl: r.jobs[0].applyUrl, nameCheck });
              break;
            }
          } catch { /* a refused or failed lookup is simply no find */ }
        }
      }
      state[c.name] = { from: `${c.platform} ${c.slug}`, reason: missing.get(c.name), checkedAt: nowIso(), found };
      console.log(`Moved-board search, ${c.name}: ${found.map((f) => `${f.platform} ${f.slug} (${f.jobs})`).join(', ') || 'nothing found'}`);
    }
    await writeFile(FILE, JSON.stringify(state, null, 2) + '\n');
  } catch (err) {
    console.error('Moved-board search failed:', err.message);
  }
  return Object.entries(state).filter(([, v]) => v.found?.length).map(([company, v]) => ({ company, ...v }));
}

async function main() {
  const companiesRaw = await readFile(path.join(ROOT, 'companies.json'), 'utf8');
  const companies = JSON.parse(companiesRaw);

  // Must be read BEFORE we overwrite data/jobs.json below.
  const previousJobs = await readPreviousSnapshot();
  const previousSummary = await readPreviousSummary();
  const previousSnapshotAt = previousSummary?.generatedAt ?? null;

  console.log(`Fetching ${companies.length} companies across ${new Set(companies.map((c) => c.platform)).size} platforms...`);

  const startedAt = Date.now();
  const perCompanyStatus = [];

  async function runOne(company, attempt) {
    const fetcher = platforms[company.platform];
    const entry = { company: company.name, platform: company.platform, attempt };
    if (!fetcher) return { entry: { ...entry, status: 'unsupported-platform', jobs: 0 }, jobs: [] };
    // elapsedMs (added 11/2026) is how long this company took, including any
    // wait for the Workday queue, so slow boards are visible in summary.json.
    const t0 = Date.now();
    try {
      const { jobs, notFound, status, failedSearches, capped } = await fetcher(company);
      if (notFound) return { entry: { ...entry, status: 'not-found', httpStatus: status ?? null, jobs: 0, elapsedMs: Date.now() - t0 }, jobs: [] };
      const ok = { ...entry, status: 'ok', jobs: jobs.length, elapsedMs: Date.now() - t0 };
      if (capped) ok.capped = true;
      if (failedSearches && failedSearches.length) {
        ok.status = 'partial';
        ok.failedSearches = failedSearches;
      }
      return { entry: ok, jobs };
    } catch (err) {
      return { entry: { ...entry, status: `error: ${err.message}`, jobs: 0, elapsedMs: Date.now() - t0 }, jobs: [] };
    }
  }

  // --dry-run [--only=platform,platform] [--company=Name,Name] fetches the
  // chosen companies, prints what came back and writes nothing. It is for
  // trying a new company or platform without waiting for the nightly run.
  // --probe=slug,slug tries each slug on every board platform that needs only
  // a slug, to find where a company's jobs moved. Writes nothing.
  if (PROBE_SLUGS.length) {
    for (const slug of PROBE_SLUGS) {
      for (const platform of ['greenhouse', 'lever', 'ashby', 'workable', 'smartrecruiters', 'recruitee', 'rippling']) {
        const r = await runOne({ name: slug, platform, slug }, 1);
        if (r.entry.status === 'ok' && r.jobs.length) console.log(`FOUND ${slug} on ${platform}: ${r.jobs.length} jobs, e.g. ${r.jobs[0].title}`);
        else console.log(`  ${slug} on ${platform}: ${r.entry.status} ${r.jobs.length}`);
      }
    }
    return;
  }

  if (DRY_RUN) {
    const picked = companies.filter(
      (c) => (!ONLY_PLATFORMS.length || ONLY_PLATFORMS.includes(c.platform)) && (!ONLY_COMPANIES.length || ONLY_COMPANIES.includes(c.name.toLowerCase()))
    );
    console.log(`Dry run: ${picked.length} companies, nothing is written.`);
    for (const c of picked) {
      const r = await runOne(c, 1);
      console.log(JSON.stringify(r.entry));
      for (const j of r.jobs.slice(0, 5)) console.log(`   ${j.title} | ${j.locations.join('; ')} | ${j.applyUrl}`);
    }
    return;
  }

  // Workday daily plan (12/21/2026), see WORKDAY_PLAN.
  const WD_STATE = path.join(ROOT, 'data', 'workday-rotation.json');
  let wdState = { cursor: 0, tenants: {}, runs: [] };
  try { wdState = { ...wdState, ...JSON.parse(await readFile(WD_STATE, 'utf8')) }; } catch { /* first run */ }
  const wdPlan = process.env.WORKDAY_ROTATION === '0' ? null : WORKDAY_PLAN;
  const wdAll = companies.filter((c) => c.platform === 'workday').sort((a, b) => a.name.localeCompare(b.name));
  let wdPick = new Set(wdAll);
  if (wdPlan && wdAll.length) {
    wdPick = new Set(pickWorkday(wdAll, wdState));
    workdayGapMs = wdPlan.gapMs;
    console.log(`Workday ${wdPlan.name}: ${[...wdPick].map((c) => c.name).join(', ') || 'none this run'}`);
  }
  // Carried jobs older than WORKDAY_CARRY_MAX_DAYS are dropped, so a tenant that keeps
  // failing (or left Workday) does not keep closed postings in jobs.json for good.
  // 12/26/2026: 21 days to 240. Most wd1 and wd5 tenants come round only about every 180
  // days (WORKDAY_DUE_DAYS), and a 21-day cap dropped their jobs silently long before their
  // turn (and then all their postings counted as a new company). Carried jobs are never
  // evidence that a posting is live (daily check A17).
  const WORKDAY_CARRY_MAX_DAYS = 240;
  const carryCutoff = new Date(Date.now() - WORKDAY_CARRY_MAX_DAYS * 86400000).toISOString();
  const carriedJobs = (company) => {
    const from = wdState.tenants[company.name]?.lastReadAt ?? previousSnapshotAt;
    return (previousJobs ?? [])
      .filter((j) => j.company === company.name && j.platform === 'workday')
      .map((j) => ({ ...j, carriedFrom: j.carriedFrom ?? from }))
      .filter((j) => j.carriedFrom && j.carriedFrom >= carryCutoff);
  };
  // A tenant read for the first time since the pause has no jobs in the previous snapshot, so its
  // postings are treated as a new company and left out of new-jobs.json (the usual rule). The daily
  // check's Monday backlog scan of jobs.json picks them up.
  const runOneOrCarry = (company, attempt) => {
    if (company.platform === 'workday' && !wdPick.has(company)) {
      const jobs = carriedJobs(company);
      const carriedFrom = jobs[0]?.carriedFrom ?? null;
      return Promise.resolve({ entry: { company: company.name, platform: 'workday', attempt, status: 'carried', jobs: jobs.length, carriedFrom }, jobs });
    }
    return runOne(company, attempt);
  };

  // Workday tenants run one at a time in list order. Small full-list tenants go
  // first and the tenants with the most search terms last (Intel, Salesforce
  // and Adobe page through the most results), so a Workday rate limit late in
  // the pass costs the least. Other platforms keep their order.
  const WORKDAY_LAST = ['intel', 'salesforce', 'adobe'];
  const wdWeight = (c) =>
    c.platform !== 'workday' ? 0 : wdPlan ? (workdayStrict(c) ? 200 : 100) : WORKDAY_LAST.includes(c.name.toLowerCase()) ? 100 : (c.workday?.searchTexts?.length ?? 0);
  companies.sort((a, b) => wdWeight(a) - wdWeight(b));
  const firstPass = await mapWithConcurrency(companies, CONCURRENCY, (company) => runOneOrCarry(company, 1));
  const outcome = new Map(companies.map((c, i) => [c, firstPass[i]]));

  // One retry pass for anything that failed or came back partial, after a pause.
  const retry = companies.filter((c) => {
    const st = outcome.get(c).entry.status;
    // During the Workday rotation a refused tenant waits for its next turn instead of a retry.
    return st !== 'ok' && st !== 'unsupported-platform' && st !== 'carried' && !(wdPlan && c.platform === 'workday');
  });
  if (retry.length) {
    console.log(`Retrying ${retry.length} companies after ${RETRY_PASS_WAIT_MS / 1000}s: ${retry.map((c) => c.name).join(', ')}`);
    await sleep(RETRY_PASS_WAIT_MS);
    workday429Streak = 0;
    const second = await mapWithConcurrency(retry, 2, (company) => runOne(company, 2));
    retry.forEach((c, i) => {
      const before = outcome.get(c);
      const after = second[i];
      // Keep whichever attempt got further.
      const rank = (r) => (r.entry.status === 'ok' ? 2 : r.entry.status === 'partial' ? 1 : 0);
      if (rank(after) > rank(before) || (rank(after) === rank(before) && after.jobs.length >= before.jobs.length)) {
        outcome.set(c, after);
      }
    });
  }
  // A Workday tenant whose read failed keeps its last read jobs too (status stays the error).
  for (const c of companies) {
    const o = outcome.get(c);
    if (c.platform === 'workday' && !['ok', 'partial', 'carried', 'not-found'].includes(o.entry.status) && !o.jobs.length) {
      const jobs = carriedJobs(c);
      if (jobs.length) outcome.set(c, { entry: { ...o.entry, carried: jobs.length, carriedFrom: jobs[0].carriedFrom }, jobs });
    }
  }
  for (const c of companies) perCompanyStatus.push(outcome.get(c).entry);
  const results = companies.map((c) => outcome.get(c).jobs);
  let workdayTrial = null;
  if (wdPlan && wdPick.size) {
    const at = nowIso();
    const tried = companies.filter((c) => c.platform === 'workday' && wdPick.has(c)).map((c) => ({ company: c.name, status: outcome.get(c).entry.status, jobs: outcome.get(c).entry.status === 'ok' ? outcome.get(c).jobs.length : 0 }));
    const asked = tried.filter((t) => !/breaker open/.test(t.status)); // a skipped tenant keeps its turn
    for (const t of asked) {
      const prev = wdState.tenants[t.company] ?? {};
      wdState.tenants[t.company] = { ...prev, lastTriedAt: at, lastOutcome: t.status, ...(t.status === 'ok' ? { lastReadAt: at } : {}) };
    }
    const strictAsked = asked.find((t) => wdAll.some((c) => c.name === t.company && workdayStrict(c)));
    if (strictAsked) {
      const st = { turns: 0, refused: 0, ...(wdState.strict ?? {}) };
      st.turns += 1;
      st.refused = /429|403/.test(strictAsked.status) ? st.refused + 1 : 0;
      st.restUntil = st.refused >= WORKDAY_REST_AFTER ? new Date(Date.now() + WORKDAY_REST_DAYS * 86400000).toISOString() : null;
      if (st.restUntil) st.refused = 0; // 12/26/2026: a rest starts the count again
      wdState.strict = st;
    }

    workdayTrial = { plan: wdPlan.name, perRun: wdPick.size, gapMs: wdPlan.gapMs, tried, ok: tried.filter((t) => t.status === 'ok').length, first429: tried.find((t) => /429/.test(t.status) && !/breaker open/.test(t.status))?.company ?? null };
    wdState.runs = [...(wdState.runs ?? []), { at, ...workdayTrial }].slice(-90);
    await writeFile(WD_STATE, JSON.stringify(wdState, null, 2) + '\n');
  }

  const allJobs = results.flat();
  const elapsedMs = Date.now() - startedAt;

  await mkdir(path.join(ROOT, 'data'), { recursive: true });

  // ---------------------------------------------------------------------
  // Diff against the previous snapshot BEFORE overwriting it.
  //
  // Semantics: "newSinceLastSnapshot" means a (platform, jobId) pair that
  // did not exist in the previous run's data/jobs.json. This is NOT the
  // same as "posted today" — postedAt (when platforms expose it) is the
  // platform's own claim about posting date; a job can appear here because
  // it's genuinely brand new, or because it belongs to a company that was
  // just added to companies.json and is appearing in our data for the
  // first time.
  //
  // To avoid the misleading "we just added a company, so all 40 of its
  // jobs are 'new'" case, we only count a job as new if its company was
  // ALSO present in the previous snapshot. Jobs from companies with no
  // presence in the previous snapshot (brand new company additions) are
  // excluded from new-jobs.json/xml entirely — see data/README.md.
  let newJobs = [];
  let firstRun = previousJobs === null;
  if (!firstRun) {
    const previousKeys = new Set(previousJobs.map(jobKey));
    const previousCompanies = new Set(previousJobs.map((j) => j.company));
    const generatedAt = nowIso();
    newJobs = allJobs
      .filter((job) => !previousKeys.has(jobKey(job)) && previousCompanies.has(job.company))
      .map((job) => ({ ...job, firstSeenAt: generatedAt }));
  }

  // gone-jobs.json (added 11/2026): postings in the previous snapshot that are
  // missing now, listed only for companies that read cleanly ("ok") in both
  // runs, since a failed or partial board says nothing about one posting. It
  // only adds information; nothing else in the dataset depends on it.
  let goneJobs = [];
  const goneSkipped = [];
  if (!firstRun) {
    const currentKeys = new Set(allJobs.map(jobKey));
    const statusNow = new Map(perCompanyStatus.map((s) => [s.company, s.status]));
    // A Workday tenant that was carried in the previous run (rotation, or a failed turn whose jobs
    // were kept) is compared against those kept jobs, which came from its last good read.
    const statusBefore = new Map((previousSummary?.perCompanyStatus ?? []).map((s) => [s.company, s.carried > 0 ? 'carried' : s.status]));
    // A board cut off at its job cap is a moving window, not the full list.
    // Snapshots before 12/10 have no capped flag, so a SmartRecruiters board at
    // exactly 500 then counts as capped too.
    const cappedNow = new Set([...perCompanyStatus, ...(previousSummary?.perCompanyStatus ?? [])]
      .filter((s) => s.capped || (s.platform === 'smartrecruiters' && s.jobs >= 500)).map((s) => s.company));
    const goneAt = nowIso();
    for (const job of previousJobs) {
      if (currentKeys.has(jobKey(job))) continue;
      if (statusNow.get(job.company) !== 'ok' || cappedNow.has(job.company) || (statusBefore.size && !['ok', 'carried'].includes(statusBefore.get(job.company)))) {
        if (!goneSkipped.includes(job.company)) goneSkipped.push(job.company);
        continue;
      }
      goneJobs.push({ ...job, lastSeenAt: job.carriedFrom ?? previousSnapshotAt, goneDetectedAt: goneAt });
    }
  }
  await writeFile(path.join(ROOT, 'data', 'gone-jobs.json'), JSON.stringify(goneJobs, null, 2) + '\n');

  await writeFile(path.join(ROOT, 'data', 'jobs.json'), JSON.stringify(allJobs, null, 2) + '\n');
  await writeFile(path.join(ROOT, 'data', 'jobs.csv'), toCsv(allJobs));

  // new-jobs.json is a plain array, same convention as jobs.json, so the app
  // (and any other consumer) can treat it identically — just fewer rows,
  // each with an added firstSeenAt. Metadata (count, previousSnapshotAt,
  // first-run note) lives in summary.json, not duplicated here.
  const newJobsGeneratedAt = nowIso();
  await writeFile(path.join(ROOT, 'data', 'new-jobs.json'), JSON.stringify(newJobs, null, 2) + '\n');
  await writeFile(
    path.join(ROOT, 'data', 'new-jobs.xml'),
    toRss(newJobs, { generatedAt: newJobsGeneratedAt, previousSnapshotAt })
  );

  const byPlatform = {};
  const byCompany = {};
  for (const job of allJobs) {
    byPlatform[job.platform] = (byPlatform[job.platform] ?? 0) + 1;
    byCompany[job.company] = (byCompany[job.company] ?? 0) + 1;
  }

  const movedBoards = await findMovedBoards(companies, perCompanyStatus);

  const summary = {
    movedBoards,
    generatedAt: nowIso(),
    total: allJobs.length,
    byPlatform,
    byCompany,
    companiesAttempted: companies.length,
    companiesOk: perCompanyStatus.filter((s) => s.status === 'ok').length,
    companiesPartial: perCompanyStatus.filter((s) => s.status === 'partial').length,
    companiesFailed: perCompanyStatus.filter((s) => s.status !== 'ok' && s.status !== 'partial' && s.status !== 'carried').length,
    // Workday daily plan (12/21/2026): tenants not read this run, and what the read tenants answered.
    companiesCarried: perCompanyStatus.filter((s) => s.status === 'carried').length,
    workdayTrial,
    elapsedMs,
    // "new since last snapshot" — see data/README.md for exact semantics
    // (appeared-in-data, not necessarily posted-today; excludes jobs whose
    // company wasn't present in the previous snapshot).
    newSinceLastSnapshot: newJobs.length,
    previousSnapshotAt,
    newSinceLastSnapshotFirstRun: firstRun,
    // Added 11/2026, all informational: a board that answers but lists no
    // jobs still counts as "ok" above, so it is also listed here with the
    // first run it was seen empty (a long streak usually means the company
    // moved to another ATS). goneSinceLastSnapshot counts data/gone-jobs.json.
    companiesEmpty: perCompanyStatus
      .filter((s) => s.status === 'ok' && s.jobs === 0)
      .map((s) => ({
        company: s.company,
        platform: s.platform,
        emptySince: (previousSummary?.companiesEmpty ?? []).find((e) => e.company === s.company)?.emptySince ?? nowIso(),
      })),
    goneSinceLastSnapshot: goneJobs.length,
    goneSkippedCompanies: goneSkipped,
    perCompanyStatus,
  };
  await writeFile(path.join(ROOT, 'data', 'summary.json'), JSON.stringify(summary, null, 2) + '\n');

  console.log(`Done in ${(elapsedMs / 1000).toFixed(1)}s. Total jobs: ${allJobs.length}`);
  console.log('By platform:', byPlatform);
  console.log(`Companies ok: ${summary.companiesOk}/${summary.companiesAttempted}`);
  console.log(
    firstRun
      ? 'New-since-last-snapshot: first run, no previous snapshot to diff against (0 by definition).'
      : `New since last snapshot: ${newJobs.length} (previous snapshot: ${previousSnapshotAt})`
  );
  const failed = perCompanyStatus.filter((s) => s.status !== 'ok' && s.status !== 'carried');
  if (failed.length) {
    console.log('Failed/empty companies:', failed.map((f) => `${f.company}(${f.platform}):${f.status}`).join(', '));
  }
}

main().catch((err) => {
  console.error('Fatal error:', err);
  process.exit(1);
});
