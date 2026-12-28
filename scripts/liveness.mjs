#!/usr/bin/env node
// Nightly browser liveness check for a short list of job postings.
//
// Reads data/liveness-targets.json, opens each posting once in headless
// Chromium (Playwright), and writes data/liveness.json with what it saw.
// This is for employer postings whose pages only render in a real browser
// (ADP, Eightfold, Avature and similar), so the morning check can tell a live
// posting from a closed one without a person opening it.
//
// Ground rules:
//   - robots.txt is honored. A path disallowed for us or for "*" is skipped
//     and recorded as robots_disallowed. robots.txt that cannot be read
//     (5xx or network error) also means skip.
//   - Challenges are never bypassed. A CAPTCHA, a "verify you are human"
//     page or a bot-protection interstitial is recorded as blocked and left
//     alone. No stealth plugins, no retries after a challenge, no proxies.
//   - One page load per posting per run, one at a time, with a pause
//     between loads. The one exception: when the site's own app shows a
//     generic error ("an unexpected error has occurred, please try again"),
//     the page is loaded once more after a short wait. ADP did this on
//     10/23/2026 for two postings it had shown fine five hours earlier.
//   - Text is read from every frame on the page, not only the top one:
//     iCIMS shows the posting inside an iframe on the same site.
//   - The script always exits 0 so it can never fail the dataset workflow.
//     Problems are recorded in the output instead.
//
// Outcomes per target:
//   live               page rendered and the posting's title appears on it
//   closed_text        the page says the posting is closed, filled, expired or gone
//   gone               HTTP 404 or 410
//   redirected         landed somewhere else without the title (often a closed
//                      req bounced to the careers home page, but not proof)
//   blocked            bot protection or CAPTCHA, or HTTP 401/403/429
//   robots_disallowed  robots.txt asks automated agents not to load this path
//   robots_unavailable robots.txt could not be read, so the page was not loaded
//   retitled           same posting URL, no closed wording, but the page now
//                      carries a different job title (JSON-LD JobPosting title
//                      or the page's h1). The script writes the new title into
//                      data/liveness-targets.json (added 11/2026), so the next
//                      run reads it as live; the morning check updates the
//                      role record and re-screens the posting.
//   unclear            rendered, but neither the title nor closed wording found
//   error              navigation failed (timeout, DNS, TLS)
//
// A target with "captureText": true also keeps up to 8,000 characters of the
// page's text in its result, for postings no other route can read.
//
// Boards (the "boards" list in the targets file, added 10/23/2026): some
// employers' own careers sites only list their jobs in a browser (Burns &
// McDonnell and HNTB on .jobs sites, EquipmentShare). For each board the
// script loads the listing page once, under the same robots.txt and
// no-challenge rules, and records the job links it shows (title text and
// URL) in data/liveness.json under "boards". That is a list for discovery,
// not a verdict on any one posting. Board outcomes: listed, empty, blocked,
// robots_disallowed, robots_unavailable, error.
//
// Robots audit (the "robotsAudit" list, added 10/25/2026): for each host, the
// script reads robots.txt only and records what it says to each agent for the
// listed paths, under "robotsAudit" in data/liveness.json.

import { readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const TARGETS = process.env.LIVENESS_TARGETS || path.join(ROOT, 'data', 'liveness-targets.json');
const OUT = process.env.LIVENESS_OUT || path.join(ROOT, 'data', 'liveness.json');
const STATS = process.env.LIVENESS_BOARD_STATS || path.join(ROOT, 'data', 'board-stats.json');
const BOT_TOKEN = 'open-jobs-data-liveness';
const MAX_TARGETS = 40;
// Boards checked per run. Each takes about 8 seconds, so 20 adds under 3
// minutes to a run that has a 25 minute limit. Resting boards (see
// board-stats.json below) do not count until their weekly turn (12/10/2026).
const MAX_BOARDS = 20;
const MAX_BOARD_LINKS = 200;
const CAPTURE_TEXT_CHARS = 8000;
const PAUSE_MS = Number(process.env.LIVENESS_PAUSE_MS ?? 4000);
const NAV_TIMEOUT_MS = 45000;
const RENDER_WAIT_MS = 15000;
const APP_ERROR_RETRY_MS = Number(process.env.LIVENESS_APP_ERROR_RETRY_MS ?? 20000);
const APP_ERROR = /(?:an unexpected error has occurred|something went wrong)[^.]{0,40}[.!]?\s*(?:please )?try again/i;

const CLOSED_PATTERNS = [
  /no longer (?:accepting applications|available|open|active|posted)/i,
  /(?:job|position|posting|requisition|opening|role)[^.]{0,40}(?:has been|is|was) (?:filled|closed|removed|expired|deleted|cancell?ed)/i,
  /this (?:job|position|posting|requisition|opening) (?:has )?expired/i,
  /(?:job|position|posting) (?:not found|does not exist|could not be found)/i,
  /the job you are (?:trying to apply for|looking for) (?:has been filled|is no longer)/i,
  /sorry,? (?:this|the) (?:job|position|posting)[^.]{0,40}(?:removed|closed|filled|unavailable|no longer)/i,
  /applications? (?:for this (?:job|position|role) )?(?:are|is) (?:now )?closed/i,
  /the (?:job|position|posting) you are looking for (?:may have|has) (?:been )?closed/i,
  // Workday's answer for a removed req, served with HTTP 200 (12/21/2026).
  /the page you are looking for (?:doesn.?t|does not) exist/i,
];
const CHALLENGE_TEXT = [
  /just a moment\.\.\./i, /attention required/i, /verify (?:that )?you are (?:a )?human/i,
  /are you a robot/i, /unusual traffic/i, /access denied/i, /request (?:was )?blocked/i,
  /checking your browser/i, /press (?:&|and) hold/i, /enable javascript and cookies to continue/i,
];
const CHALLENGE_HTML = [/cf-chl|challenge-platform/i, /captcha/i, /datadome/i, /perimeterx|px-captcha/i, /_incapsula_|imperva/i, /akamai.{0,40}bot manager/i];

const sleep = ms => new Promise(r => setTimeout(r, ms));

// innerText of the top frame first, then of each child frame. A frame that
// cannot be read (detached, still navigating) is skipped.
async function pageText(page) {
  const parts = [];
  for (const f of page.frames()) {
    try { parts.push(await f.evaluate(() => (document.body && document.body.innerText) || '')); } catch { /* skip */ }
  }
  return parts.join('\n');
}
const norm = s => String(s || '').toLowerCase().replace(/&amp;/g, '&').replace(/[^a-z0-9]+/g, '');
const clip = (s, n = 160) => String(s || '').replace(/\s+/g, ' ').trim().slice(0, n);

// ---- robots.txt -----------------------------------------------------------
const robotsCache = new Map();

function parseRobots(text) {
  const groups = [];
  let cur = null, lastWasAgent = false;
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.replace(/#.*/, '').trim();
    const m = line.match(/^([A-Za-z-]+)\s*:\s*(.*)$/);
    if (!m) continue;
    const key = m[1].toLowerCase(), val = m[2].trim();
    if (key === 'user-agent') {
      if (!lastWasAgent) { cur = { agents: [], rules: [] }; groups.push(cur); }
      cur.agents.push(val.toLowerCase());
      lastWasAgent = true;
    } else {
      lastWasAgent = false;
      if (cur && (key === 'allow' || key === 'disallow')) cur.rules.push({ allow: key === 'allow', path: val });
    }
  }
  return groups;
}

function ruleMatches(rulePath, target) {
  if (!rulePath) return false;
  const anchored = rulePath.endsWith('$');
  const body = anchored ? rulePath.slice(0, -1) : rulePath;
  const re = new RegExp('^' + body.split('*').map(p => p.replace(/[.+?^${}()|[\]\\]/g, '\\$&')).join('.*') + (anchored ? '$' : ''));
  return re.test(target);
}

function robotsAllows(groups, target) {
  // A group naming our token wins; otherwise the "*" group applies.
  let chosen = groups.filter(g => g.agents.some(a => a !== '*' && BOT_TOKEN.includes(a)));
  if (!chosen.length) chosen = groups.filter(g => g.agents.includes('*'));
  let best = null;
  for (const g of chosen) for (const r of g.rules) {
    if (!ruleMatches(r.path, target)) continue;
    const len = r.path.replace(/\$$/, '').length;
    if (!best || len > best.len || (len === best.len && r.allow)) best = { len, allow: r.allow };
  }
  return best ? best.allow : true;
}

async function checkRobots(url) {
  const u = new URL(url);
  const key = u.origin;
  if (!robotsCache.has(key)) {
    let entry;
    try {
      const res = await fetch(key + '/robots.txt', {
        headers: { 'user-agent': `${BOT_TOKEN}/1.0 (+https://github.com/lookin4jobs/open-jobs-data)` },
        redirect: 'follow', signal: AbortSignal.timeout(15000),
      });
      if (res.status >= 500) entry = { unavailable: `robots.txt HTTP ${res.status}` };
      // A 2xx that is not 200 (Jacobs answered 202 with an empty body on 10/25, a bot-check
      // response) is not a robots file, so it is treated as unreadable rather than as "no rules".
      else if (res.status < 300 && res.status !== 200) entry = { unavailable: `robots.txt HTTP ${res.status}` };
      else if (res.status >= 400) entry = { groups: [] };          // no robots.txt = no restrictions
      else entry = { groups: parseRobots(await res.text()) };
    } catch (err) {
      entry = { unavailable: `robots.txt ${err.name}: ${clip(err.message, 80)}` };
    }
    robotsCache.set(key, entry);
  }
  const entry = robotsCache.get(key);
  if (entry.unavailable) return { ok: false, outcome: 'robots_unavailable', evidence: entry.unavailable };
  if (!robotsAllows(entry.groups, u.pathname + u.search)) return { ok: false, outcome: 'robots_disallowed', evidence: `robots.txt disallows ${u.pathname}` };
  return { ok: true };
}

// ---- robots audit (added 10/25/2026) --------------------------------------
// Reads robots.txt for the hosts listed under "robotsAudit" in the targets file
// and records, for each listed path, what the file says to this script, to "*",
// to Anthropic's user-initiated fetcher (Claude-User), to its crawler
// (ClaudeBot) and to a mainstream crawler for comparison. That way a refusal
// can be read and understood (and re-checked over time) instead of guessed at.
// Only robots.txt itself is requested here; no other page on the host is loaded.
const AUDIT_AGENTS = [BOT_TOKEN, '*', 'Claude-User', 'ClaudeBot', 'anthropic-ai', 'Googlebot'];
const MAX_AUDIT_HOSTS = 25;

function robotsVerdict(groups, agent, target) {
  const a = agent.toLowerCase();
  let chosen = a === '*' ? [] : groups.filter(g => g.agents.some(x => x !== '*' && a.includes(x)));
  const named = chosen.length > 0;
  if (!named) chosen = groups.filter(g => g.agents.includes('*'));
  let best = null;
  for (const g of chosen) for (const r of g.rules) {
    if (!ruleMatches(r.path, target)) continue;
    const len = r.path.replace(/\$$/, '').length;
    if (!best || len > best.len || (len === best.len && r.allow)) best = { len, allow: r.allow, rule: `${r.allow ? 'Allow' : 'Disallow'}: ${r.path}` };
  }
  return { allowed: best ? best.allow : true, rule: best ? best.rule : null, group: named ? 'named' : chosen.length ? '*' : 'none' };
}

async function auditRobots(entry) {
  const host = String(entry.host || '').replace(/\/+$/, '');
  const out = { host, paths: entry.paths || ['/'], why: entry.why };
  try {
    const res = await fetch(host + '/robots.txt', {
      headers: { 'user-agent': `${BOT_TOKEN}/1.0 (+https://github.com/lookin4jobs/open-jobs-data)` },
      redirect: 'follow', signal: AbortSignal.timeout(15000),
    });
    out.status = res.status;
    out.finalUrl = res.url;
    if (res.status < 300 && res.status !== 200) out.unreadable = `HTTP ${res.status} is not a robots file (treated as unreadable)`;
    const text = res.status < 400 ? await res.text() : '';
    out.text = clip(text, 6000);
    const groups = res.status < 400 ? parseRobots(text) : [];
    out.verdicts = {};
    for (const p of out.paths) {
      out.verdicts[p] = {};
      for (const agent of AUDIT_AGENTS) out.verdicts[p][agent] = robotsVerdict(groups, agent, p);
    }
  } catch (err) {
    out.error = `${err.name}: ${clip(err.message, 100)}`;
  }
  return out;
}

// ---- page check -----------------------------------------------------------
function jobPostingFrom(ldBlocks) {
  for (const raw of ldBlocks) {
    let data;
    try { data = JSON.parse(raw); } catch { continue; }
    const items = [].concat(data, ...(Array.isArray(data) ? [] : [data['@graph'] || []]));
    for (const it of items.flat()) {
      if (it && /JobPosting/i.test([].concat(it['@type']).join(' '))) {
        return { title: clip(it.title, 120), datePosted: it.datePosted || null, validThrough: it.validThrough || null };
      }
    }
  }
  return null;
}

async function checkOne(browser, t) {
  const base = { id: t.id, company: t.company, title: t.title, url: t.url, checkedAt: new Date().toISOString(), ...(t.captureText ? { captureText: true } : {}) };
  let u;
  try { u = new URL(t.url); } catch { return { ...base, outcome: 'error', evidence: 'not a valid URL' }; }
  const allowHttp = process.env.LIVENESS_ALLOW_HTTP === '1' && ['localhost', '127.0.0.1'].includes(u.hostname); // local tests only
  if (u.protocol !== 'https:' && !allowHttp) return { ...base, outcome: 'error', evidence: 'only https URLs are checked' };

  const robots = await checkRobots(t.url);
  if (!robots.ok) return { ...base, outcome: robots.outcome, evidence: robots.evidence };

  const want = norm(t.title);
  let r = await loadPage(browser, t, want);
  // Reload once only for the site's own generic error page: never after a
  // challenge or a refusal status.
  const appError = rd => rd && APP_ERROR.test(rd.text.slice(0, 1000)) && !norm(rd.text).includes(want)
    && ![401, 403, 429].includes(rd.status) && !CHALLENGE_TEXT.some(re => re.test(rd.pageTitle) || re.test(rd.text.slice(0, 3000)));
  if (appError(r.read)) {
    const first = clip(r.read.text.match(APP_ERROR)[0], 80);
    await r.close();
    await sleep(APP_ERROR_RETRY_MS);
    r = await loadPage(browser, t, want);
    if (r.read) r.read.retried = `reloaded once after "${first}"`;
  }
  try {
    return r.read ? classify(base, u, want, r.read) : { ...base, ...r.failed };
  } finally {
    await r.close();
  }
}

async function loadPage(browser, t, want) {
  const ctx = await browser.newContext({ locale: 'en-US', viewport: { width: 1280, height: 900 } });
  const close = () => ctx.close().catch(() => {});
  try {
    const page = await ctx.newPage();
    let resp;
    try {
      resp = await page.goto(t.url, { waitUntil: 'domcontentloaded', timeout: NAV_TIMEOUT_MS });
    } catch (err) {
      return { close, failed: { outcome: 'error', evidence: clip(`${err.name}: ${err.message}`, 160) } };
    }
    const status = resp ? resp.status() : null;
    // Script-rendered boards (ADP, Eightfold, iCIMS frames) fill in after
    // load: poll every frame for the title or closed wording, up to the limit.
    const deadline = Date.now() + RENDER_WAIT_MS;
    for (;;) {
      const txt = await pageText(page);
      if ((want && norm(txt).includes(want)) || CLOSED_PATTERNS.some(re => re.test(txt)) || Date.now() > deadline) break;
      await sleep(500);
    }
    const finalUrl = page.url();
    const pageTitle = clip(await page.title(), 120);
    const text = await pageText(page);
    const html = await page.content();
    const ld = await page.$$eval('script[type="application/ld+json"]', els => els.map(e => e.textContent)).catch(() => []);
    const h1 = clip(await page.$$eval('h1', els => els.map(e => e.innerText).find(t => t && t.trim()) || '').catch(() => ''), 120);
    return { close, read: { status, finalUrl, pageTitle, text, html, ld, h1 } };
  } catch (err) {
    return { close, failed: { outcome: 'error', evidence: clip(`${err.name}: ${err.message}`, 160) } };
  }
}

// A heading that reads like a page or board name, not a job title.
const GENERIC_HEADING = /^(?:careers?|jobs?|job search|search jobs|open (?:roles|positions)|current openings|join us|page not found|not found|error|oops)\b/i;
// A site name or cookie banner is not a job title either. "Alkami Careers", "ICF Jobs" and the
// CrowdStrike cookie notice were saved as retitles, and then read live every night (12/21/2026).
const NOT_A_TITLE = /\bcookies?\b|\b(?:careers?|jobs|job listings|job openings)$/i;
const usableTitle = s => { const t = clip(s, 200); return t.length >= 6 && t.length < 120 && !GENERIC_HEADING.test(t) && !NOT_A_TITLE.test(t) && !ERROR_HEADING.test(t); };
const ERROR_HEADING = /page you (?:are|were) looking for|doesn.?t exist|does not exist|no longer|not found|something went wrong|unavailable|expired/i;

function classify(base, u, want, { status, finalUrl, pageTitle, text, html, ld, h1, retried }) {
  const jsonLd = jobPostingFrom(ld);
  const out = { ...base, finalUrl, httpStatus: status, pageTitle, jsonLd, ...(retried ? { retried } : {}) };
  // captureText targets keep the page text so the posting can be screened
  // when no other route can read it. It is the employer's page, as data.
  if (base.captureText) out.pageText = clip(text, CAPTURE_TEXT_CHARS);

  // A 404 or 410 is the site's own answer, even when the error page carries
  // a CAPTCHA script (Netflix's does), so it is read before challenge markers.
  if (status === 404 || status === 410) {
    return { ...out, outcome: 'gone', evidence: clip(`HTTP ${status} ${text.match(CLOSED_PATTERNS.find(r => r.test(text)) || /$^/)?.[0] || pageTitle}`) };
  }
  const challengedText = CHALLENGE_TEXT.some(r => r.test(pageTitle) || r.test(text.slice(0, 3000)));
  if (challengedText || [401, 403, 429].includes(status)) {
    return { ...out, outcome: 'blocked', evidence: clip(`HTTP ${status} ${pageTitle} ${text.slice(0, 120)}`) };
  }
  // Workday's maintenance page (static.community.workday.com or community.workday.com,
  // "Workday is currently unavailable") says nothing about the posting: the site was down
  // or turned the browser away. It read as redirected on 12/23 and 12/26 (12/26/2026).
  if (/(?:^|\.)community\.workday\.com$/i.test(new URL(finalUrl).host) && /maintenance/i.test(new URL(finalUrl).pathname)
      || /workday is currently unavailable/i.test(pageTitle)) {
    return { ...out, outcome: 'blocked', evidence: clip(`Workday maintenance page (${finalUrl})`) };
  }

  // The page's own visible text saying the posting is closed is read before
  // CAPTCHA script markers in the HTML (11/2026): Rippling's closed-job page
  // carries a reCAPTCHA script but shows "This job post is no longer
  // available", and was being recorded as blocked.
  const closed = CLOSED_PATTERNS.map(r => text.match(r)).find(Boolean);
  if (closed) return { ...out, outcome: 'closed_text', evidence: clip(closed[0]) };

  // A redirect to the job board with an error flag (Greenhouse ?error=true,
  // Workable ?not_found=true) means the posting itself is gone, even when the
  // board lists another req with the same title (11/2026).
  if (/[?&](?:error|not_found)=true\b/i.test(finalUrl) && new URL(finalUrl).pathname !== u.pathname) {
    return { ...out, outcome: 'redirected', evidence: clip(`landed on ${finalUrl}`) };
  }

  // A posting whose own JobPosting title is in the visible text has rendered, so
  // an apply form's CAPTCHA script is not a block (Ashby, JazzHR, 12/21/2026).
  const rendered = jsonLd && usableTitle(jsonLd.title) && norm(text).includes(norm(jsonLd.title));
  if (CHALLENGE_HTML.some(r => r.test(html)) && !norm(text).includes(want) && !rendered) {
    return { ...out, outcome: 'blocked', evidence: clip(`HTTP ${status} ${pageTitle} ${text.slice(0, 120)}`) };
  }

  // A bare date counts as open through the end of that day in US time zones (12/21/2026).
  if (jsonLd && jsonLd.validThrough && Date.parse(jsonLd.validThrough) + (/^\d{4}-\d{2}-\d{2}$/.test(jsonLd.validThrough) ? 36 * 3600000 : 0) < Date.now()) {
    return { ...out, outcome: 'closed_text', evidence: `JobPosting validThrough ${jsonLd.validThrough} is past` };
  }
  if (want && usableTitle(base.title) && norm(text).includes(want)) {
    return { ...out, outcome: 'live', evidence: `title "${clip(base.title, 80)}" shown on the page` };
  }
  const landedElsewhere = new URL(finalUrl).host !== u.host || new URL(finalUrl).pathname !== u.pathname;
  if (landedElsewhere) return { ...out, outcome: 'redirected', evidence: clip(`landed on ${finalUrl}`) };
  // Same URL, the page text did not render, but the page's own JobPosting data names this
  // posting's title (Workday pages for CrowdStrike R30482 on 12/25 and R29897 on 12/26).
  // Workday serves JobPosting data only for a posting that exists: its closed pages carry
  // none and say "doesn't exist", which is read above (12/26/2026).
  const ldTitle = jsonLd && usableTitle(jsonLd.title) ? norm(jsonLd.title) : '';
  if (want && usableTitle(base.title) && ldTitle && /(?:^|\.)myworkdayjobs\.com$/i.test(u.host)
      && (ldTitle === want || ldTitle.includes(want) || want.includes(ldTitle)) && !norm(text).length) {
    return { ...out, outcome: 'live', evidence: `JobPosting data on the posting's own URL names "${clip(jsonLd.title.replace(/&amp;/g, '&'), 80)}" (page text did not render)` };
  }
  // Same URL, no closed wording, a job title on the page that is not the one
  // on file: the employer retitled the posting (11/2026).
  const heading = ((jsonLd && jsonLd.title) || h1 || '').replace(/&amp;/g, '&');
  if (usableTitle(heading) && norm(heading) !== want && norm(text).includes(norm(heading))) {
    return { ...out, outcome: 'retitled', newTitle: heading, evidence: clip(`page title now "${heading}"`) };
  }
  return { ...out, outcome: 'unclear', evidence: clip(`title not found; page starts: ${text.slice(0, 120)}`) };
}

// ---- boards ---------------------------------------------------------------
// linkPattern (a regex source matched against each link's absolute URL) picks
// out job links; without one, a same-site link counts when its path mentions
// "job" and carries a posting id (5+ digits or 16+ hex characters), which
// keeps navigation links out. Links whose text is too short or too long to be
// a title are dropped.
// Walk a JSON response and map every id-like value of an object to that
// object's title (Title, JobTitle, PostingTitle or Name), for boards whose
// links have no text. Bounded so a huge response cannot run away.
function jsonTitles(node, map, depth = 0) {
  if (!node || typeof node !== 'object' || depth > 8 || map.size > 2000) return;
  if (Array.isArray(node)) { for (const x of node.slice(0, 500)) jsonTitles(x, map, depth + 1); return; }
  const tk = Object.keys(node).find(k => /^(title|jobtitle|postingtitle|name)$/i.test(k) && typeof node[k] === 'string' && node[k].trim().length >= 6);
  if (tk) {
    const t = node[tk].replace(/\s+/g, ' ').trim().slice(0, 160);
    for (const [k, v] of Object.entries(node)) {
      if ((typeof v === 'string' || typeof v === 'number') && /id$/i.test(k) && /^([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|[0-9]{5,})$/i.test(String(v))) map.set(String(v).toLowerCase(), t);
    }
  }
  for (const v of Object.values(node)) if (v && typeof v === 'object') jsonTitles(v, map, depth + 1);
}

async function scanBoard(browser, b) {
  const base = { id: b.id, company: b.company, url: b.url, checkedAt: new Date().toISOString() };
  let u;
  try { u = new URL(b.url); } catch { return { ...base, outcome: 'error', evidence: 'not a valid URL', jobs: [] }; }
  const allowHttp = process.env.LIVENESS_ALLOW_HTTP === '1' && ['localhost', '127.0.0.1'].includes(u.hostname);
  if (u.protocol !== 'https:' && !allowHttp) return { ...base, outcome: 'error', evidence: 'only https URLs are checked', jobs: [] };
  const robots = await checkRobots(b.url);
  if (!robots.ok) return { ...base, outcome: robots.outcome, evidence: robots.evidence, jobs: [] };
  // Some boards (IBM careers search) put a category label on the first line of
  // each job card, so titleLine names which line of the link text is the job
  // title (0 = first, the default) (12/27/2026).
  const titleLine = Number.isInteger(b.titleLine) && b.titleLine >= 0 && b.titleLine < 6 ? b.titleLine : 0;
  let pattern;
  try { pattern = b.linkPattern ? new RegExp(b.linkPattern, 'i') : null; } catch { return { ...base, outcome: 'error', evidence: 'bad linkPattern', jobs: [] }; }
  const ctx = await browser.newContext({ locale: 'en-US', viewport: { width: 1280, height: 900 } });
  try {
    const page = await ctx.newPage();
    // Some boards (UKG Pro, Archer) draw cards whose links carry no text. The
    // titles still arrive in the page's own JSON responses, so keep an id to
    // title map from them and use it for links that have no title (12/10/2026).
    const idTitles = new Map();
    page.on('response', async r => {
      try {
        if (!/json/i.test(r.headers()['content-type'] || '') || idTitles.size > 2000) return;
        jsonTitles(await r.json(), idTitles);
      } catch { /* not JSON or already gone */ }
    });
    let resp;
    try {
      resp = await page.goto(b.url, { waitUntil: 'domcontentloaded', timeout: NAV_TIMEOUT_MS });
    } catch (err) {
      return { ...base, outcome: 'error', evidence: clip(`${err.name}: ${err.message}`, 160), jobs: [] };
    }
    const status = resp ? resp.status() : null;
    let rejected = [];
    const collect = async () => {
      const links = [];
      for (const f of page.frames()) {
        try {
          // A job card's link often wraps the title plus location and dates, so
          // the title is the first non-empty line of the link's text.
          links.push(...await f.$$eval('a[href]', (as, titleLine) => as.map(a => {
            // Some boards (Oracle) put an empty link over the card: fall back to
            // the link's label, then to the text of the card around it.
            let raw = (a.innerText || a.textContent || '').trim() || a.getAttribute('aria-label') || a.getAttribute('title') || '';
            for (let el = a.parentElement, n = 0; !raw.trim() && el && n < 4; el = el.parentElement, n++) raw = el.innerText || '';
            const lines = raw.split(/\n/).map(t => t.replace(/\s+/g, ' ').trim()).filter(Boolean);
            const title = (lines[titleLine] || lines[0] || '');
            const all = raw.replace(/\s+/g, ' ').trim();
            return all !== title ? { title, url: a.href, text: all.slice(0, 200) } : { title, url: a.href };
          }), titleLine));
        } catch { /* skip */ }
      }
      const seen = new Set();
      rejected = [];
      return links.filter(l => {
        let lu;
        try { lu = new URL(l.url); } catch { return false; }
        const ok = pattern ? pattern.test(l.url) : (lu.host === u.host && /job/i.test(lu.pathname) && /[0-9]{5,}|[0-9a-f]{16,}/i.test(lu.pathname));
        if (!ok || seen.has(l.url)) return false;
        if (l.title.length < 6) {
          const id = (l.url.match(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|[0-9]{5,}/gi) || []).map(x => x.toLowerCase()).reverse().find(x => idTitles.has(x));
          if (id) { l.title = idTitles.get(id); l.titleFrom = 'page JSON'; }
        }
        if (l.title.length < 6 || l.title.length > 160) { if (rejected.length < 5) rejected.push(l); return false; }
        seen.add(l.url);
        return true;
      });
    };
    const deadline = Date.now() + RENDER_WAIT_MS;
    let jobs = [];
    for (;;) {
      jobs = await collect();
      if (jobs.length || Date.now() > deadline) break;
      await sleep(750);
    }
    const pageTitle = clip(await page.title(), 120);
    const text = await pageText(page);
    const out = { ...base, finalUrl: page.url(), httpStatus: status, pageTitle };
    if (CHALLENGE_TEXT.some(r => r.test(pageTitle) || r.test(text.slice(0, 3000))) || [401, 403, 429].includes(status)) {
      return { ...out, outcome: 'blocked', evidence: clip(`HTTP ${status} ${pageTitle} ${text.slice(0, 120)}`), jobs: [] };
    }
    if (!jobs.length) {
      const sample = await page.$$eval('a[href]', as => as.slice(0, 400).map(a => a.href)).catch(() => []);
      return { ...out, outcome: 'empty', evidence: clip(`no job links found; page starts: ${text.slice(0, 120)}`), jobs: [],
        sampleLinks: [...new Set(sample)].filter(h => /job|career|opening|position/i.test(h)).slice(0, 25),
        ...(rejected.length ? { untitledLinks: rejected, jsonTitlesSeen: idTitles.size } : {}) };
    }
    // evidence spells out the count so a reader of liveness.json never takes a
    // listed board (jobs array, no evidence line) for an empty one (11/06/2026).
    return { ...out, outcome: 'listed', evidence: `${jobs.length} job links listed (see "jobs")`, count: jobs.length, truncated: jobs.length > MAX_BOARD_LINKS || undefined, jobs: jobs.slice(0, MAX_BOARD_LINKS) };
  } finally {
    await ctx.close().catch(() => {});
  }
}


// Workday answers a throttled client with a 429 security check on some pages
// and its "The page you are looking for doesn't exist" page on others. On
// 12/28/2026 (UTC) the runner read CrowdStrike R29970 and R30482 that way
// while the cloud browser showed both live minutes later. So in a run where any
// Workday target was blocked (any tenant or shard), a Workday "doesn't exist"
// result is not closure evidence: it reads unclear (12/27/2026, widened after
// the independent retro the same night).
function throttledWorkdayGuard(results) {
  // Workday throttles the runner as one client (the 429 page shows the same
  // client IP on every tenant and shard), so any Workday block this run makes
  // every Workday "doesn't exist" untrustworthy, whatever host it was on.
  // Hosts come from the target url: a maintenance page or a redirect moves
  // finalUrl off myworkdayjobs.com (independent retro 12/27/2026).
  const host = r => { try { return new URL(r.url).host.toLowerCase(); } catch { return ''; } };
  const isWd = r => /(?:^|\.)myworkdayjobs\.com$/.test(host(r));
  const blocked = results.filter(r => r.outcome === 'blocked' && isWd(r)).map(host);
  if (!blocked.length) return;
  for (const r of results) {
    if (r.outcome === 'closed_text' && isWd(r) && /(?:doesn.?t|does not) exist/i.test(r.evidence || '')) {
      r.outcome = 'unclear';
      r.evidence = clip(`Workday "doesn't exist" in a run where Workday blocked the runner (${[...new Set(blocked)].join(', ')}), not closure evidence: ${r.evidence}`, 240);
      r.throttledHost = true;
      console.log(`guard        ${r.company || ''} ${r.id} | closed_text read as unclear (Workday throttled this run)`);
    }
  }
}

// ---- board value metrics (12/10/2026) ---------------------------------------
// data/board-stats.json keeps, per board, how often it lists jobs and how many
// postings it shows that it never showed before (short hashes of job URLs).
// Rules, all automatic and reversible, nothing is ever deleted:
//   REST a board after 7 runs in a row without a job list (empty, blocked or
//   error), or when it has been watched 30 days or more and showed no new
//   posting in the last 30 days. A resting board is checked once a week
//   instead of nightly, and wakes up the first time it shows a new posting.
//   ROTATE: when more boards are due than MAX_BOARDS, the ones checked longest
//   ago go first, so every board still gets its turn.
// Dropping a board for good stays a decision for Kevin in a chat, helped by
// the counts here (and by whether its finds ever made the Role Pipeline page).
import { createHash } from 'node:crypto';
const DAY = 86400000;
const REST_FAIL_STREAK = 7;
const REST_QUIET_DAYS = 30;
const REST_RECHECK_DAYS = 7;
const MAX_SEEN = 3000;
const urlHash = u => createHash('sha1').update(u).digest('hex').slice(0, 12);

async function readStats() {
  try { const s = JSON.parse(await readFile(STATS, 'utf8')); return s && s.boards ? s : { boards: {} }; } catch { return { boards: {} }; }
}

function pickBoards(all, stats, now) {
  const due = [], skipped = [];
  for (const b of all) {
    const st = stats.boards[b.id];
    const last = st && st.lastChecked ? Date.parse(st.lastChecked) : 0;
    if (st && st.resting && now - last < REST_RECHECK_DAYS * DAY) { skipped.push({ id: b.id, reason: `resting since ${st.restingSince}: ${st.restReason}` }); continue; }
    due.push({ b, last });
  }
  due.sort((x, y) => x.last - y.last);
  for (const x of due.slice(MAX_BOARDS)) skipped.push({ id: x.b.id, reason: `over the ${MAX_BOARDS}-board limit this run (rotates)` });
  // Keep the targets file's order for the boards that run.
  const run = new Set(due.slice(0, MAX_BOARDS).map(x => x.b.id));
  return { boards: all.filter(b => run.has(b.id)), skipped };
}

function updateStats(stats, b, r, now) {
  const day = new Date(now).toISOString().slice(0, 10);
  const st = stats.boards[b.id] || (stats.boards[b.id] = { company: b.company, firstChecked: day, runs: 0, listedRuns: 0, outcomes: {}, failStreak: 0, seen: [], history: [] });
  st.company = b.company;
  st.runs++;
  st.outcomes[r.outcome] = (st.outcomes[r.outcome] || 0) + 1;
  st.lastChecked = new Date(now).toISOString();
  let fresh = 0;
  if (r.outcome === 'listed') {
    st.listedRuns++;
    st.failStreak = 0;
    const seen = new Set(st.seen);
    const first = !st.baselineAt;
    for (const j of r.jobs || []) { const h = urlHash(j.url); if (!seen.has(h)) { seen.add(h); st.seen.push(h); fresh++; } }
    if (first) { st.baselineAt = day; fresh = 0; } // the first list is the baseline, not news
    if (fresh) st.lastNewAt = day;
    if (st.seen.length > MAX_SEEN) st.seen = st.seen.slice(-MAX_SEEN);
    st.lastCount = r.count || 0;
  } else {
    st.failStreak++;
  }
  st.history.push({ d: day, o: r.outcome, c: r.count || 0, n: fresh });
  if (st.history.length > 90) st.history = st.history.slice(-90);
  const since = now - REST_QUIET_DAYS * DAY;
  st.new30d = st.history.filter(h => Date.parse(h.d) >= since).reduce((a, h) => a + h.n, 0);
  const watchedDays = st.baselineAt ? (now - Date.parse(st.baselineAt)) / DAY : 0;
  const wasResting = !!st.resting;
  if (st.resting && fresh > 0) { st.resting = false; st.wokeOn = day; delete st.restReason; delete st.restingSince; }
  else if (!st.resting && st.failStreak >= REST_FAIL_STREAK) { st.resting = true; st.restingSince = day; st.restReason = `${st.failStreak} runs in a row without a job list`; }
  else if (!st.resting && watchedDays >= REST_QUIET_DAYS && st.new30d === 0) { st.resting = true; st.restingSince = day; st.restReason = `no new posting in ${REST_QUIET_DAYS} days`; }
  r.stats = { runs: st.runs, listedRuns: st.listedRuns, newThisRun: fresh, new30d: st.new30d, lastNewAt: st.lastNewAt || null, resting: !!st.resting, ...(st.resting && !wasResting ? { restedThisRun: st.restReason } : {}), ...(wasResting && !st.resting ? { wokeThisRun: true } : {}) };
}

// ---- main -----------------------------------------------------------------
async function main() {
  const started = new Date();
  const report = { generatedAt: started.toISOString(), runner: process.env.GITHUB_ACTIONS ? 'github-actions' : 'local', results: [], boards: [] };
  let targets = [], boards = [], audits = [];
  try {
    const file = JSON.parse(await readFile(TARGETS, 'utf8'));
    targets = (file.targets || []).filter(t => t && t.url);
    boards = (file.boards || []).filter(b => b && b.url);
    audits = (file.robotsAudit || []).filter(a => a && a.host).slice(0, MAX_AUDIT_HOSTS);
  } catch (err) {
    report.error = `could not read targets: ${clip(err.message, 120)}`;
  }
  const stats = await readStats();
  if (boards.length) {
    const pick = pickBoards(boards, stats, Date.now());
    boards = pick.boards;
    if (pick.skipped.length) report.boardsSkipped = pick.skipped;
  }
  if (targets.length > MAX_TARGETS) {
    report.skipped = targets.length - MAX_TARGETS;
    targets = targets.slice(0, MAX_TARGETS);
  }
  if (targets.length || boards.length) {
    let browser;
    try {
      const { chromium } = await import('playwright');
      browser = await chromium.launch({ executablePath: process.env.PW_EXECUTABLE || undefined });
      report.userAgent = await browser.newPage().then(async p => { const ua = await p.evaluate(() => navigator.userAgent); await p.close(); return ua; });
      for (const [i, t] of targets.entries()) {
        if (i) await sleep(PAUSE_MS);
        let r;
        try { r = await checkOne(browser, t); } catch (err) { r = { id: t.id, url: t.url, outcome: 'error', evidence: clip(err.message) }; }
        report.results.push(r);
        console.log(`${r.outcome.padEnd(18)} ${t.company || ''} | ${t.title || ''} | ${r.evidence || ''}`);
      }
      for (const b of boards) {
        await sleep(PAUSE_MS);
        let r;
        try { r = await scanBoard(browser, b); } catch (err) { r = { id: b.id, url: b.url, outcome: 'error', evidence: clip(err.message), jobs: [] }; }
        try { updateStats(stats, b, r, Date.now()); } catch (err) { r.statsError = clip(err.message, 120); }
        report.boards.push(r);
        console.log(`board ${r.outcome.padEnd(12)} ${b.company || ''} | ${r.count ?? 0} job links | ${r.stats ? `${r.stats.newThisRun} new, ${r.stats.new30d} in 30 days${r.stats.resting ? ', resting' : ''}` : ''} | ${r.evidence || ''}`);
      }
    } catch (err) {
      report.error = `browser failed: ${clip(err.message, 160)}`;
    } finally {
      if (browser) await browser.close().catch(() => {});
    }
    throttledWorkdayGuard(report.results);
  }
  if (audits.length) {
    report.robotsAudit = [];
    for (const a of audits) {
      const r = await auditRobots(a);
      report.robotsAudit.push(r);
      const deny = Object.entries(r.verdicts || {}).flatMap(([p, v]) => Object.entries(v).filter(([, x]) => !x.allowed).map(([ag]) => `${ag} ${p}`));
      console.log(`robots ${r.host} | HTTP ${r.status ?? '-'} | ${deny.length ? 'disallows: ' + deny.join(', ') : 'allows all listed'}${r.error ? ' | ' + r.error : ''}`);
      await sleep(1000);
    }
  }
  // Retitled postings: carry the page's new title into the targets file so
  // the next run reads them live. The old title is kept in "why".
  const retitled = report.results.filter(r => r.outcome === 'retitled' && r.newTitle);
  if (retitled.length && !report.error) {
    try {
      const file = JSON.parse(await readFile(TARGETS, 'utf8'));
      const day = started.toISOString().slice(0, 10);
      for (const r of retitled) {
        const t = (file.targets || []).find(x => x.id === r.id);
        if (!t || t.title === r.newTitle) continue;
        t.why = `${t.why || ''} | ${day}: retitled from "${t.title}" by the liveness check`.replace(/^ \| /, '');
        t.title = r.newTitle;
      }
      await writeFile(TARGETS, JSON.stringify(file, null, 2) + '\n');
      report.retitled = retitled.map(r => ({ id: r.id, from: r.title, to: r.newTitle }));
    } catch (err) {
      report.retitleError = clip(err.message, 160);
    }
  }
  if (report.boards.length && !report.error) {
    stats.updatedAt = new Date().toISOString();
    stats.rules = `rest after ${REST_FAIL_STREAK} runs without a job list or ${REST_QUIET_DAYS} days with no new posting, resting boards rechecked every ${REST_RECHECK_DAYS} days, at most ${MAX_BOARDS} boards a run (oldest checked first)`;
    try { await writeFile(STATS, JSON.stringify(stats, null, 1) + '\n'); } catch (err) { report.statsError = clip(err.message, 160); }
  }
  report.counts = report.results.reduce((c, r) => ({ ...c, [r.outcome]: (c[r.outcome] || 0) + 1 }), {});
  report.seconds = Math.round((Date.now() - started) / 1000);
  await writeFile(OUT, JSON.stringify(report, null, 2) + '\n');
  console.log(`liveness: ${report.results.length} checked ${JSON.stringify(report.counts)}${report.error ? ' | ' + report.error : ''}`);
}

main().catch(async err => {
  console.error('liveness failed:', err);
  try { await writeFile(OUT, JSON.stringify({ generatedAt: new Date().toISOString(), error: clip(err.message), results: [] }, null, 2) + '\n'); } catch {}
}).finally(() => process.exit(0));
