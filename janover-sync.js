// Janover Pro -> GHL sync (poller). Runs inside the same Railway service as the Lendtrack receiver.
// Logs in to Janover (Auth0 password grant), reads deals, lender activity and soft quotes,
// and mirrors them into GHL: contact (tags janover + jv-stage), notes on lender activity, optional opportunity.
// DRY RUN by default. Set JANOVER_WRITE=true to actually write to GHL.

const {
  JANOVER_TOKEN, // paste of localStorage.jpro_access_token from a logged-in Janover tab (lasts 7 days)
  JANOVER_EMAIL,
  JANOVER_PASSWORD,
  JANOVER_CLIENT_ID, // only needed for the (unused) password-grant path
  JANOVER_WRITE = "false",
  JANOVER_POLL_MINUTES = "30",
  JV_PIPELINE_ID, // optional override; otherwise the pipeline named "Janover Deals" is found automatically
  JV_STAGE_MAP = "{}", // optional override JSON {"Draft":"<id>","Sent":"<id>","Closed Won":"<id>","Closed Lost":"<id>"}
  GHL_TOKEN,
  GHL_LOCATION_ID,
  JV_TOKEN_KEY, // secret in the private paste-page link given to the client (never the admin key)
  JV_TOKEN_FILE = "/data/janover-token.txt", // needs a Railway volume mounted at /data to survive redeploys
} = process.env;
const fs = require("fs");

const AUTH0 = "https://iq3.us.auth0.com";
const JANOVER = "https://app.pro.janover.co";
const GHL = "https://services.leadconnectorhq.com";
const write = JANOVER_WRITE === "true";
const stageMap = JSON.parse(JV_STAGE_MAP);
const log = [];
const say = (m) => { const l = `[janover ${new Date().toISOString()}] ${m}`; console.log(l); log.unshift(l); log.length = Math.min(log.length, 200); };

let token = null, tokenExp = 0;
function tokenInfo(t) {
  try { const p = JSON.parse(Buffer.from(t.split(".")[1], "base64url").toString()); return { exp: p.exp * 1000 }; } catch { return null; }
}
// Token pasted via the private page is stored on disk; the env JANOVER_TOKEN is the fallback. Newest valid one wins.
let memToken = null;
function storedToken() {
  let t = memToken;
  try { const f = fs.readFileSync(JV_TOKEN_FILE, "utf8").trim(); if (f) t = f; } catch {}
  return t;
}
function activeToken() {
  const c = [storedToken(), JANOVER_TOKEN].filter(Boolean).map((t) => ({ t, i: tokenInfo(t) })).filter((x) => x.i);
  c.sort((a, b) => b.i.exp - a.i.exp);
  return c[0] || null;
}
async function login() {
  const at = activeToken();
  if (at) {
    if (at.i.exp < Date.now()) throw new Error("Janover token EXPIRED - open the private token page and paste a fresh one");
    if (at.i.exp - Date.now() < 36e5 * 24) say("WARNING: Janover token expires in under 24h - paste a fresh one");
    return at.t;
  }
  if (token && Date.now() < tokenExp - 3600e3) return token;
  const base = {
    username: JANOVER_EMAIL, password: JANOVER_PASSWORD, client_id: JANOVER_CLIENT_ID,
    audience: "https://go.janover.co", scope: "openid profile email offline_access",
  };
  let r = await fetch(`${AUTH0}/oauth/token`, {
    method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ grant_type: "password", ...base }),
  });
  if (!r.ok) {
    r = await fetch(`${AUTH0}/oauth/token`, {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ grant_type: "http://auth0.com/oauth/grant-type/password-realm", realm: "Username-Password-Authentication", ...base }),
    });
  }
  if (!r.ok) throw new Error(`Janover login failed: ${r.status} ${(await r.text()).slice(0, 200)}`);
  const j = await r.json();
  token = j.access_token;
  tokenExp = Date.now() + (j.expires_in || 604800) * 1000;
  return token;
}

async function jv(path) {
  const r = await fetch(JANOVER + path, { headers: { Authorization: `Bearer ${await login()}` } });
  if (r.status === 401) { token = null; }
  if (!r.ok) throw new Error(`Janover GET ${path} -> ${r.status}`);
  return r.json();
}

async function ghl(path, method = "GET", body) {
  const r = await fetch(GHL + path, {
    method,
    headers: { Authorization: `Bearer ${GHL_TOKEN}`, Version: "2021-07-28", "Content-Type": "application/json", Accept: "application/json" },
    body: body ? JSON.stringify(body) : undefined,
  });
  const text = await r.text();
  let json; try { json = JSON.parse(text); } catch { json = { raw: text }; }
  if (!r.ok) throw new Error(`GHL ${method} ${path} -> ${r.status} ${text.slice(0, 300)}`);
  return json;
}

async function allDeals() {
  const out = []; let page = 1, pages = 1;
  do {
    const j = await jv(`/api/deals?page=${page}&limit=20&dealType=cre`);
    out.push(...(j.deals || []));
    pages = (j.pagination && j.pagination.totalPages) || 1;
    page++;
  } while (page <= pages);
  return out;
}

function dealStage(d, dists) {
  // Mirrors Janover's board: Draft, Sent, Closed Won, Closed Lost (archived deals are skipped upstream).
  if (d.userStatus && /won/i.test(d.userStatus)) return "Closed Won";
  if (d.userStatus && /lost/i.test(d.userStatus)) return "Closed Lost";
  if (d.status === "draft") return "Draft";
  if (dists.length > 0 || (d.distributionInfo && d.distributionInfo.sentCount) > 0) return "Sent";
  return "Draft";
}

// Resolve the "Janover Deals" pipeline, its stages and the JV custom fields by name/key (cached).
let cfg = null;
async function pipelineCfg() {
  if (cfg) return cfg;
  const out = { pipelineId: JV_PIPELINE_ID || null, stages: { ...stageMap }, fields: {} };
  if (!out.pipelineId || !Object.keys(out.stages).length) {
    const j = await ghl(`/opportunities/pipelines?locationId=${GHL_LOCATION_ID}`);
    const p = (j.pipelines || []).find((x) => /^janover deals$/i.test(x.name));
    if (p) { out.pipelineId = out.pipelineId || p.id; for (const st of p.stages || []) out.stages[st.name] = out.stages[st.name] || st.id; }
  }
  try {
    const f = await ghl(`/locations/${GHL_LOCATION_ID}/customFields?model=opportunity`);
    for (const x of f.customFields || []) { const k = String(x.fieldKey || "").replace(/^opportunity\./, ""); if (/^jv_/.test(k)) out.fields[k] = x.id; }
  } catch (e) { say(`custom field lookup failed: ${e.message}`); }
  if (!out.pipelineId) say("Janover Deals pipeline not found - skipping opportunities");
  return (cfg = out);
}

const fmt$ = (n) => (typeof n === "number" ? "$" + n.toLocaleString("en-US") : "n/a");

async function existingNoteKeys(contactId) {
  const j = await ghl(`/contacts/${contactId}/notes`);
  return new Set(((j.notes || [])).map((n) => (String(n.body || "").match(/^\[JV:[^\]]+\]/) || [])[0]).filter(Boolean));
}

async function syncDeal(d) {
  const detail = await jv(`/api/deals/${d._id}`);
  const dists = ((await jv(`/api/deals/${d._id}/shortlist`)).distributions || []);
  const quotes = ((await jv(`/api/deals/${d._id}/soft-quotes`)).softQuotes || []);
  const c = detail.contact || {};
  const stage = dealStage(detail, dists);
  const tags = ["janover", `jv-stage: ${stage}`];
  const lenderName = (x) => (x.originator && x.originator.Name) || (x.lender && x.lender.Name) || "Lender";

  // Notes worth recording: one per lender feedback / rejection / soft quote, plus a deal summary.
  const notes = [];
  notes.push({
    key: `[JV:${d._id}:deal]`,
    text: `Janover deal "${detail.name}" - ${fmt$(detail.loanAmount)} ${detail.loanPurpose || ""} ${detail.propertyType || ""}. Sent to ${detail.distributionInfo ? detail.distributionInfo.sentCount : 0} lenders. Janover: ${JANOVER}/deal/${d._id}/dashboard`,
  });
  for (const x of dists) {
    if (x.status === "FeedbackReceived" || x.status === "Rejected") {
      notes.push({ key: `[JV:${d._id}:${x._id}:${x.status}]`, text: `${lenderName(x)}: ${x.status === "Rejected" ? "passed on the deal" : "sent feedback"} (Janover deal "${detail.name}")` });
    }
  }
  quotes.forEach((q, i) => notes.push({ key: `[JV:${d._id}:sq:${q._id || i}]`, text: `Soft quote received on "${detail.name}"` }));

  const summary = { deal: detail.name, stage, lenders: dists.length, notes: notes.length };
  if (!write) { say(`DRY RUN ${JSON.stringify(summary)}`); return summary; }
  // The "contact" on a Janover deal is the broker (same on every deal), so it can't identify the deal.
  // One GHL contact per Janover deal, found by a unique tag jv-deal-<id>.
  const dealTag = `jv-deal-${d._id}`;
  const found = await ghl("/contacts/search", "POST", {
    locationId: GHL_LOCATION_ID, pageLimit: 1,
    filters: [{ field: "tags", operator: "contains", value: [dealTag] }],
  });
  let contact = (found.contacts || [])[0];
  const allTags = [...tags, dealTag];
  if (contact) {
    await ghl(`/contacts/${contact.id}`, "PUT", { companyName: detail.name, tags: [...new Set([...(contact.tags || []).filter((t) => !/^jv-stage: /i.test(t)), ...allTags])] });
  } else {
    const cr = await ghl("/contacts/", "POST", { locationId: GHL_LOCATION_ID, firstName: "Janover", lastName: detail.name, companyName: detail.name, source: "Janover Pro", tags: allTags });
    contact = cr.contact;
  }
  const contactId = contact.id;
  const up = { contact: { tags: contact.tags || [] } };
  // Replace stale jv-stage tags
  const stale = (up.contact.tags || []).filter((t) => /^jv-stage: /i.test(t) && t.toLowerCase() !== `jv-stage: ${stage}`.toLowerCase());
  if (stale.length) await ghl(`/contacts/${contactId}/tags`, "DELETE", { tags: stale });

  const have = await existingNoteKeys(contactId);
  for (const n of notes) {
    if (!have.has(n.key)) await ghl(`/contacts/${contactId}/notes`, "POST", { body: `${n.key} ${n.text}` });
  }

  const pc = await pipelineCfg();
  if (pc.pipelineId && pc.stages[stage]) {
    const q = new URLSearchParams({ location_id: GHL_LOCATION_ID, contact_id: contactId, pipeline_id: pc.pipelineId });
    const opp = ((await ghl(`/opportunities/search?${q}`)).opportunities || [])[0];
    const cnt = (st) => String(dists.filter((x) => x.status === st).length);
    const vals = {
      jv_lenders_sent_to: String(dists.length),
      jv_lenders_viewed: String(dists.filter((x) => x.status === "OfferingViewed" || x.status === "FeedbackReceived" || x.status === "Rejected").length),
      jv_feedback_received: cnt("FeedbackReceived"),
      jv_lenders_passed: cnt("Rejected"),
      jv_soft_quotes: String(quotes.length),
    };
    const customFields = Object.entries(vals).filter(([k]) => pc.fields[k]).map(([k, v]) => ({ id: pc.fields[k], field_value: v }));
    const payload = { pipelineStageId: pc.stages[stage], monetaryValue: detail.loanAmount || 0, name: detail.name, customFields };
    if (opp) await ghl(`/opportunities/${opp.id}`, "PUT", payload);
    else await ghl("/opportunities/", "POST", { ...payload, locationId: GHL_LOCATION_ID, pipelineId: pc.pipelineId, contactId, status: "open" });
  }
  say(`synced ${JSON.stringify(summary)}`);
  return summary;
}

let running = false;
async function run() {
  if (running) return;
  running = true;
  try {
    const deals = (await allDeals()).filter((d) => d.status !== "archived");
    say(`pulled ${deals.length} deals (${write ? "LIVE" : "dry run"})`);
    for (const d of deals) {
      try { await syncDeal(d); } catch (e) { say(`ERROR deal ${d._id}: ${e.message}`); }
    }
  } catch (e) { say(`ERROR run: ${e.message}`); }
  finally { running = false; }
}

function start(app, adminKey) {
  if (!JANOVER_TOKEN && !JV_TOKEN_KEY && !activeToken() && (!JANOVER_EMAIL || !JANOVER_PASSWORD || !JANOVER_CLIENT_ID)) { console.log("janover sync disabled (set JANOVER_TOKEN or JV_TOKEN_KEY)"); return; }
  setTimeout(run, 15000);
  setInterval(run, Math.max(5, Number(JANOVER_POLL_MINUTES)) * 60e3);
  app.get("/admin/janover", (req, res) => { if (!adminKey || req.query.key !== adminKey) return res.sendStatus(404); const a = activeToken(); res.json({ write, tokenExpiresInHours: a ? Math.round((a.i.exp - Date.now()) / 36e5) : null, log }); });
  app.post("/admin/janover/run", (req, res) => { if (!adminKey || req.query.key !== adminKey) return res.sendStatus(404); run(); res.json({ started: true }); });

  // Private page for the client to paste a fresh Janover token (weekly). No Railway access needed.
  const esc = (x) => String(x).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
  const render = (msg, ok) => {
    const a = activeToken();
    const left = a ? (a.i.exp - Date.now()) / 864e5 : null;
    const status = !a ? "No token on file" : left <= 0 ? "Token EXPIRED - syncing is paused" : `Token valid for about ${left.toFixed(1)} more days`;
    return `<!doctype html><meta name=viewport content="width=device-width,initial-scale=1"><title>Janover sync</title>
<body style="font:16px system-ui;max-width:560px;margin:40px auto;padding:0 16px;color:#111">
<h2>Janover to GHL sync</h2><p><b>${esc(status)}</b></p>${msg ? `<p style="padding:10px;border-radius:6px;background:${ok ? "#e6f7ec" : "#fdecea"}">${esc(msg)}</p>` : ""}
<ol><li>Log in to Janover Pro (app.pro.janover.co) in Chrome.</li><li>Press Cmd+Option+J (Mac) or Ctrl+Shift+J (Windows) to open the Console.</li>
<li>Type <code>copy(localStorage.jpro_access_token)</code> and press Enter.</li><li>Paste below with Cmd+V / Ctrl+V and click Save.</li></ol>
<form method=post><textarea name=token rows=5 style="width:100%" placeholder="Paste the token here" required></textarea><br><br>
<button style="padding:10px 18px;font-size:16px">Save</button></form></body>`;
  };
  const authed = (req) => JV_TOKEN_KEY && req.query.key === JV_TOKEN_KEY;
  app.get("/janover-token", (req, res) => { if (!authed(req)) return res.sendStatus(404); res.send(render()); });
  app.post("/janover-token", async (req, res) => {
    if (!authed(req)) return res.sendStatus(404);
    const t = String((req.body && req.body.token) || "").trim().replace(/^Bearer\s+/i, "").replace(/^["']|["']$/g, "");
    const i = tokenInfo(t);
    if (!i || i.exp < Date.now()) return res.status(400).send(render("That doesn't look like a valid, unexpired token. Copy it again and retry.", false));
    try {
      const r = await fetch(JANOVER + "/api/deals?page=1&limit=1&dealType=cre", { headers: { Authorization: `Bearer ${t}` } });
      if (!r.ok) return res.status(400).send(render(`Janover rejected that token (${r.status}). Log in again and copy a fresh one.`, false));
    } catch { return res.status(502).send(render("Couldn't reach Janover to verify the token. Try again in a minute.", false)); }
    memToken = t;
    let saved = true;
    try { fs.mkdirSync(require("path").dirname(JV_TOKEN_FILE), { recursive: true }); fs.writeFileSync(JV_TOKEN_FILE, t, { mode: 0o600 }); } catch (e) { saved = false; say(`token file not writable: ${e.message}`); }
    say(`new Janover token saved via private page (valid ${((i.exp - Date.now()) / 864e5).toFixed(1)} days${saved ? "" : ", memory only"})`);
    run();
    res.send(render(saved ? "Saved. The sync is running with the new token." : "Saved for now, but it may need re-saving after the next restart.", true));
  });
  console.log(`janover sync enabled (${write ? "LIVE" : "dry run"}, every ${JANOVER_POLL_MINUTES} min)`);
}

module.exports = { start };
