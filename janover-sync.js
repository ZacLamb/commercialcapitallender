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
const JV_LINK = process.env.JV_LINK === "true"; // false = preview only: log which borrower each deal would link to, change nothing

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


// ---- Borrower linking: Janover form responses carry the dealId of the deal they became ----
const STATE_FILE = (process.env.JV_STATE_FILE || "/data/jv-state.json");
let state = {};
try { state = JSON.parse(fs.readFileSync(STATE_FILE, "utf8")); } catch {}
function saveState() { try { fs.mkdirSync(require("path").dirname(STATE_FILE), { recursive: true }); fs.writeFileSync(STATE_FILE, JSON.stringify(state)); } catch {} }

let respByDeal = {}, looseResponses = [];
async function loadResponses() {
  respByDeal = {}; looseResponses = [];
  let forms = [];
  for (let p = 1; p < 20; p++) {
    const f = await jv(`/api/forms?page=${p}&limit=50`);
    forms = forms.concat(f.forms || []);
    if (!(f.forms || []).length || forms.length >= ((f.pagination && f.pagination.total) || 0)) break;
  }
  for (const fm of forms) {
    for (let p = 1; p < 20; p++) {
      const r = await jv(`/api/forms/${fm._id}/responses?page=${p}&limit=50`);
      const list = r.responses || [];
      for (const x of list) { x._form = fm.title; if (x.dealId) respByDeal[x.dealId] = x; else looseResponses.push(x); }
      if (list.length < 50) break;
    }
  }
  say(`forms: ${forms.length}, responses linked to a deal: ${Object.keys(respByDeal).length}, without a deal: ${looseResponses.length}`);
}
function borrower(resp) {
  const d = (resp && resp.data) || {};
  const full = String(d.full_name || d.name || "").trim().replace(/\s+/g, " ");
  const [firstName, ...rest] = full.split(" ");
  const email = String(d.email || "").trim().toLowerCase();
  const phone = String(d.phone || "").trim();
  return { full, firstName: firstName || "", lastName: rest.join(" "), email, phone };
}
const normName = (x) => String(x || "").toLowerCase().replace(/[^a-z0-9 ]/g, " ").replace(/\s+/g, " ").trim();
const STOP = new Set(["the", "and", "of", "llc", "inc", "corp", "corporation", "home", "bridge", "refinance", "loan", "financing", "project", "acquisition", "construction", "working", "capital", "equipment", "development", "other"]);
// Deals with no form response: look for an existing GHL contact whose company/name matches the deal name (e.g. a Lendtrack lead).
async function matchExistingContact(dealName) {
  const toks = normName(dealName).split(" ").filter((t) => t.length > 2 && !STOP.has(t) && !/^\d/.test(t)).slice(0, 2);
  if (toks.length < 2) return null;
  const j = await ghl(`/contacts/?locationId=${GHL_LOCATION_ID}&query=${encodeURIComponent(toks.join(" "))}&limit=10`);
  const hit = (j.contacts || []).filter((c) => !(c.tags || []).some((t) => /^jv-deal-/.test(t))).find((c) => toks.every((t) => normName(`${c.companyName || ""} ${c.contactName || ""}`).includes(t)));
  return hit || null;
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

  const resp = respByDeal[d._id];
  const bw = resp ? borrower(resp) : null;
  let plan = "placeholder contact (no form response linked in Janover)";
  let match = null;
  if (bw && (bw.email || bw.phone)) plan = `form submitter ${bw.firstName} ${bw.lastName}`.trim();
  else if (!resp) { try { match = await matchExistingContact(detail.name); } catch {} if (match) plan = `existing GHL contact ${match.contactName || match.companyName}`; }
  const summary = { deal: detail.name, stage, lenders: dists.length, notes: notes.length, link: plan };
  if (!write) { say(`DRY RUN ${JSON.stringify(summary)}`); return summary; }
  const dealTag = `jv-deal-${d._id}`;
  const found = await ghl("/contacts/search", "POST", { locationId: GHL_LOCATION_ID, pageLimit: 1, filters: [{ field: "tags", operator: "contains", value: [dealTag] }] });
  let contact = (state[d._id] && state[d._id].contactId && { id: state[d._id].contactId, tags: [] }) || (found.contacts || [])[0];
  if (contact && contact.id && !contact.firstName) { try { contact = (await ghl(`/contacts/${contact.id}`)).contact || contact; } catch {} }
  const allTags = [...tags, dealTag];
  const mergeTags = (c) => [...new Set([...(c.tags || []).filter((t) => !/^jv-stage: /i.test(t)), ...allTags])];
  if (JV_LINK && bw && (bw.email || bw.phone)) {
    const fields = { firstName: bw.firstName, lastName: bw.lastName, email: bw.email || undefined, phone: bw.phone || undefined };
    if (contact && /^janover$/i.test(String(contact.firstName || ""))) {
      // Our placeholder: turn it into the borrower in place, so its opportunity follows.
      try { await ghl(`/contacts/${contact.id}`, "PUT", { ...fields, tags: mergeTags(contact) }); }
      catch (e) {
        // Borrower already exists in GHL (matched by email/phone): move the deal onto them and retire the placeholder.
        const old = contact;
        const up = await ghl("/contacts/upsert", "POST", { locationId: GHL_LOCATION_ID, ...fields, source: "Janover Form", tags: allTags });
        const real = up.contact;
        if (!real || !real.id || real.id === old.id) throw e;
        try {
          const pc0 = await pipelineCfg();
          const q = new URLSearchParams({ location_id: GHL_LOCATION_ID, contact_id: old.id, pipeline_id: pc0.pipelineId });
          const oo = ((await ghl(`/opportunities/search?${q}`)).opportunities || []).filter((o) => o.name === detail.name);
          for (const o of oo) await ghl(`/opportunities/${o.id}`, "DELETE");
        } catch (e2) { say(`could not remove placeholder opportunity for ${detail.name}: ${e2.message.slice(0, 80)}`); }
        try { await ghl(`/contacts/${old.id}/tags`, "DELETE", { tags: [dealTag] }); } catch {}
        contact = real;
        state[d._id] = { contactId: real.id }; saveState();
        say(`moved "${detail.name}" from placeholder to existing contact ${bw.full}`);
      }
    } else if (!contact) {
      const up = await ghl("/contacts/upsert", "POST", { locationId: GHL_LOCATION_ID, ...fields, source: "Janover Form", tags: allTags });
      contact = up.contact;
    }
  } else if (JV_LINK && match && !contact) {
    await ghl(`/contacts/${match.id}`, "PUT", { tags: [...new Set([...(match.tags || []), "janover", dealTag])] });
    contact = { ...match, tags: [...(match.tags || []), "janover", dealTag] };
  }
  if (contact) {
    await ghl(`/contacts/${contact.id}`, "PUT", { tags: mergeTags(contact) });
  } else {
    const cr = await ghl("/contacts/", "POST", { locationId: GHL_LOCATION_ID, firstName: "Janover", lastName: detail.name, companyName: detail.name, source: "Janover Pro", tags: allTags });
    contact = cr.contact;
  }
  const contactId = contact.id;
  state[d._id] = { ...(state[d._id] || {}), contactId }; saveState();
  const stale = (contact.tags || []).filter((t) => /^jv-stage: /i.test(t) && t.toLowerCase() !== `jv-stage: ${stage}`.toLowerCase());
  if (stale.length) await ghl(`/contacts/${contactId}/tags`, "DELETE", { tags: stale });

  // Deal details from the form go in as a note on the borrower
  if (resp && resp.data) notes.push({ key: `[JV:${d._id}:form]`, text: `Form submission "${resp._form || ""}": loan amount ${resp.data.loan_amount || "n/a"}; purpose ${resp.data.loan_purpose || "n/a"}${resp.data.loan_needs ? "; needs " + resp.data.loan_needs : ""}${resp.data.deal_highlights ? "; highlights " + resp.data.deal_highlights : ""}` });

  const have = await existingNoteKeys(contactId);
  for (const n of notes) {
    if (!have.has(n.key)) await ghl(`/contacts/${contactId}/notes`, "POST", { body: `${n.key} ${n.text}` });
  }

  const pc = await pipelineCfg();
  if (pc.pipelineId && pc.stages[stage]) {
    const q = new URLSearchParams({ location_id: GHL_LOCATION_ID, contact_id: contactId, pipeline_id: pc.pipelineId });
    const opps = (await ghl(`/opportunities/search?${q}`)).opportunities || [];
    const opp = opps.find((o) => o.name === detail.name) || (opps.length === 1 && !state[d._id].oppSeen ? opps[0] : null);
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
    state[d._id].oppSeen = true; saveState();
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
    say(`pulled ${deals.length} deals (${write ? "LIVE" : "dry run"}, linking ${JV_LINK ? "ON" : "preview only"})`);
    try { await loadResponses(); } catch (e) { say(`could not load form responses: ${e.message}`); }
    for (const d of deals) {
      try { await syncDeal(d); } catch (e) { say(`ERROR deal ${d._id}: ${e.message}`); }
    }
    for (const r of looseResponses) {
      const bw = borrower(r);
      if (!bw.email && !bw.phone) continue;
      if (!(write && JV_LINK)) { say(`PREVIEW form lead without a deal: ${bw.full || "(no name)"} (${r._form || ""})`); continue; }
      try {
        const up = await ghl("/contacts/upsert", "POST", { locationId: GHL_LOCATION_ID, firstName: bw.firstName, lastName: bw.lastName, email: bw.email || undefined, phone: bw.phone || undefined, source: "Janover Form", tags: ["janover", "jv-form-lead"] });
        const cid = up.contact && up.contact.id;
        if (cid) {
          const key = `[JV:resp:${r._id}]`;
          if (!(await existingNoteKeys(cid)).has(key)) await ghl(`/contacts/${cid}/notes`, "POST", { body: `${key} Janover form "${r._form || ""}" submitted ${String(r.submittedAt || "").slice(0, 10)}: loan amount ${(r.data && r.data.loan_amount) || "n/a"}; purpose ${(r.data && r.data.loan_purpose) || "n/a"}` });
        }
      } catch (e) { say(`ERROR form lead ${r._id}: ${e.message.slice(0, 120)}`); }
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
    const state = !a || left <= 0 ? "bad" : left < 1 ? "warn" : "ok";
    const label = !a ? "No token on file" : left <= 0 ? "Token expired - syncing is paused" : left < 1 ? "Expires in under a day - refresh now" : `Token valid for ${left.toFixed(1)} more days`;
    const pct = a ? Math.max(0, Math.min(100, (left / 7) * 100)) : 0;
    const col = { ok: "#00E5B0", warn: "#FFB84D", bad: "#FF6B6B" }[state];
    return `<!doctype html><html lang=en><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1"><title>Fundara | Janover sync</title>
<style>
*{box-sizing:border-box}body{margin:0;min-height:100vh;font:16px/1.55 -apple-system,BlinkMacSystemFont,"Segoe UI",Inter,Roboto,sans-serif;color:#E6F0FF;background:radial-gradient(900px 500px at 15% -10%,rgba(58,160,255,.22),transparent 60%),radial-gradient(700px 420px at 100% 0,rgba(0,229,176,.14),transparent 55%),#0B0F1A}
.wrap{max-width:620px;margin:0 auto;padding:40px 20px 60px}.brand{display:flex;align-items:center;gap:10px;margin-bottom:28px;font-weight:700;letter-spacing:.3px;font-size:20px}
.dot{width:12px;height:12px;border-radius:4px;background:linear-gradient(135deg,#3AA0FF,#00E5B0);box-shadow:0 0 18px rgba(58,160,255,.7)}.brand small{color:#7F93B2;font-weight:500;margin-left:auto;font-size:13px}
.card{background:rgba(18,26,44,.82);border:1px solid rgba(120,160,220,.18);border-radius:16px;padding:26px;box-shadow:0 20px 60px rgba(0,0,0,.45);backdrop-filter:blur(6px)}
h1{font-size:26px;margin:0 0 4px;line-height:1.2}.sub{color:#9FB3D1;margin:0 0 22px}
.status{border:1px solid rgba(120,160,220,.18);border-radius:12px;padding:14px 16px;margin-bottom:22px;background:rgba(11,15,26,.6)}
.pill{display:flex;align-items:center;gap:10px;font-weight:600;color:${col}}.pill i{width:9px;height:9px;border-radius:50%;background:${col};box-shadow:0 0 12px ${col}}
.bar{height:6px;border-radius:6px;background:rgba(120,160,220,.15);margin-top:12px;overflow:hidden}.bar b{display:block;height:100%;width:${pct}%;background:linear-gradient(90deg,#3AA0FF,${col});border-radius:6px}
.msg{padding:12px 14px;border-radius:10px;margin-bottom:20px;font-weight:500;border:1px solid ${ok ? "rgba(0,229,176,.4)" : "rgba(255,107,107,.45)"};background:${ok ? "rgba(0,229,176,.1)" : "rgba(255,107,107,.1)"}}
ol{list-style:none;counter-reset:s;padding:0;margin:0 0 22px}li{counter-increment:s;position:relative;padding:4px 0 14px 44px;color:#C9D8F0}
li:before{content:counter(s);position:absolute;left:0;top:0;width:30px;height:30px;border-radius:9px;background:rgba(58,160,255,.16);border:1px solid rgba(58,160,255,.5);color:#3AA0FF;font-weight:700;display:flex;align-items:center;justify-content:center}
code{display:inline-block;background:#070A12;border:1px solid rgba(120,160,220,.25);color:#00E5B0;padding:6px 10px;border-radius:8px;font:14px ui-monospace,Menlo,Consolas,monospace;word-break:break-all}
.cp{margin-left:6px;background:none;border:1px solid rgba(120,160,220,.35);color:#9FB3D1;border-radius:8px;padding:5px 10px;cursor:pointer;font-size:13px}.cp:hover{color:#E6F0FF;border-color:#3AA0FF}
textarea{width:100%;background:#070A12;color:#E6F0FF;border:1px solid rgba(120,160,220,.3);border-radius:12px;padding:12px;font:13px ui-monospace,Menlo,Consolas,monospace;resize:vertical}textarea:focus{outline:none;border-color:#3AA0FF;box-shadow:0 0 0 3px rgba(58,160,255,.2)}
.go{margin-top:14px;width:100%;border:0;border-radius:12px;padding:14px;font-size:16px;font-weight:700;color:#06121F;cursor:pointer;background:linear-gradient(135deg,#3AA0FF,#00E5B0);box-shadow:0 10px 30px rgba(58,160,255,.35)}.go:hover{filter:brightness(1.08)}
.foot{text-align:center;color:#6B7F9E;font-size:13px;margin-top:22px}
</style><body><div class=wrap>
<div class=brand><span class=dot></span>Fundara<small>Secure sync access</small></div>
<div class=card><h1>Janover &rarr; GoHighLevel sync</h1><p class=sub>Paste a fresh Janover access code once a week to keep your deals syncing.</p>
<div class=status><div class=pill><i></i>${esc(label)}</div><div class=bar><b></b></div></div>
${msg ? `<div class=msg>${esc(msg)}</div>` : ""}
<ol><li>Log in to <b>Janover Pro</b> (app.pro.janover.co) in Chrome.</li>
<li>Open the Console: <b>Cmd+Option+J</b> on Mac, <b>Ctrl+Shift+J</b> on Windows.</li>
<li>Run this command: <code id=c>copy(localStorage.jpro_access_token)</code><button type=button class=cp onclick="navigator.clipboard.writeText(document.getElementById('c').textContent);this.textContent='Copied'">Copy</button></li>
<li>Paste the result below and click Save.</li></ol>
<form method=post><textarea name=token rows=4 placeholder="Paste the access code here" required></textarea><button class=go>Save and sync now</button></form></div>
<p class=foot>We never see or store your Janover password. &middot; Powered by Fundara</p></div></body></html>`;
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
