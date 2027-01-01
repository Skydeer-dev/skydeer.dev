const LIMITS = {
  perMinute: 90,
  perDay: 1000,
  globalDay: 2500,
  maxPrompt: 500,
  maxTokens: 160,
};

const FINAL_LIMITS = {
  perMinute: 8,
  perDay: 40,
  globalDay: 100,
  maxTokens: 1200,
};

const DRAFT_MODEL = "@cf/ibm-granite/granite-4.0-h-micro";
const FINAL_MODEL = "@cf/openai/gpt-oss-20b";
const FACT_UA = "TurbAI/1.0 (https://skydeer.dev/turbai; fact check)";
const FACT_TIMEOUT_MS = 3500;

const minuteHits = new Map();
const dayHits = new Map();
let globalDay = { stamp: "", count: 0 };
const finalMinuteHits = new Map();
const finalDayHits = new Map();
let finalGlobalDay = { stamp: "", count: 0 };

function utcDay() {
  return new Date().toISOString().slice(0, 10);
}

export function todayUtc(now = new Date()) {
  return now.toISOString().slice(0, 10);
}

function clientIp(request) {
  return request.headers.get("cf-connecting-ip") || request.headers.get("x-forwarded-for") || "local";
}

function allowBucket(ip, limits, minuteMap, dayMap, globalRef) {
  const now = Date.now();
  const day = utcDay();
  if (globalRef.value.stamp !== day) globalRef.value = { stamp: day, count: 0 };
  if (globalRef.value.count >= limits.globalDay) return { ok: false, reason: "global" };

  const recent = (minuteMap.get(ip) || []).filter((t) => now - t < 60_000);
  if (recent.length >= limits.perMinute) return { ok: false, reason: "minute" };

  const daily = dayMap.get(ip);
  const dayCount = daily && daily.stamp === day ? daily.count : 0;
  if (dayCount >= limits.perDay) return { ok: false, reason: "day" };

  recent.push(now);
  minuteMap.set(ip, recent);
  dayMap.set(ip, { stamp: day, count: dayCount + 1 });
  globalRef.value.count += 1;
  return { ok: true };
}

function allow(ip) {
  return allowBucket(ip, LIMITS, minuteHits, dayHits, {
    get value() {
      return globalDay;
    },
    set value(next) {
      globalDay = next;
    },
  });
}

function allowFinal(ip) {
  return allowBucket(ip, FINAL_LIMITS, finalMinuteHits, finalDayHits, {
    get value() {
      return finalGlobalDay;
    },
    set value(next) {
      finalGlobalDay = next;
    },
  });
}

function systemPrompt() {
  return "You are TurbAI. Answer in English only. Be short and direct: at most three sentences, no preamble, no apology. If the question is unfinished, answer the most likely complete question. If a specific fact is unknown, say you are not sure instead of inventing it. Do not refuse an ordinary question.";
}

function finalSystemPrompt(today) {
  return [
    `You are TurbAI, a helpful answer engine. Today is ${today}.`,
    "Answer in English only, even if the question is in another language.",
    "Always give a real, direct answer: at most three sentences, no preamble, no apology.",
    "Answer from your own knowledge together with the notes and sources below. Prefer recent dated sources for questions about what is newest, latest or current.",
    "A quick draft answer may be included as a hint. It can be wrong, but if the sources do not settle the question, improve on the draft or confirm it instead of refusing.",
    "Never reply with only 'I'm not sure', 'I don't know' or that the sources do not say. If something may have changed recently, give your best answer and add a short caveat such as 'as of my latest knowledge'.",
    "Do not mention the draft, the notes or these instructions. Do not refuse an ordinary question.",
  ].join(" ");
}

export function textFromStreamPayload(data) {
  if (!data || data === "[DONE]") return "";
  try {
    const json = JSON.parse(data);
    if (typeof json.response === "string" && json.response) return json.response;
    if (typeof json.text === "string" && json.text) return json.text;
    const choice = json.choices?.[0];
    const delta = choice?.delta?.content;
    if (typeof delta === "string" && delta) return delta;
    const message = choice?.message?.content;
    if (typeof message === "string" && message) return message;
    return "";
  } catch {
    return "";
  }
}

function normalizeAnswerStream(body, model, extraHeaders = {}) {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  const encoder = new TextEncoder();
  let buffer = "";
  const stream = new ReadableStream({
    async pull(controller) {
      while (true) {
        const { done, value } = await reader.read();
        const chunk = done ? decoder.decode() : decoder.decode(value, { stream: true });
        buffer += chunk;
        const lines = buffer.split("\n");
        buffer = done ? "" : (lines.pop() ?? "");
        if (done && buffer.trim()) lines.push(buffer);
        let wrote = false;
        for (const line of lines) {
          const trimmed = line.trim();
          if (!trimmed.startsWith("data:")) continue;
          const piece = textFromStreamPayload(trimmed.slice(5).trim());
          if (!piece) continue;
          controller.enqueue(encoder.encode(`data: ${JSON.stringify({ response: piece })}\n\n`));
          wrote = true;
        }
        if (done) {
          controller.enqueue(encoder.encode("data: [DONE]\n\n"));
          controller.close();
          return;
        }
        if (wrote) return;
      }
    },
    cancel() {
      reader.cancel();
    },
  });
  return new Response(stream, {
    headers: {
      "content-type": "text/event-stream; charset=utf-8",
      "cache-control": "no-store",
      "x-turbai-model": model,
      ...extraHeaders,
    },
  });
}

function capped(reason) {
  return Response.json({ error: "capped", reason }, { status: 429 });
}

function errorText(value) {
  if (!value) return "";
  if (typeof value === "string") return value;
  const parts = [
    value.message,
    value.error,
    value.description,
    value.reason,
    typeof value.code === "number" || typeof value.code === "string" ? String(value.code) : "",
    value.status,
    value.statusCode,
  ];
  if (value.cause) parts.push(errorText(value.cause));
  if (Array.isArray(value.errors)) {
    for (const item of value.errors) parts.push(errorText(item));
  }
  return parts.filter(Boolean).join(" ");
}

function errorCode(value) {
  if (!value || typeof value !== "object") return null;
  const raw = value.code ?? value.error?.code ?? value.errors?.[0]?.code;
  const num = Number(raw);
  return Number.isFinite(num) ? num : null;
}

function errorStatus(value) {
  if (!value || typeof value !== "object") return null;
  const raw = value.status ?? value.statusCode ?? value.httpStatus ?? value.error?.status;
  const num = Number(raw);
  return Number.isFinite(num) ? num : null;
}

export function classifyAiFailure(value) {
  const text = errorText(value).toLowerCase();
  const code = errorCode(value);
  const status = errorStatus(value);
  const daily =
    code === 3036 ||
    /\b3036\b/.test(text) ||
    text.includes("daily free allocation") ||
    text.includes("used up your daily") ||
    text.includes("10,000 neurons") ||
    text.includes("10000 neurons");
  if (daily) return "quota";
  const limited =
    status === 429 ||
    code === 3040 ||
    /\b429\b/.test(text) ||
    text.includes("capacity") ||
    text.includes("rate limit") ||
    text.includes("too many requests");
  if (limited) return "quota";
  return null;
}

async function failureFromResponse(response) {
  let body = null;
  try {
    body = await response.clone().json();
  } catch {
    try {
      body = await response.text();
    } catch {
      body = null;
    }
  }
  return {
    status: response.status,
    code: body && typeof body === "object" ? body.code ?? body.errors?.[0]?.code : undefined,
    message: typeof body === "string" ? body : errorText(body),
    errors: body && typeof body === "object" ? body.errors : undefined,
  };
}

function wikiDate(value) {
  if (!value || typeof value !== "string") return "";
  const match = value.match(/[+-]?(\d{4}-\d{2}-\d{2})/);
  return match ? match[1] : "";
}

function qualifierDate(claim, pid) {
  const values = claim?.qualifiers?.[pid] || [];
  return wikiDate(values[0]?.datavalue?.value?.time || "");
}

export function currentHolderFromClaims(claims, today) {
  const current = [];
  for (const claim of claims || []) {
    if (claim?.rank === "deprecated") continue;
    const id = claim?.mainsnak?.datavalue?.value?.id;
    if (!id) continue;
    const start = qualifierDate(claim, "P580");
    const end = qualifierDate(claim, "P582");
    if (start && start > today) continue;
    if (end && end <= today) continue;
    current.push({ id, rank: claim.rank || "normal", start });
  }
  current.sort((a, b) => {
    if (a.rank === "preferred" && b.rank !== "preferred") return -1;
    if (b.rank === "preferred" && a.rank !== "preferred") return 1;
    return String(b.start).localeCompare(String(a.start));
  });
  return current[0] || null;
}

export function searchQuery(question) {
  return String(question || "")
    .replace(/[?!.,;:]+$/g, "")
    .replace(/^(who|what|which|whom)(?:'s|\s+(?:is|are|was|were))\s+/i, "")
    .replace(/^(the\s+)?current\s+/i, "")
    .replace(/^the\s+/i, "")
    .trim();
}

const OFFICE_IDS = [
  { pattern: /\b(president of the united states|us president|u\.s\. president|president of the us|potus)\b/i, id: "Q11696" },
  { pattern: /\b(prime minister of the united kingdom|uk prime minister|british prime minister)\b/i, id: "Q14211" },
];

export function asksCurrentHolder(question) {
  const text = String(question || "").toLowerCase();
  if (/\b(who was|who were|former|previous|last)\b/.test(text)) return false;
  const year = text.match(/\b((?:19|20)\d{2})\b/);
  if (year && year[1] !== todayUtc() && !/\b(current|now|today)\b/.test(text)) return false;
  return /\b(president|prime minister|chancellor|pope|monarch|king|queen|mayor|ceo)\b/.test(text);
}

function mentionsHolder(answer, holder) {
  const name = String(holder || "").trim();
  if (!name || !answer) return false;
  const parts = name.split(/\s+/).filter((part) => part.length >= 3);
  const last = parts[parts.length - 1] || name;
  const escaped = last.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  return new RegExp(`\\b${escaped}\\b`, "i").test(answer);
}

export function alignAnswerWithFacts(answer, facts, question) {
  const authority = facts?.authority;
  if (!authority?.holder || !asksCurrentHolder(question)) return String(answer || "").trim();
  const text = String(answer || "").replace(/\s+/g, " ").trim();
  if (mentionsHolder(text, authority.holder)) return text;
  return `${authority.holder} is the current ${authority.office} as of ${facts.today}.`;
}

async function fetchJson(url) {
  const response = await fetch(url, {
    headers: { "user-agent": FACT_UA, accept: "application/json" },
    signal: AbortSignal.timeout(FACT_TIMEOUT_MS),
  });
  if (!response.ok) throw new Error(`fact ${response.status}`);
  return response.json();
}

function addSource(sources, title, url) {
  if (!title || !url) return;
  if (sources.some((item) => item.url === url)) return;
  sources.push({ title, url });
}

function clip(text, max = 420) {
  const clean = String(text || "").replace(/\s+/g, " ").trim();
  if (clean.length <= max) return clean;
  return `${clean.slice(0, max - 1).trim()}…`;
}

function entityLabel(entity) {
  if (!entity || typeof entity !== "object") return "";
  const labels = entity.labels || {};
  return labels.en?.value || labels.mul?.value || Object.values(labels)[0]?.value || "";
}

async function labelForId(id) {
  const data = await fetchJson(
    `https://www.wikidata.org/w/api.php?action=wbgetentities&ids=${encodeURIComponent(id)}&props=labels|sitelinks&sitefilter=enwiki&format=json`,
  );
  const entity = data?.entities?.[id];
  return {
    label: entityLabel(entity),
    wikiTitle: entity?.sitelinks?.enwiki?.title || "",
  };
}

async function holderForEntity(entityId, today) {
  const claims = await fetchJson(
    `https://www.wikidata.org/w/api.php?action=wbgetclaims&entity=${encodeURIComponent(entityId)}&property=P1308&format=json`,
  );
  const rows = claims?.claims?.P1308 || [];
  if (!rows.length) return null;
  const current = currentHolderFromClaims(rows, today);
  if (!current) return null;
  const [office, holder] = await Promise.all([labelForId(entityId), labelForId(current.id)]);
  if (!holder.label) return null;
  return {
    office: office.label || "office holder",
    holder: holder.label,
    holderId: current.id,
    officeId: entityId,
    wikiTitle: holder.wikiTitle,
    url: `https://www.wikidata.org/wiki/${entityId}`,
  };
}

async function wikipediaLookup(question) {
  const search = await fetchJson(
    `https://en.wikipedia.org/w/api.php?action=query&list=search&srsearch=${encodeURIComponent(question)}&srlimit=2&format=json&utf8=1`,
  );
  const hits = search?.query?.search || [];
  const pages = [];
  for (const hit of hits.slice(0, 2)) {
    const title = hit.title;
    if (!title) continue;
    const [summary, props] = await Promise.all([
      fetchJson(`https://en.wikipedia.org/api/rest_v1/page/summary/${encodeURIComponent(title)}`).catch(() => null),
      fetchJson(
        `https://en.wikipedia.org/w/api.php?action=query&prop=pageprops&ppprop=wikibase_item&titles=${encodeURIComponent(title)}&format=json`,
      ).catch(() => null),
    ]);
    const page = props ? Object.values(props.query?.pages || {})[0] : null;
    pages.push({
      title,
      extract: summary?.extract || hit.snippet || "",
      url: summary?.content_urls?.desktop?.page || `https://en.wikipedia.org/wiki/${encodeURIComponent(title.replace(/ /g, "_"))}`,
      wikibase: page?.pageprops?.wikibase_item || "",
    });
  }
  return pages;
}

async function wikidataSearch(question) {
  const data = await fetchJson(
    `https://www.wikidata.org/w/api.php?action=wbsearchentities&search=${encodeURIComponent(question)}&language=en&limit=3&format=json`,
  );
  return (data?.search || []).map((item) => item.id).filter(Boolean);
}

async function duckDuckGo(question) {
  const data = await fetchJson(
    `https://api.duckduckgo.com/?q=${encodeURIComponent(question)}&format=json&no_html=1&skip_disambig=1`,
  );
  return {
    heading: data?.Heading || "",
    abstract: data?.AbstractText || data?.Answer || "",
    url: data?.AbstractURL || "",
  };
}

function weatherPlace(question) {
  const text = String(question || "");
  if (!/\b(weather|temperature|forecast|rain|snow)\b/i.test(text)) return "";
  const match = text.match(/\b(?:in|for|at)\s+([A-Za-z][A-Za-z .'-]{1,40})$/i);
  return match ? match[1].trim() : "";
}

async function weatherFact(question) {
  const place = weatherPlace(question);
  if (!place) return null;
  const geo = await fetchJson(
    `https://geocoding-api.open-meteo.com/v1/search?name=${encodeURIComponent(place)}&count=1&language=en&format=json`,
  );
  const hit = geo?.results?.[0];
  if (!hit) return null;
  const forecast = await fetchJson(
    `https://api.open-meteo.com/v1/forecast?latitude=${hit.latitude}&longitude=${hit.longitude}&current=temperature_2m,weather_code,wind_speed_10m&timezone=auto`,
  );
  const current = forecast?.current;
  if (!current) return null;
  return {
    title: `Open-Meteo weather for ${hit.name}`,
    url: "https://open-meteo.com/",
    text: `Current weather in ${hit.name}: ${current.temperature_2m}°C, weather code ${current.weather_code}, wind ${current.wind_speed_10m} km/h, observed ${current.time}.`,
  };
}

function topicalBoost(query, item, wantsFresh, today) {
  const text = fold(`${item.title} ${item.text}`);
  let boost = 0;
  if (item.kind === "web") boost += 0.3;
  if (wantsFresh) {
    if (/\b(introduc\w*|releas\w*|launch\w*|unveil\w*|announce\w*|debut\w*|newest|latest|new model|next)\b/.test(text)) boost += 0.45;
    if (/\b(stock|stocks|shares|invest\w*|buy|price target)\b/.test(text)) boost -= 0.25;
    if (item.date) {
      const age = (Date.parse(`${today}T00:00:00Z`) - Date.parse(`${item.date}T00:00:00Z`)) / 86400000;
      if (age <= 45) boost += 0.2;
      else if (age > 365) boost -= 0.4;
    }
  }
  return boost;
}

function dedupeResults(results) {
  const seen = new Set();
  const out = [];
  for (const item of results) {
    const key = `${item.title.toLowerCase().replace(/\s+\([^)]*\)$/, "").slice(0, 80)}`;
    if (seen.has(key) || (item.url && seen.has(item.url))) continue;
    seen.add(key);
    if (item.url) seen.add(item.url);
    out.push(item);
  }
  return out;
}

const SEARCH_TIMEOUT_MS = 3000;
const PAGE_TIMEOUT_MS = 2200;
const BROWSER_UA =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36";

const SEARCH_STOP = new Set([
  "the", "and", "for", "with", "from", "what", "which", "who", "whom", "whose", "when", "where", "why", "how",
  "newest", "latest", "current", "currently", "model", "models", "about", "tell", "please", "does", "did", "was",
  "were", "are", "you", "your", "can", "could", "would", "should", "there", "this", "that", "have", "has", "any",
  "into", "than", "then", "now", "today", "just", "give", "show", "explain", "know", "whats", "much", "many",
  "das", "ist", "von", "der", "die", "und", "wer", "wie", "ein", "eine", "dem", "den", "des",
]);

export function englishSearchText(question) {
  return String(question || "")
    .replace(/\b(neuste|neueste|neuester|neuestes|neusten|neuesten)\b/gi, "newest")
    .replace(/\baktuell(?:e|er|es|en)?\b/gi, "current")
    .replace(/\bki\b/gi, "AI")
    .replace(/\bmodelle?\b/gi, "model")
    .replace(/\bvon\b/gi, " ")
    .replace(/\bwer ist\b/gi, "who is")
    .replace(/\bpräsident\b/gi, "president")
    .replace(/\bvereinigten staaten\b/gi, "united states")
    .replace(/\bgestern\b/gi, "yesterday");
}

export function buildSearchQuery(question) {
  const english = englishSearchText(question);
  let query = searchQuery(english) || english.trim();
  query = query
    .replace(/^(was|wer|wie|welche|welcher|welches)\s+(ist|sind|war)\s+/i, "")
    .replace(/^(das|die|der)\s+/i, "")
    .replace(/[?!.,;:]+$/g, "")
    .trim();
  return query.replace(/\s+/g, " ").trim() || String(question || "").trim();
}

function fold(text) {
  return String(text || "")
    .toLowerCase()
    .normalize("NFD")
    .replace(/\p{M}/gu, "");
}

function searchTokens(query) {
  return fold(query)
    .split(/[^a-z0-9]+/)
    .filter((token) => token.length >= 2 && !SEARCH_STOP.has(token) && !/^\d{4}$/.test(token));
}

function anchorTokens(query) {
  const tokens = searchTokens(query);
  const strong = tokens.filter((token) => token.length >= 4 || /\d/.test(token));
  return strong.length ? strong : tokens;
}

function mentions(hay, token) {
  if (hay.includes(token)) return true;
  if (token.length > 3 && token.endsWith("s") && hay.includes(token.slice(0, -1))) return true;
  if (token.length > 2 && hay.includes(`${token}s`)) return true;
  return false;
}

export function relevanceScore(query, text) {
  const hay = fold(text);
  const tokens = searchTokens(query);
  if (!tokens.length) return 0;
  let hits = 0;
  for (const token of tokens) if (mentions(hay, token)) hits += 1;
  return hits / tokens.length;
}

export function relevantEnough(query, title, text = "") {
  const hay = fold(`${title || ""} ${text || ""}`);
  const anchors = anchorTokens(query);
  if (anchors.length && !anchors.some((token) => mentions(hay, token))) return false;
  return relevanceScore(query, hay) >= 0.34;
}

function decodeEntities(text) {
  return String(text || "")
    .replace(/<!\[CDATA\[([\s\S]*?)\]\]>/g, "$1")
    .replace(/<[^>]+>/g, " ")
    .replace(/&#(\d+);/g, (_, n) => String.fromCodePoint(Number(n)))
    .replace(/&#x([0-9a-f]+);/gi, (_, n) => String.fromCodePoint(parseInt(n, 16)))
    .replace(/&nbsp;/g, " ")
    .replace(/&quot;/g, '"')
    .replace(/&apos;/g, "'")
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&amp;/g, "&")
    .replace(/\s+/g, " ")
    .trim();
}

function tagText(block, tag) {
  const match = block.match(new RegExp(`<${tag}(?:\\s[^>]*)?>([\\s\\S]*?)</${tag}>`, "i"));
  return match ? match[1] : "";
}

export function parseRssItems(xml) {
  const items = [];
  for (const match of String(xml || "").matchAll(/<item(?:\s[^>]*)?>([\s\S]*?)<\/item>/gi)) {
    const block = match[1];
    const title = decodeEntities(tagText(block, "title"));
    let link = decodeEntities(tagText(block, "link"));
    const description = decodeEntities(tagText(block, "description"));
    const source = decodeEntities(tagText(block, "News:Source") || tagText(block, "source"));
    const published = decodeEntities(tagText(block, "pubDate"));
    if (link.includes("bing.com/news/apiclick")) {
      try {
        const real = new URL(link).searchParams.get("url");
        if (real) link = real;
      } catch {
        /* keep the redirect link */
      }
    }
    if (!title) continue;
    items.push({ title, url: link, description, source, published });
  }
  return items;
}

function shortDate(value) {
  const time = Date.parse(value || "");
  if (!Number.isFinite(time)) return "";
  return new Date(time).toISOString().slice(0, 10);
}

async function fetchText(url, headers = {}, timeout = SEARCH_TIMEOUT_MS) {
  const response = await fetch(url, {
    headers: { "user-agent": BROWSER_UA, "accept-language": "en-US,en;q=0.9", ...headers },
    signal: AbortSignal.timeout(timeout),
    redirect: "follow",
  });
  if (!response.ok) throw new Error(`search ${response.status}`);
  return response.text();
}

async function bingNews(query) {
  const xml = await fetchText(
    `https://www.bing.com/news/search?q=${encodeURIComponent(query)}&format=rss&setmkt=en-US&cc=US&setlang=en-US`,
    { accept: "application/rss+xml, application/xml, text/xml" },
  );
  return parseRssItems(xml).map((item) => ({
    kind: "news",
    title: item.source && !item.title.includes(item.source) ? `${item.title} (${item.source})` : item.title,
    url: item.url,
    text: item.description && item.description !== item.title ? item.description : "",
    date: shortDate(item.published),
  }));
}

async function googleNews(query) {
  const xml = await fetchText(
    `https://news.google.com/rss/search?q=${encodeURIComponent(query)}&hl=en-US&gl=US&ceid=US:en`,
    { accept: "application/rss+xml, application/xml, text/xml" },
  );
  return parseRssItems(xml).map((item) => ({
    kind: "news",
    title: item.title,
    url: item.url,
    text: "",
    date: shortDate(item.published),
  }));
}

async function duckDuckGoLite(query) {
  const html = await fetchText(`https://lite.duckduckgo.com/lite/?q=${encodeURIComponent(query)}&kl=us-en`, {
    accept: "text/html",
  });
  if (/bots use DuckDuckGo|challenge/i.test(html)) return [];
  const results = [];
  const anchors = [...html.matchAll(/<a\b([^>]*)>([\s\S]*?)<\/a>/gi)].filter((m) => /result-link/.test(m[1]));
  const snippets = [...html.matchAll(/<td[^>]*class=['"]result-snippet['"][^>]*>([\s\S]*?)<\/td>/gi)].map((m) =>
    decodeEntities(m[1]),
  );
  anchors.forEach((m, index) => {
    let href = (m[1].match(/href=['"]([^'"]+)['"]/) || [])[1] || "";
    href = decodeEntities(href);
    try {
      const parsed = new URL(href, "https://lite.duckduckgo.com/");
      const real = parsed.searchParams.get("uddg");
      href = real || parsed.href;
    } catch {
      return;
    }
    const title = decodeEntities(m[2]);
    if (!title || !/^https?:/.test(href) || /duckduckgo\.com/.test(href)) return;
    results.push({ kind: "web", title, url: href, text: snippets[index] || "", date: "" });
  });
  return results;
}

async function hackerNews(query) {
  const since = Math.floor(Date.now() / 1000) - 540 * 86400;
  const data = JSON.parse(
    await fetchText(
      `https://hn.algolia.com/api/v1/search?query=${encodeURIComponent(query)}&hitsPerPage=8&numericFilters=created_at_i>${since}`,
      { accept: "application/json" },
    ),
  );
  return (data?.hits || [])
    .filter((hit) => hit?.title && hit?.url)
    .map((hit) => ({ kind: "hn", title: hit.title, url: hit.url, text: "", date: shortDate(hit.created_at) }));
}

export function pageText(html) {
  const body = String(html || "")
    .replace(/<script[\s\S]*?<\/script>/gi, " ")
    .replace(/<style[\s\S]*?<\/style>/gi, " ")
    .replace(/<noscript[\s\S]*?<\/noscript>/gi, " ")
    .replace(/<(nav|header|footer|aside|form)\b[\s\S]*?<\/\1>/gi, " ");
  const meta =
    body.match(/<meta[^>]+(?:name|property)=["'](?:description|og:description)["'][^>]*content=["']([^"']+)["']/i) ||
    body.match(/<meta[^>]+content=["']([^"']+)["'][^>]*(?:name|property)=["'](?:description|og:description)["']/i);
  const paragraphs = [...body.matchAll(/<p\b[^>]*>([\s\S]*?)<\/p>/gi)]
    .map((m) => decodeEntities(m[1]))
    .filter((p) => p.length >= 60);
  const text = [meta ? decodeEntities(meta[1]) : "", ...paragraphs].filter(Boolean).join(" ");
  return clip(text, 700);
}

async function fetchPageExtract(url) {
  if (!/^https?:\/\//.test(url) || /news\.google\.com/.test(url)) return "";
  const html = await fetchText(url, { accept: "text/html" }, PAGE_TIMEOUT_MS);
  return pageText(html.slice(0, 400_000));
}

export async function gatherFacts(question, now = new Date()) {
  const today = todayUtc(now);
  const sources = [];
  const notes = [`Today is ${today} (UTC).`];
  let authority = null;

  const lookup = buildSearchQuery(question) || question;
  const wikiQuery = searchQuery(englishSearchText(question)) || lookup;
  const wantsFresh = /\b(newest|latest|current|new|recent|today|now|2026|2027)\b/i.test(englishSearchText(question));

  const [wiki, duck, ids, weather, bing, google, ddgLite, hn] = await Promise.all([
    wikipediaLookup(wikiQuery).catch(() => []),
    duckDuckGo(lookup).catch(() => null),
    wikidataSearch(wikiQuery).catch(() => []),
    weatherFact(question).catch(() => null),
    bingNews(lookup).catch(() => []),
    googleNews(lookup).catch(() => []),
    duckDuckGoLite(lookup).catch(() => []),
    hackerNews(lookup).catch(() => []),
  ]);

  const entityIds = [];
  for (const office of OFFICE_IDS) {
    if (office.pattern.test(question) || office.pattern.test(lookup)) entityIds.push(office.id);
  }
  for (const page of wiki) {
    if (page.wikibase) entityIds.push(page.wikibase);
  }
  for (const id of ids) entityIds.push(id);

  if (asksCurrentHolder(question)) {
    for (const id of [...new Set(entityIds)].slice(0, 4)) {
      try {
        const holder = await holderForEntity(id, today);
        if (holder) {
          authority = holder;
          break;
        }
      } catch {
        /* try the next candidate */
      }
    }
  }

  if (authority) {
    notes.unshift(
      `Authoritative current office holder from Wikidata: ${authority.holder} is the current ${authority.office} as of ${today}. ${authority.url}`,
    );
    addSource(sources, `${authority.office} on Wikidata`, authority.url);
  }

  // Rank outside results by relevance, then freshness for "newest" questions.
  const outside = dedupeResults([...ddgLite, ...bing, ...google, ...hn])
    .filter((item) => item.url && relevantEnough(lookup, item.title, item.text))
    .map((item) => ({ ...item, score: relevanceScore(lookup, `${item.title} ${item.text}`) }));
  for (const item of outside) item.score += topicalBoost(lookup, item, wantsFresh, today);
  outside.sort((a, b) => b.score - a.score || String(b.date).localeCompare(String(a.date)));
  let ranked = outside;
  if (!wantsFresh && !asksCurrentHolder(question)) {
    const web = outside.filter((item) => item.kind === "web");
    ranked = web.length >= 2 ? web : [];
  }
  if (authority?.holder) {
    ranked = [];
  }
  const picked = ranked.slice(0, 5);

  // Read the text of the best result pages that have no snippet yet.
  const needText = picked.filter((item) => item.text.length < 80 && !/news\.google\.com/.test(item.url)).slice(0, 2);
  await Promise.all(
    needText.map(async (item) => {
      try {
        const text = await fetchPageExtract(item.url);
        if (text) item.text = text;
      } catch {
        /* snippet stays empty; the title still helps */
      }
    }),
  );

  for (const item of picked) {
    const label = item.kind === "news" ? "News" : item.kind === "hn" ? "Hacker News" : "Web";
    const dated = item.date ? ` (${item.date})` : "";
    notes.push(`${label}${dated}, ${item.title}: ${clip(item.text, 520)}`.replace(/: $/, ""));
    addSource(sources, item.title, item.url);
  }

  for (const page of wiki) {
    const relevant = relevantEnough(lookup, page.title, page.extract) && relevanceScore(lookup, `${page.title} ${page.extract}`) >= 0.5;
    if (!relevant && picked.length) continue;
    if (page.extract) notes.push(`Wikipedia, ${page.title}: ${clip(page.extract, 600)}`);
    if (relevant || !picked.length) addSource(sources, page.title, page.url);
  }

  if (duck?.abstract && relevantEnough(lookup, duck.heading, duck.abstract)) {
    notes.push(`DuckDuckGo: ${clip(duck.abstract)}`);
    addSource(sources, duck.heading || "DuckDuckGo", duck.url || "https://duckduckgo.com/");
  }
  if (weather) {
    notes.push(weather.text);
    addSource(sources, weather.title, weather.url);
  }

  return {
    today,
    notes: notes.slice(0, 10),
    sources: sources.slice(0, 6),
    authority,
    lookup,
  };
}

function finalUserPrompt(question, facts, draft = "") {
  const lines = [`Question: ${question}`, "Notes and sources:", ...facts.notes.map((note) => `- ${note}`)];
  if (draft) lines.push(`Quick draft answer (a hint that may contain mistakes): ${clip(draft, 700)}`);
  lines.push("Now write the final answer.");
  return lines.join("\n");
}

function sseResponse(events, model) {
  const encoder = new TextEncoder();
  const stream = new ReadableStream({
    start(controller) {
      for (const event of events) controller.enqueue(encoder.encode(`data: ${JSON.stringify(event)}\n\n`));
      controller.enqueue(encoder.encode("data: [DONE]\n\n"));
      controller.close();
    },
  });
  return new Response(stream, {
    headers: {
      "content-type": "text/event-stream; charset=utf-8",
      "cache-control": "no-store",
      "x-turbai-model": model,
      "x-turbai-stage": "final",
    },
  });
}

async function runWorkersAi(env, prompt, locale) {
  const model = env.TURBAI_MODEL || DRAFT_MODEL;
  const inputs = {
    messages: [
      { role: "system", content: systemPrompt() },
      { role: "user", content: prompt },
    ],
    stream: true,
    max_tokens: LIMITS.maxTokens,
    temperature: 0.3,
  };
  let stream;
  try {
    stream = await env.AI.run(model, inputs);
  } catch (error) {
    throw error;
  }
  if (stream instanceof Response) {
    if (!stream.ok) {
      const reason = classifyAiFailure(await failureFromResponse(stream));
      if (reason) return capped(reason);
      return Response.json({ error: "upstream" }, { status: 502 });
    }
    if (!stream.body) return Response.json({ error: "upstream" }, { status: 502 });
    return normalizeAnswerStream(stream.body, model);
  }
  return normalizeAnswerStream(stream, model);
}

async function runOpenAiCompat(url, key, model, prompt, locale) {
  const upstream = await fetch(url, {
    method: "POST",
    headers: {
      authorization: `Bearer ${key}`,
      "content-type": "application/json",
    },
    body: JSON.stringify({
      model,
      stream: true,
      max_tokens: LIMITS.maxTokens,
      temperature: 0.3,
      messages: [
        { role: "system", content: systemPrompt() },
        { role: "user", content: prompt },
      ],
    }),
  });
  if (!upstream.ok || !upstream.body) {
    const reason = classifyAiFailure(await failureFromResponse(upstream));
    if (reason) return capped(reason);
    return Response.json({ error: "upstream" }, { status: 502 });
  }

  const encoder = new TextEncoder();
  const decoder = new TextDecoder();
  const reader = upstream.body.getReader();
  const stream = new ReadableStream({
    async pull(controller) {
      const { done, value } = await reader.read();
      if (done) {
        controller.close();
        return;
      }
      const chunk = decoder.decode(value, { stream: true });
      for (const line of chunk.split("\n")) {
        const trimmed = line.trim();
        if (!trimmed.startsWith("data:")) continue;
        const data = trimmed.slice(5).trim();
        if (!data || data === "[DONE]") continue;
        try {
          const json = JSON.parse(data);
          const piece = json.choices?.[0]?.delta?.content || "";
          if (piece) controller.enqueue(encoder.encode(`data: ${JSON.stringify({ response: piece })}\n\n`));
        } catch {
          /* ignore malformed keepalives */
        }
      }
    },
    cancel() {
      reader.cancel();
    },
  });

  return new Response(stream, {
    headers: {
      "content-type": "text/event-stream; charset=utf-8",
      "cache-control": "no-store",
      "x-turbai-model": model,
    },
  });
}

async function runGemini(key, model, prompt, locale) {
  const url = `https://generativelanguage.googleapis.com/v1beta/models/${model}:streamGenerateContent?alt=sse`;
  const upstream = await fetch(url, {
    method: "POST",
    headers: { "content-type": "application/json", "x-goog-api-key": key },
    body: JSON.stringify({
      systemInstruction: { parts: [{ text: systemPrompt() }] },
      contents: [{ role: "user", parts: [{ text: prompt }] }],
      generationConfig: { maxOutputTokens: LIMITS.maxTokens, temperature: 0.3 },
    }),
  });
  if (!upstream.ok || !upstream.body) {
    const reason = classifyAiFailure(await failureFromResponse(upstream));
    if (reason) return capped(reason);
    return Response.json({ error: "upstream" }, { status: 502 });
  }
  const encoder = new TextEncoder();
  const decoder = new TextDecoder();
  const reader = upstream.body.getReader();
  const stream = new ReadableStream({
    async pull(controller) {
      const { done, value } = await reader.read();
      if (done) {
        controller.close();
        return;
      }
      const chunk = decoder.decode(value, { stream: true });
      for (const line of chunk.split("\n")) {
        const trimmed = line.trim();
        if (!trimmed.startsWith("data:")) continue;
        const data = trimmed.slice(5).trim();
        if (!data) continue;
        try {
          const json = JSON.parse(data);
          const piece = json.candidates?.[0]?.content?.parts?.map((p) => p.text || "").join("") || "";
          if (piece) controller.enqueue(encoder.encode(`data: ${JSON.stringify({ response: piece })}\n\n`));
        } catch {
          /* ignore */
        }
      }
    },
    cancel() {
      reader.cancel();
    },
  });
  return new Response(stream, {
    headers: {
      "content-type": "text/event-stream; charset=utf-8",
      "cache-control": "no-store",
      "x-turbai-model": model,
    },
  });
}

export function cleanModelText(text) {
  let out = String(text || "");
  out = out.replace(/<think>[\s\S]*?<\/think>/gi, " ");
  out = out.replace(/<\|channel\|>analysis[\s\S]*?(?=<\|channel\|>final<\|message\|>|$)/gi, " ");
  out = out.replace(/<\|[^|]*\|>/g, " ");
  out = out.replace(/^\s*(final answer|answer)\s*:\s*/i, "");
  return out.replace(/[ \t]+/g, " ").trim();
}

const REFUSAL_RE =
  /\b(i'?m not sure|i am not sure|not sure|i don'?t know|i do not know|i cannot (say|determine|provide|answer|confirm)|i can'?t (say|determine|provide|answer|confirm)|unable to (say|determine|provide|answer|confirm)|no (reliable )?information|sources? (do|does) not (say|answer|mention|provide|contain)|not (enough|sufficient) information|cannot be determined|unknown to me|i don'?t have (enough |reliable )?(information|data)|ich bin mir nicht sicher|ich wei(ß|ss) es nicht)\b/i;

export function isWeakAnswer(text) {
  const clean = cleanModelText(text);
  if (!clean) return true;
  if (!REFUSAL_RE.test(clean)) return false;
  // A hedge inside a real answer is fine; a reply that is basically only a refusal is not.
  const rest = clean
    .replace(new RegExp(REFUSAL_RE.source, "gi"), " ")
    .replace(/\b(sorry|unfortunately|however|but|the|sources?|provided|about|this|that|what|which|is|are|as of|my|latest|knowledge|please|check|for|more|details)\b/gi, " ")
    .replace(/[^a-z0-9]+/gi, " ")
    .trim();
  const words = rest ? rest.split(/\s+/).length : 0;
  return words < 6;
}

function textFromModelJson(json) {
  if (!json || typeof json !== "object") return "";
  if (typeof json.response === "string" && json.response) return json.response;
  const choice = json.choices?.[0];
  const content = choice?.message?.content ?? choice?.delta?.content;
  if (typeof content === "string") return content;
  if (Array.isArray(content)) return content.map((part) => (typeof part === "string" ? part : part?.text || "")).join("");
  if (typeof json.result?.response === "string") return json.result.response;
  return "";
}

async function readModelOutput(output) {
  if (output instanceof Response) {
    if (!output.ok) {
      const failure = await failureFromResponse(output);
      const error = new Error(failure.message || `upstream ${output.status}`);
      error.failure = failure;
      throw error;
    }
    const type = output.headers.get("content-type") || "";
    if (!type.includes("text/event-stream")) {
      const json = await output.json().catch(() => null);
      return textFromModelJson(json);
    }
    output = output.body;
  }
  if (output && typeof output.getReader === "function") {
    const reader = output.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    let text = "";
    let raw = "";
    while (true) {
      const { done, value } = await reader.read();
      const chunk = done ? decoder.decode() : decoder.decode(value, { stream: true });
      raw += chunk;
      buffer += chunk;
      const lines = buffer.split("\n");
      buffer = done ? "" : (lines.pop() ?? "");
      if (done && buffer.trim()) lines.push(buffer);
      for (const line of lines) {
        const trimmed = line.trim();
        if (!trimmed.startsWith("data:")) continue;
        text += textFromStreamPayload(trimmed.slice(5).trim());
      }
      if (done) break;
    }
    if (!text && raw.trim().startsWith("{")) {
      try {
        text = textFromModelJson(JSON.parse(raw));
      } catch {
        /* not JSON */
      }
    }
    return text;
  }
  return textFromModelJson(output);
}

async function callFinalModel(env, model, messages, maxTokens) {
  const inputs = {
    messages,
    stream: true,
    max_tokens: maxTokens,
    temperature: 0.2,
    reasoning_effort: "low",
  };
  let output;
  try {
    output = await env.AI.run(model, inputs);
  } catch (error) {
    if (classifyAiFailure(error)) throw error;
    delete inputs.reasoning_effort;
    output = await env.AI.run(model, inputs);
  }
  return cleanModelText(await readModelOutput(output));
}

function sourcesForAnswer(answer, facts) {
  const text = fold(answer);
  const query = facts.lookup || "";
  return facts.sources.filter((source) => {
    const title = fold(source.title);
    const words = title.split(/[^a-z0-9]+/).filter((w) => w.length >= 4 && !SEARCH_STOP.has(w));
    if (words.some((w) => text.includes(w))) return true;
    return relevantEnough(query, source.title);
  });
}

function finalEvents(answer, facts, question) {
  return [
    { stage: "final", sources: sourcesForAnswer(answer, facts), today: facts.today },
    { response: answer },
  ];
}

async function runFinal(env, prompt, draft = "") {
  const facts = await gatherFacts(prompt);
  const model = env.TURBAI_FINAL_MODEL || FINAL_MODEL;
  const usableDraft = draft && !isWeakAnswer(draft) ? cleanModelText(draft) : "";
  const authorityText = alignAnswerWithFacts("", facts, prompt);

  const finish = (answer) => {
    let text = cleanModelText(answer);
    text = alignAnswerWithFacts(text, facts, prompt);
    return sseResponse(finalEvents(text, facts, prompt), model);
  };
  const fallback = () => {
    if (authorityText && asksCurrentHolder(prompt)) return finish(authorityText);
    if (usableDraft) return finish(usableDraft);
    if (authorityText) return finish(authorityText);
    return null;
  };

  if (!env.AI) {
    return fallback() || Response.json({ error: "unconfigured" }, { status: 503 });
  }

  const baseMessages = [
    { role: "system", content: finalSystemPrompt(facts.today) },
    { role: "user", content: finalUserPrompt(prompt, facts, usableDraft) },
  ];

  let first = "";
  let quotaReason = null;
  try {
    first = await callFinalModel(env, model, baseMessages, FINAL_LIMITS.maxTokens);
  } catch (error) {
    quotaReason = classifyAiFailure(error.failure || error);
  }
  if (quotaReason) return capped(quotaReason);

  if (!isWeakAnswer(first)) return finish(first);

  // Retry once, asking explicitly for a best answer.
  let second = "";
  try {
    second = await callFinalModel(
      env,
      model,
      [
        ...baseMessages,
        {
          role: "user",
          content:
            "Your previous reply did not answer the question. Give your best direct answer now using your own knowledge and the notes. Do not say that you are not sure.",
        },
      ],
      FINAL_LIMITS.maxTokens,
    );
  } catch (error) {
    quotaReason = classifyAiFailure(error.failure || error);
  }
  if (!isWeakAnswer(second)) return finish(second);

  const fb = fallback();
  if (fb) return fb;
  const leftover = [second, first].find((text) => text && !isWeakAnswer(text));
  if (leftover) return finish(leftover);
  const best = facts.sources.find((source) => !/wikidata/.test(source.url)) || facts.sources[0];
  if (best?.title) return finish(`Here is what recent sources say: ${best.title.replace(/\s+\([^)]*\)$/, "")}.`);
  const weak = second || first;
  if (weak) return finish(weak);
  if (quotaReason) return capped(quotaReason);
  return Response.json({ error: "upstream" }, { status: 502 });
}

export async function onRequestPost(context) {
  const { request, env } = context;
  const body = await request.json().catch(() => null);
  const prompt = typeof body?.prompt === "string" ? body.prompt.trim() : "";
  const locale = body?.locale === "de" ? "de" : "en";
  const mode = body?.mode === "final" ? "final" : "draft";
  const draft = typeof body?.draft === "string" ? body.draft.trim().slice(0, 1500) : "";
  if (!prompt || prompt.length > LIMITS.maxPrompt) {
    return Response.json({ error: "invalid_prompt" }, { status: 400 });
  }

  if (mode === "final") {
    const gate = allowFinal(clientIp(request));
    if (!gate.ok) return capped(gate.reason);
    try {
      return await runFinal(env, prompt, draft);
    } catch (error) {
      const reason = classifyAiFailure(error);
      if (reason) return capped(reason);
      return Response.json({ error: "upstream" }, { status: 502 });
    }
  }

  const gate = allow(clientIp(request));
  if (!gate.ok) {
    return capped(gate.reason);
  }

  const forced = (env.TURBAI_PROVIDER || "workers-ai").toLowerCase();

  try {
    if ((forced === "groq" || (!env.AI && forced === "workers-ai")) && env.GROQ_API_KEY && forced !== "google") {
      if (forced === "groq" || !env.AI) {
        return await runOpenAiCompat(
          "https://api.groq.com/openai/v1/chat/completions",
          env.GROQ_API_KEY,
          env.TURBAI_MODEL || "openai/gpt-oss-20b",
          prompt,
          locale,
        );
      }
    }
    if (forced === "google" || forced === "gemini") {
      const key = env.GOOGLE_GENERATIVE_AI_API_KEY || env.GEMINI_API_KEY;
      if (!key) return Response.json({ error: "unconfigured" }, { status: 503 });
      return await runGemini(key, env.TURBAI_MODEL || "gemini-3.5-flash-lite", prompt, locale);
    }
    if (env.AI) return await runWorkersAi(env, prompt, locale);
    if (env.GROQ_API_KEY) {
      return await runOpenAiCompat(
        "https://api.groq.com/openai/v1/chat/completions",
        env.GROQ_API_KEY,
        "openai/gpt-oss-20b",
        prompt,
        locale,
      );
    }
    const gemini = env.GOOGLE_GENERATIVE_AI_API_KEY || env.GEMINI_API_KEY;
    if (gemini) return await runGemini(gemini, "gemini-3.5-flash-lite", prompt, locale);
    return Response.json({ error: "unconfigured" }, { status: 503 });
  } catch (error) {
    const reason = classifyAiFailure(error);
    if (reason) return capped(reason);
    return Response.json({ error: "upstream" }, { status: 502 });
  }
}

export { LIMITS, FINAL_LIMITS };
