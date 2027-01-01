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
  maxTokens: 400,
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
  return `You are TurbAI. Today is ${today}. Answer in English only. Be short and direct: at most three sentences, no preamble. Use the provided sources. If a source disagrees with your memory, the source wins. If the sources do not answer the question, say you are not sure instead of inventing a fact. Do not refuse an ordinary question.`;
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

export async function gatherFacts(question, now = new Date()) {
  const today = todayUtc(now);
  const sources = [];
  const notes = [`Today is ${today} (UTC).`];
  let authority = null;

  const lookup = searchQuery(question) || question;
  const [wiki, duck, ids, weather] = await Promise.all([
    wikipediaLookup(lookup).catch(() => []),
    duckDuckGo(lookup).catch(() => null),
    wikidataSearch(lookup).catch(() => []),
    weatherFact(question).catch(() => null),
  ]);

  const entityIds = [];
  for (const office of OFFICE_IDS) {
    if (office.pattern.test(question) || office.pattern.test(lookup)) entityIds.push(office.id);
  }
  for (const page of wiki) {
    if (page.extract) notes.push(`Wikipedia, ${page.title}: ${clip(page.extract)}`);
    addSource(sources, page.title, page.url);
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
    if (authority.wikiTitle) {
      try {
        const summary = await fetchJson(
          `https://en.wikipedia.org/api/rest_v1/page/summary/${encodeURIComponent(authority.wikiTitle)}`,
        );
        if (summary?.extract) notes.push(`Wikipedia, ${authority.wikiTitle}: ${clip(summary.extract)}`);
        addSource(
          sources,
          authority.wikiTitle,
          summary?.content_urls?.desktop?.page || `https://en.wikipedia.org/wiki/${encodeURIComponent(authority.wikiTitle.replace(/ /g, "_"))}`,
        );
      } catch {
        /* holder label is enough */
      }
    }
  }

  if (duck?.abstract) {
    notes.push(`DuckDuckGo: ${clip(duck.abstract)}`);
    addSource(sources, duck.heading || "DuckDuckGo", duck.url || "https://duckduckgo.com/");
  }
  if (!authority && asksCurrentHolder(question) && duck?.url?.includes("wikipedia.org/wiki/")) {
    try {
      const title = decodeURIComponent(duck.url.split("/wiki/")[1] || "").replace(/_/g, " ");
      const props = await fetchJson(
        `https://en.wikipedia.org/w/api.php?action=query&prop=pageprops&ppprop=wikibase_item&titles=${encodeURIComponent(title)}&format=json`,
      );
      const page = Object.values(props.query?.pages || {})[0];
      const id = page?.pageprops?.wikibase_item;
      if (id) authority = await holderForEntity(id, today);
    } catch {
      /* search results already tried */
    }
  }
  if (weather) {
    notes.push(weather.text);
    addSource(sources, weather.title, weather.url);
  }

  return {
    today,
    notes: notes.slice(0, 8),
    sources: sources.slice(0, 6),
    authority,
  };
}

function finalUserPrompt(question, facts) {
  return [`Question: ${question}`, "Sources:", ...facts.notes.map((note) => `- ${note}`)].join("\n");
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

function streamFinalAnswer(modelBody, model, facts, question) {
  const encoder = new TextEncoder();
  const stream = new ReadableStream({
    async start(controller) {
      controller.enqueue(
        encoder.encode(`data: ${JSON.stringify({ stage: "final", sources: facts.sources, today: facts.today })}\n\n`),
      );
      let text = "";
      try {
        if (modelBody) {
          const reader = modelBody.getReader();
          const decoder = new TextDecoder();
          let buffer = "";
          while (true) {
            const { done, value } = await reader.read();
            buffer += done ? decoder.decode() : decoder.decode(value, { stream: true });
            const lines = buffer.split("\n");
            buffer = done ? "" : (lines.pop() ?? "");
            if (done && buffer.trim()) lines.push(buffer);
            for (const line of lines) {
              const trimmed = line.trim();
              if (!trimmed.startsWith("data:")) continue;
              const piece = textFromStreamPayload(trimmed.slice(5).trim());
              if (!piece) continue;
              text += piece;
              controller.enqueue(encoder.encode(`data: ${JSON.stringify({ response: piece })}\n\n`));
            }
            if (done) break;
          }
        }
      } catch {
        /* fall through to the sourced correction */
      }
      const aligned = alignAnswerWithFacts(text, facts, question);
      if (aligned && aligned !== text.replace(/\s+/g, " ").trim()) {
        controller.enqueue(encoder.encode(`data: ${JSON.stringify({ replace: aligned })}\n\n`));
      } else if (!text.trim() && aligned) {
        controller.enqueue(encoder.encode(`data: ${JSON.stringify({ response: aligned })}\n\n`));
      }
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

async function runWorkersAi(env, prompt, locale, final = false, facts = null) {
  const model = final ? env.TURBAI_FINAL_MODEL || FINAL_MODEL : env.TURBAI_MODEL || DRAFT_MODEL;
  const inputs = {
    messages: [
      { role: "system", content: final ? finalSystemPrompt(facts.today) : systemPrompt() },
      { role: "user", content: final ? finalUserPrompt(prompt, facts) : prompt },
    ],
    stream: true,
    max_tokens: final ? FINAL_LIMITS.maxTokens : LIMITS.maxTokens,
    temperature: final ? 0.2 : 0.3,
  };
  if (final) inputs.reasoning_effort = "low";
  let stream;
  try {
    stream = await env.AI.run(model, inputs);
  } catch (error) {
    if (!final || !inputs.reasoning_effort) throw error;
    delete inputs.reasoning_effort;
    stream = await env.AI.run(model, inputs);
  }
  if (stream instanceof Response) {
    if (!stream.ok) {
      const reason = classifyAiFailure(await failureFromResponse(stream));
      if (reason) return capped(reason);
      return Response.json({ error: "upstream" }, { status: 502 });
    }
    if (!stream.body) return Response.json({ error: "upstream" }, { status: 502 });
    if (final) return streamFinalAnswer(stream.body, model, facts, prompt);
    return normalizeAnswerStream(stream.body, model);
  }
  if (final) return streamFinalAnswer(stream, model, facts, prompt);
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

async function runFinal(env, prompt) {
  const facts = await gatherFacts(prompt);
  const model = env.TURBAI_FINAL_MODEL || FINAL_MODEL;
  if (!env.AI) {
    const fallback = alignAnswerWithFacts("", facts, prompt);
    if (!fallback) return Response.json({ error: "unconfigured" }, { status: 503 });
    return sseResponse(
      [
        { stage: "final", sources: facts.sources, today: facts.today },
        { response: fallback },
      ],
      "facts",
    );
  }
  try {
    const result = await runWorkersAi(env, prompt, "en", true, facts);
    if (result.ok) return result;
    if (result.status === 429) return result;
    const fallback = alignAnswerWithFacts("", facts, prompt);
    if (!fallback) return result;
    return sseResponse(
      [
        { stage: "final", sources: facts.sources, today: facts.today },
        { response: fallback },
      ],
      model,
    );
  } catch (error) {
    const reason = classifyAiFailure(error);
    if (reason) return capped(reason);
    const fallback = alignAnswerWithFacts("", facts, prompt);
    if (fallback) {
      return sseResponse(
        [
          { stage: "final", sources: facts.sources, today: facts.today },
          { response: fallback },
        ],
        model,
      );
    }
    return Response.json({ error: "upstream" }, { status: 502 });
  }
}

export async function onRequestPost(context) {
  const { request, env } = context;
  const body = await request.json().catch(() => null);
  const prompt = typeof body?.prompt === "string" ? body.prompt.trim() : "";
  const locale = body?.locale === "de" ? "de" : "en";
  const mode = body?.mode === "final" ? "final" : "draft";
  if (!prompt || prompt.length > LIMITS.maxPrompt) {
    return Response.json({ error: "invalid_prompt" }, { status: 400 });
  }

  if (mode === "final") {
    const gate = allowFinal(clientIp(request));
    if (!gate.ok) return capped(gate.reason);
    try {
      return await runFinal(env, prompt);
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
