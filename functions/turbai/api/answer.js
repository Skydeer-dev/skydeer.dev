const LIMITS = {
  perMinute: 90,
  perDay: 1500,
  globalDay: 4000,
  maxPrompt: 500,
  maxTokens: 160,
};

const minuteHits = new Map();
const dayHits = new Map();
let globalDay = { stamp: "", count: 0 };

function utcDay() {
  return new Date().toISOString().slice(0, 10);
}

function clientIp(request) {
  return request.headers.get("cf-connecting-ip") || request.headers.get("x-forwarded-for") || "local";
}

function allow(ip) {
  const now = Date.now();
  const day = utcDay();
  if (globalDay.stamp !== day) globalDay = { stamp: day, count: 0 };
  if (globalDay.count >= LIMITS.globalDay) return { ok: false, reason: "global" };

  const recent = (minuteHits.get(ip) || []).filter((t) => now - t < 60_000);
  if (recent.length >= LIMITS.perMinute) return { ok: false, reason: "minute" };

  const daily = dayHits.get(ip);
  const dayCount = daily && daily.stamp === day ? daily.count : 0;
  if (dayCount >= LIMITS.perDay) return { ok: false, reason: "day" };

  recent.push(now);
  minuteHits.set(ip, recent);
  dayHits.set(ip, { stamp: day, count: dayCount + 1 });
  globalDay.count += 1;
  return { ok: true };
}

function systemPrompt() {
  return "You are TurbAI. Answer in English only. Be short and direct: at most three sentences, no preamble, no apology. If the question is unfinished, answer the most likely complete question. If a specific fact is unknown, say you are not sure instead of inventing it. Do not refuse an ordinary question.";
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

function normalizeAnswerStream(body, model) {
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

async function runWorkersAi(env, prompt, locale) {
  const model = env.TURBAI_MODEL || "@cf/ibm-granite/granite-4.0-h-micro";
  const stream = await env.AI.run(model, {
    messages: [
      { role: "system", content: systemPrompt() },
      { role: "user", content: prompt },
    ],
    stream: true,
    max_tokens: LIMITS.maxTokens,
    temperature: 0.3,
  });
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

export async function onRequestPost(context) {
  const { request, env } = context;
  const body = await request.json().catch(() => null);
  const prompt = typeof body?.prompt === "string" ? body.prompt.trim() : "";
  const locale = body?.locale === "de" ? "de" : "en";
  if (!prompt || prompt.length > LIMITS.maxPrompt) {
    return Response.json({ error: "invalid_prompt" }, { status: 400 });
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
