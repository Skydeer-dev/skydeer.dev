const LIMITS = {
  perMinute: 30,
  perDay: 80,
  globalDay: 400,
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

function systemPrompt(locale) {
  return locale === "de"
    ? "Du bist TurbAI. Antworte sehr kurz und klar, höchstens vier Sätze, ohne Einleitung. Wenn die Frage noch unvollständig ist, gib die beste vorläufige Antwort."
    : "You are TurbAI. Answer very briefly and clearly, at most four sentences, with no preamble. If the question still looks unfinished, give the best provisional answer.";
}

function sseFromTextStream(stream) {
  return stream;
}

async function runWorkersAi(env, prompt, locale) {
  const model = env.TURBAI_MODEL || "@cf/ibm-granite/granite-4.0-h-micro";
  const stream = await env.AI.run(model, {
    messages: [
      { role: "system", content: systemPrompt(locale) },
      { role: "user", content: prompt },
    ],
    stream: true,
    max_tokens: LIMITS.maxTokens,
    temperature: 0.4,
  });
  return new Response(sseFromTextStream(stream), {
    headers: {
      "content-type": "text/event-stream; charset=utf-8",
      "cache-control": "no-store",
      "x-turbai-model": model,
    },
  });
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
      temperature: 0.4,
      messages: [
        { role: "system", content: systemPrompt(locale) },
        { role: "user", content: prompt },
      ],
    }),
  });
  if (!upstream.ok || !upstream.body) {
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
      systemInstruction: { parts: [{ text: systemPrompt(locale) }] },
      contents: [{ role: "user", parts: [{ text: prompt }] }],
      generationConfig: { maxOutputTokens: LIMITS.maxTokens, temperature: 0.4 },
    }),
  });
  if (!upstream.ok || !upstream.body) {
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
    return Response.json({ error: "capped", reason: gate.reason }, { status: 429 });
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
  } catch {
    return Response.json({ error: "upstream" }, { status: 502 });
  }
}
