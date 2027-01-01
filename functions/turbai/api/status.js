const CORS = {
  "cache-control": "no-store",
};

function provider(env) {
  const forced = (env.TURBAI_PROVIDER || "workers-ai").toLowerCase();
  if (forced === "groq" && env.GROQ_API_KEY) return { id: "groq", model: env.TURBAI_MODEL || "openai/gpt-oss-20b" };
  if ((forced === "google" || forced === "gemini") && (env.GOOGLE_GENERATIVE_AI_API_KEY || env.GEMINI_API_KEY)) {
    return { id: "google", model: env.TURBAI_MODEL || "gemini-3.5-flash-lite" };
  }
  if (env.AI) {
    return {
      id: "workers-ai",
      model: env.TURBAI_MODEL || "@cf/ibm-granite/granite-4.0-h-micro",
      finalModel: env.TURBAI_FINAL_MODEL || "@cf/openai/gpt-oss-20b",
    };
  }
  if (env.GROQ_API_KEY) return { id: "groq", model: env.TURBAI_MODEL || "openai/gpt-oss-20b" };
  if (env.GOOGLE_GENERATIVE_AI_API_KEY || env.GEMINI_API_KEY) {
    return { id: "google", model: env.TURBAI_MODEL || "gemini-3.5-flash-lite" };
  }
  return null;
}

export async function onRequestGet(context) {
  const chosen = provider(context.env);
  return Response.json(
    {
      ai: Boolean(chosen),
      provider: chosen?.id ?? null,
      model: chosen?.model ?? null,
      finalModel: chosen?.finalModel ?? null,
    },
    { headers: CORS },
  );
}
