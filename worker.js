// skydeer.dev Worker: serves the static site and routes TurbAI's API.
import { onRequestPost as answer } from "./functions/turbai/api/answer.js";
import { onRequestGet as status } from "./functions/turbai/api/status.js";

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const context = { request, env, waitUntil: ctx.waitUntil.bind(ctx) };

    if (url.pathname === "/turbai/api/answer") {
      if (request.method === "POST") return answer(context);
      return new Response("Method Not Allowed", { status: 405, headers: { allow: "POST" } });
    }
    if (url.pathname === "/turbai/api/status") {
      if (request.method === "GET") return status(context);
      return new Response("Method Not Allowed", { status: 405, headers: { allow: "GET" } });
    }
    return env.ASSETS.fetch(request);
  },
};
