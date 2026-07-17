/** The browser only proxies to a local bridge; credentials never leave it. */
import { DEFAULT_DEVICE_SIZES, DEFAULT_IMAGE_SIZES, handleImageOptimization } from "vinext/server/image-optimization";
import handler from "vinext/server/app-router-entry";

interface Env {
  ASSETS: Fetcher;
  LIVE_BRIDGE_URL?: string;
  IMAGES: {
    input(stream: ReadableStream): {
      transform(options: Record<string, unknown>): { output(options: { format: string; quality: number }): Promise<{ response(): Response }> };
    };
  };
}

interface ExecutionContext { waitUntil(promise: Promise<unknown>): void; passThroughOnException(): void; }

function json(body: unknown, status = 200) {
  return new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" } });
}

async function liveBridge(request: Request, env: Env) {
  const source = new URL(request.url);
  const bridge = (env.LIVE_BRIDGE_URL || "http://127.0.0.1:8790").replace(/\/$/, "");
  const suffix = source.pathname.replace("/api/live", "") || "/health";
  try {
    const target = new URL(`${bridge}${suffix}`);
    target.search = source.search;
    const body = request.method === "POST" ? await request.text() : undefined;
    const response = await fetch(target, {
      method: request.method,
      headers: body === undefined ? undefined : { "content-type": "application/json" },
      body,
    });
    return new Response(response.body, {
      status: response.status,
      headers: { "content-type": response.headers.get("content-type") || "application/json; charset=utf-8", "cache-control": "no-store" },
    });
  } catch {
    return json({ error: "本机交易桥接服务未启动。请在 dashboard 目录运行 npm run live:bridge。" }, 503);
  }
}

const worker = {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname.startsWith("/api/live")) return liveBridge(request, env);
    if (url.pathname === "/_vinext/image") {
      return handleImageOptimization(
        request,
        {
          fetchAsset: (path) => env.ASSETS.fetch(new Request(new URL(path, request.url))),
          transformImage: async (body, { width, format, quality }) => (await env.IMAGES.input(body).transform(width > 0 ? { width } : {}).output({ format, quality })).response(),
        },
        [...DEFAULT_DEVICE_SIZES, ...DEFAULT_IMAGE_SIZES],
      );
    }
    return handler.fetch(request, env, ctx);
  },
};

export default worker;
