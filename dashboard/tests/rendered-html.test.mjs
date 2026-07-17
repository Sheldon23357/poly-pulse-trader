import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

async function render(path = "/") {
  const workerUrl = new URL("../dist/server/index.js", import.meta.url);
  workerUrl.searchParams.set("test", `${process.pid}-${Date.now()}`);
  const { default: worker } = await import(workerUrl.href);

  return worker.fetch(
    new Request(`http://localhost${path}`, {
      headers: { accept: "text/html" },
    }),
    {
      ASSETS: {
        fetch: async () => new Response("Not found", { status: 404 }),
      },
    },
    {
      waitUntil() {},
      passThroughOnException() {},
    },
  );
}

test("server-renders the trading dashboard shell", async () => {
  const response = await render();
  assert.equal(response.status, 200);
  assert.match(response.headers.get("content-type") ?? "", /^text\/html\b/i);

  const html = await response.text();
  assert.match(html, /<title>Poly Pulse Trader<\/title>/i);
  assert.match(html, /Polymarket/);
  assert.match(html, /5m Binance Target/);
  assert.match(html, /下单日志/);
});

test("server-renders the price comparison page", async () => {
  const response = await render("/prices");
  assert.equal(response.status, 200);

  const html = await response.text();
  assert.match(html, /Poly Pulse Trader|Polymarket/);
  assert.match(html, /Binance|Chainlink|价格/);
});

test("keeps starter template artifacts out of the app source", async () => {
  const [page, layout, packageJson] = await Promise.all([
    readFile(new URL("../app/page.tsx", import.meta.url), "utf8"),
    readFile(new URL("../app/layout.tsx", import.meta.url), "utf8"),
    readFile(new URL("../package.json", import.meta.url), "utf8"),
  ]);

  assert.match(packageJson, /"name": "poly-pulse-dashboard"/);
  assert.doesNotMatch(page, /Your site is taking shape|Codex is building/i);
  assert.doesNotMatch(layout, /Starter Project|react-loading-skeleton/i);
});
