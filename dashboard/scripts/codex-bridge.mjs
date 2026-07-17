import { createServer } from "node:http";
import { appendFile, mkdir, mkdtemp, readFile, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { spawn } from "node:child_process";

const host = "127.0.0.1";
const port = Number(process.env.CODEX_BRIDGE_PORT || 8788);
const maxBodyBytes = 64 * 1024;
const minTradeEdge = Number(process.env.ANALYSIS_MIN_EDGE || 0.03);
const analysisLogDirectory = join(process.cwd(), ".analysis-logs");

async function resolveCodexBin() {
  if (process.env.CODEX_BIN) return process.env.CODEX_BIN;
  const bundledDirectory = process.env.LOCALAPPDATA && join(process.env.LOCALAPPDATA, "OpenAI", "Codex", "bin");
  if (bundledDirectory) {
    try {
      const versions = await readdir(bundledDirectory, { withFileTypes: true });
      const version = versions.find((entry) => entry.isDirectory());
      if (version) return join(bundledDirectory, version.name, "codex.exe");
    } catch {
      // Fall through to the PATH command below.
    }
  }
  return "codex";
}

function send(response, status, body) {
  response.writeHead(status, { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" });
  response.end(JSON.stringify(body));
}

function readJson(request) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    request.on("data", (chunk) => {
      size += chunk.length;
      if (size > maxBodyBytes) { reject(new Error("Request body is too large")); request.destroy(); return; }
      chunks.push(chunk);
    });
    request.on("end", () => {
      try { resolve(JSON.parse(Buffer.concat(chunks).toString("utf8"))); } catch { reject(new Error("Request body is not valid JSON")); }
    });
    request.on("error", reject);
  });
}

function finiteNumber(value) {
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
}

function probability(value) {
  const number = finiteNumber(value);
  if (number === null) return null;
  if (number >= 0 && number <= 1) return number;
  if (number > 1 && number <= 100) return number / 100;
  return null;
}

function percent(value) {
  return value === null || !Number.isFinite(value) ? "未知" : `${Math.round(value * 100)}%`;
}

function signedPercent(value) {
  return value === null || !Number.isFinite(value) ? "未知" : `${value >= 0 ? "+" : ""}${Math.round(value * 100)}pp`;
}

function cents(value) {
  return value === null || !Number.isFinite(value) ? "无报价" : `${Math.round(value * 100)}c`;
}

function text(value, fallback = "未说明") {
  return String(value || fallback).replace(/\s+/g, " ").trim().slice(0, 220);
}

function zonedTime(date, timeZone) {
  return new Intl.DateTimeFormat("en-CA", {
    timeZone,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
    timeZoneName: "short",
  }).format(date);
}

function hoursUntil(value, now) {
  const end = Date.parse(String(value || ""));
  if (!Number.isFinite(end)) return null;
  return Math.round(((end - now.getTime()) / 3600000) * 10) / 10;
}

const monthNumbers = new Map([
  ["january", 1], ["february", 2], ["march", 3], ["april", 4], ["may", 5], ["june", 6],
  ["july", 7], ["august", 8], ["september", 9], ["october", 10], ["november", 11], ["december", 12],
]);

function zonedDateTimeToUtc(year, month, day, hour, minute, timeZone) {
  const localAsUtc = Date.UTC(year, month - 1, day, hour, minute, 0);
  const offsetPart = new Intl.DateTimeFormat("en-US", {
    timeZone,
    timeZoneName: "longOffset",
  }).formatToParts(new Date(localAsUtc)).find((part) => part.type === "timeZoneName")?.value ?? "GMT";
  const match = offsetPart.match(/GMT([+-])(\d{1,2})(?::?(\d{2}))?/);
  if (!match) return new Date(localAsUtc);
  const sign = match[1] === "+" ? 1 : -1;
  const offsetMinutes = sign * (Number(match[2]) * 60 + Number(match[3] || 0));
  return new Date(localAsUtc - offsetMinutes * 60000);
}

function resolutionDeadline(market, now) {
  const question = String(market.question || "");
  const description = String(market.market_description || market.event_description || "");
  const match = question.match(/\bby\s+([A-Za-z]+)\s+(\d{1,2})(?:,\s*(\d{4}))?/i);
  if (match && /specified date,\s*11:59\s*PM\s*ET/i.test(description)) {
    const month = monthNumbers.get(match[1].toLowerCase());
    const day = Number(match[2]);
    const year = match[3] ? Number(match[3]) : now.getUTCFullYear();
    if (month && Number.isFinite(day) && Number.isFinite(year)) {
      return {
        source: "market_rules_11_59_pm_et",
        utc: zonedDateTimeToUtc(year, month, day, 23, 59, "America/New_York").toISOString(),
      };
    }
  }
  const end = Date.parse(String(market.ends_at || ""));
  return Number.isFinite(end) ? { source: "ends_at", utc: new Date(end).toISOString() } : { source: "unknown", utc: null };
}

function hoursUntilIso(value, now) {
  const end = Date.parse(String(value || ""));
  if (!Number.isFinite(end)) return null;
  return Math.round(((end - now.getTime()) / 3600000) * 10) / 10;
}

function parseJsonAnalysis(raw) {
  try {
    return JSON.parse(raw);
  } catch {
    const match = raw.match(/\{[\s\S]*\}/);
    if (!match) throw new Error("Codex did not return valid JSON analysis");
    return JSON.parse(match[0]);
  }
}

function executableAsk(market, side) {
  const normalized = String(side).toUpperCase();
  const direct = normalized === "YES" ? finiteNumber(market.yes_best_ask) : finiteNumber(market.no_best_ask);
  if (direct !== null) return direct;
  if (String(market.selected_side || "").toUpperCase() === normalized) return finiteNumber(market.best_ask);
  return null;
}

function marketHoursUntilEnd(market) {
  return hoursUntilIso(resolutionDeadline(market, new Date()).utc, new Date());
}

function timeWindowIssue(market, estimate) {
  const expected = marketHoursUntilEnd(market);
  const used = finiteNumber(estimate.remaining_hours_used);
  if (expected === null || used === null) return null;
  const difference = Math.abs(expected - used);
  if (difference <= 2) return null;
  return { expected, used, difference };
}

function compareWithHiddenPrices(market, estimate) {
  const low = probability(estimate.p_yes_low);
  const mid = probability(estimate.p_yes_mid) ?? (low !== null && probability(estimate.p_yes_high) !== null ? (low + probability(estimate.p_yes_high)) / 2 : null);
  const high = probability(estimate.p_yes_high);
  const yesAsk = executableAsk(market, "YES");
  const noAsk = executableAsk(market, "NO");
  const twoSidedAskSpread = yesAsk !== null && noAsk !== null ? yesAsk + noAsk - 1 : finiteNumber(market.two_sided_ask_spread);
  const timeIssue = timeWindowIssue(market, estimate);

  if (mid === null) {
    return { decision: "不交易", bestSide: "观望", entryPrice: null, confidence: 35, pYes: null, low, high, yesAsk, noAsk, yesEdge: null, noEdge: null, twoSidedAskSpread, timeIssue, reason: "盲估概率缺失，无法与隐藏盘口比较。" };
  }

  const yesEdge = yesAsk === null ? null : mid - yesAsk;
  const noEdge = noAsk === null ? null : (1 - mid) - noAsk;
  const candidates = [
    yesEdge === null ? null : { side: "YES", edge: yesEdge },
    noEdge === null ? null : { side: "NO", edge: noEdge },
  ].filter(Boolean).sort((a, b) => b.edge - a.edge);
  const best = candidates[0];
  const decision = timeIssue ? "不交易" : best && best.edge >= minTradeEdge ? `买 ${best.side}` : "不交易";
  const rangeWidth = low !== null && high !== null ? Math.max(0, high - low) : 0.35;
  const bestEdge = best?.edge ?? 0;
  const confidence = timeIssue ? 20 : Math.max(20, Math.min(92, Math.round(50 + bestEdge * 420 - rangeWidth * 45)));
  const entryPrice = best?.side === "YES" ? yesAsk : best?.side === "NO" ? noAsk : null;
  const reason = timeIssue
    ? `AI使用的剩余时间 ${timeIssue.used}h 与本地 ends_at ${timeIssue.expected}h 不一致，拦截交易建议。`
    : best
    ? best.edge >= minTradeEdge
      ? `${best.side} 的盲估中值减隐藏ask为 ${signedPercent(best.edge)}，超过 ${signedPercent(minTradeEdge)} 门槛。`
      : `最好的盲估中值减ask只有 ${signedPercent(best.edge)}，低于 ${signedPercent(minTradeEdge)} 门槛。`
    : "缺少可执行 ask，无法交易。";

  return { decision, bestSide: best?.side ?? "观望", entryPrice, confidence, pYes: mid, low, high, yesAsk, noAsk, yesEdge, noEdge, twoSidedAskSpread, timeIssue, reason };
}

function composeAnalysis(market, estimate) {
  const comparison = compareWithHiddenPrices(market, estimate);
  const range = comparison.low !== null && comparison.high !== null
    ? `${percent(comparison.low)}-${percent(comparison.high)}，中值${percent(comparison.pYes)}`
    : percent(comparison.pYes);
  const friction = comparison.twoSidedAskSpread === null ? "未知" : signedPercent(comparison.twoSidedAskSpread);
  const thesis = estimate.thesis
    ? text(estimate.thesis, "")
    : `YES：${text(estimate.yes_route, "")} NO：${text(estimate.no_route, "")} 证据：${text(estimate.evidence_and_counterevidence, "")}`;

  return [
    `最终建议：方向 ${comparison.decision}｜价格 ${cents(comparison.entryPrice)}｜信心评分 ${comparison.confidence}/100`,
    `核心分歧：${text(estimate.core_disagreement)}`,
    `判断依据：盲估P(YES) ${range}。${thesis}`,
    `执行条件：YES ${cents(comparison.yesAsk)} / NO ${cents(comparison.noAsk)}，两边ask价差 ${friction}；${comparison.reason}`,
  ].join("\n");
}

async function writeAnalysisLog(market, rawAnalysis, estimate, analysis) {
  const timestamp = new Date();
  const deadline = resolutionDeadline(market, timestamp);
  const day = timestamp.toISOString().slice(0, 10);
  const yesAsk = executableAsk(market, "YES");
  const noAsk = executableAsk(market, "NO");
  const record = {
    timestamp: timestamp.toISOString(),
    current_time_et: zonedTime(timestamp, "America/New_York"),
    resolution_deadline_utc: deadline.utc,
    resolution_deadline_source: deadline.source,
    hours_until_resolution_deadline: hoursUntilIso(deadline.utc, timestamp),
    hours_until_ends_at: hoursUntil(market.ends_at, timestamp),
    question: String(market.question || ""),
    event_title: String(market.event_title || ""),
    selected_side: String(market.selected_side || ""),
    selected_outcome: String(market.selected_outcome || ""),
    hidden_prices: {
      yes_ask: yesAsk,
      no_ask: noAsk,
      two_sided_ask_spread: yesAsk !== null && noAsk !== null ? yesAsk + noAsk - 1 : finiteNumber(market.two_sided_ask_spread),
    },
    estimate,
    raw_analysis: rawAnalysis,
    final_analysis: analysis,
  };
  await mkdir(analysisLogDirectory, { recursive: true });
  await appendFile(join(analysisLogDirectory, `${day}.jsonl`), `${JSON.stringify(record)}\n`, "utf8");
}

function analysisPrompt(market) {
  const now = new Date();
  const deadline = resolutionDeadline(market, now);
  const yesAsk = finiteNumber(market.yes_best_ask);
  const noAsk = finiteNumber(market.no_best_ask);
  const twoSidedAskSpread = yesAsk !== null && noAsk !== null ? yesAsk + noAsk - 1 : finiteNumber(market.two_sided_ask_spread);
  const context = JSON.stringify({
    current_time_utc: now.toISOString(),
    current_time_et: zonedTime(now, "America/New_York"),
    resolution_deadline_utc: deadline.utc,
    resolution_deadline_source: deadline.source,
    hours_until_resolution_deadline: hoursUntilIso(deadline.utc, now),
    hours_until_ends_at: hoursUntil(market.ends_at, now),
    question: String(market.question || "").slice(0, 1200),
    event_title: String(market.event_title || "").slice(0, 1200),
    market_description: String(market.market_description || "").slice(0, 5000),
    event_description: String(market.event_description || "").slice(0, 5000),
    resolution_source: String(market.resolution_source || "").slice(0, 1200),
    category: String(market.category || "").slice(0, 160),
    selected_side: String(market.selected_side || "").slice(0, 8),
    selected_outcome: String(market.selected_outcome || "").slice(0, 80),
    two_sided_ask_spread: twoSidedAskSpread,
    liquidity: Number(market.liquidity),
    volume: Number(market.volume),
    created_at: String(market.created_at || "").slice(0, 80),
    ends_at: String(market.ends_at || "").slice(0, 80),
    tags: Array.isArray(market.tags) ? market.tags.slice(0, 10).map(String) : [],
  });

  return `You are a rigorous prediction-market research analyst. Respond in Chinese. You must search the live web before estimating probability. Actively look for the latest developments after the market was created and near the current date; prioritize official sources, primary documents, court/government/company releases, and credible real-time reporting. Compare timestamps carefully, and distinguish old background from genuinely new information.

You are intentionally price-blind. The context does not include current YES/NO prices, executable asks, bids, or price history. Do not infer them, do not search for Polymarket prices, and do not recommend a trade. Your only market-microstructure input is two_sided_ask_spread, which is just execution friction.

Use current_time_utc/current_time_et and resolution_deadline_utc to reason about how much time remains. If hours_until_resolution_deadline is provided, use that exact value as the remaining time and copy it into remaining_hours_used. Do not use ends_at as the resolution deadline when resolution_deadline_source is market_rules_11_59_pm_et; in that case ends_at is only listing metadata.

Read market_description and event_description as resolution rules. If market_description conflicts with event_description, market_description controls. Estimate P(YES) from rules and evidence only. Use rough ranges, not fake precision. Unless the rules explicitly say pre-creation events count, do not treat events before created_at as already satisfying the market; mention them only as background or adjudication ambiguity. If a YES thesis depends mainly on a pre-creation event being counted, make that a conservative adjudication-risk path rather than the base case. If the thesis depends on an ambiguous already-occurred event, separate the already-qualified path from the future-event path.

Return only valid JSON, no markdown, using this schema:
{
  "p_yes_low": 0.0,
  "p_yes_mid": 0.0,
  "p_yes_high": 0.0,
  "remaining_hours_used": 0.0,
  "core_disagreement": "市场真正分歧",
  "thesis": "用2-3句合并说明YES/NO路径、最新证据、关键反证或会推翻估计的因素",
  "sources": ["https://...", "https://..."]
}

Market context:
${context}`;
}

async function codexAvailable() {
  const codexBin = await resolveCodexBin();
  return new Promise((resolve) => {
    let child;
    try { child = spawn(codexBin, ["--version"], { windowsHide: true, stdio: "ignore" }); } catch { resolve(false); return; }
    const timer = setTimeout(() => { child.kill(); resolve(false); }, 5000);
    child.on("error", () => { clearTimeout(timer); resolve(false); });
    child.on("exit", (code) => { clearTimeout(timer); resolve(code === 0); });
  });
}

async function runCodex(market) {
  if (!market || typeof market.question !== "string" || !market.question.trim()) throw new Error("Market question is required");
  const directory = await mkdtemp(join(tmpdir(), "polymarket-codex-"));
  const outputPath = join(directory, "analysis.txt");
  const codexBin = await resolveCodexBin();
  try {
    await new Promise((resolve, reject) => {
      const child = spawn(codexBin, ["exec", "--sandbox", "read-only", "--skip-git-repo-check", "--output-last-message", outputPath, analysisPrompt(market)], { windowsHide: true, stdio: ["ignore", "ignore", "pipe"] });
      let stderr = "";
      const timer = setTimeout(() => child.kill(), 150000);
      child.stderr.on("data", (chunk) => { stderr = `${stderr}${chunk}`.slice(-2000); });
      child.on("error", (error) => { clearTimeout(timer); reject(error); });
      child.on("exit", (code) => { clearTimeout(timer); if (code === 0) resolve(); else reject(new Error(stderr.trim() || `Codex exited with ${code ?? "unknown"}`)); });
    });
    const rawAnalysis = (await readFile(outputPath, "utf8")).trim();
    if (!rawAnalysis) throw new Error("Codex did not return an analysis");
    const estimate = parseJsonAnalysis(rawAnalysis);
    const analysis = composeAnalysis(market, estimate);
    await writeAnalysisLog(market, rawAnalysis, estimate, analysis);
    return analysis;
  } finally { await rm(directory, { recursive: true, force: true }); }
}

const server = createServer(async (request, response) => {
  const url = new URL(request.url || "/", `http://${host}:${port}`);
  if (request.method === "GET" && url.pathname === "/health") {
    const available = await codexAvailable();
    send(response, available ? 200 : 503, { available, provider: available ? "本机 Codex CLI" : null, error: available ? undefined : "无法启动本机 Codex CLI" });
    return;
  }
  if (request.method !== "POST" || url.pathname !== "/analyze") { send(response, 404, { error: "Not found" }); return; }
  try { const analysis = await runCodex(await readJson(request)); send(response, 200, { analysis, model: "本机 Codex CLI" }); }
  catch (error) { send(response, 502, { error: error instanceof Error ? error.message : "本机 Codex 分析失败" }); }
});

server.listen(port, host, () => console.log(`Codex bridge listening on http://${host}:${port}`));
