import { mkdir, writeFile } from "node:fs/promises";
import { spawnSync } from "node:child_process";
import { resolve } from "node:path";

const root = resolve(new URL("..", import.meta.url).pathname);
const assetsDir = resolve(root, "docs/assets");
const tempDir = resolve(root, ".runtime/readme-screenshots");

const chromium =
  process.env.CHROMIUM_PATH ||
  ["/opt/homebrew/bin/chromium", "/usr/bin/chromium", "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"].find(
    (path) => spawnSync("test", ["-x", path]).status === 0,
  );

if (!chromium) {
  throw new Error("Chromium was not found. Set CHROMIUM_PATH to a Chromium or Chrome binary.");
}

const baseCss = `
  :root {
    --bg: #071015;
    --panel: #0c191f;
    --panel2: #101f27;
    --line: #203742;
    --text: #d9e8eb;
    --muted: #7f99a2;
    --teal: #58dcc4;
    --red: #ff8fa0;
    --yellow: #ffd37a;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    background: radial-gradient(circle at 20% 0%, #10262d 0, #071015 38%, #071015 100%);
    color: var(--text);
    font-family: Arial, Helvetica, sans-serif;
  }
  .shell { min-height: 100vh; padding: 18px 22px 26px; }
  .topbar {
    height: 58px;
    border: 1px solid var(--line);
    background: #091419;
    display: flex;
    align-items: center;
    gap: 14px;
    padding: 0 16px;
  }
  .brand { display: flex; align-items: center; gap: 10px; font-weight: 900; }
  .mark { width: 30px; height: 30px; border-radius: 6px; background: var(--teal); color: #05211d; display: grid; place-items: center; }
  .brand small { color: var(--muted); font-weight: 800; }
  .status { margin-left: auto; color: #9feee0; font-size: 12px; font-weight: 900; display: flex; align-items: center; gap: 8px; }
  .status i { width: 8px; height: 8px; background: var(--teal); border-radius: 50%; box-shadow: 0 0 14px var(--teal); }
  .metrics { display: grid; grid-template-columns: repeat(6, 1fr); border: 1px solid var(--line); border-top: 0; }
  .metrics div { min-height: 78px; padding: 14px 16px; border-left: 1px solid var(--line); }
  .metrics div:first-child { border-left: 0; background: #102a23; }
  .metrics div:nth-child(2) { background: #10212b; }
  .metrics div:nth-child(3) { background: #202618; }
  .metrics div:nth-child(4) { background: #251c2d; }
  .metrics div:nth-child(5) { background: #2d1b24; }
  .metrics div:nth-child(6) { background: #18242d; }
  .metrics span, .label { display: block; color: #9eb3b9; font-size: 10px; font-weight: 900; text-transform: uppercase; letter-spacing: .04em; }
  .metrics strong { display: block; margin-top: 6px; font-size: 22px; }
  .positive { color: var(--teal) !important; }
  .negative { color: var(--red) !important; }
  .deck { margin-top: 16px; border: 1px solid var(--line); background: #0a171c; display: grid; grid-template-columns: 1.2fr 1.7fr .9fr; }
  .round { display: flex; align-items: center; gap: 14px; padding: 12px 16px; border-right: 1px solid var(--line); }
  .dial { width: 54px; height: 54px; border-radius: 50%; display: grid; place-items: center; background: radial-gradient(circle at center,#0a171c 59%,transparent 60%), conic-gradient(var(--teal) 64%,#1c3038 0); font-size: 12px; font-weight: 900; }
  .matrix { display: grid; grid-template-columns: repeat(4, 1fr); }
  .matrix div { padding: 13px 14px; border-right: 1px solid var(--line); }
  .matrix strong { display: block; margin-top: 6px; font-size: 13px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .controls { display: flex; align-items: center; gap: 8px; padding: 12px; }
  .button { height: 34px; border-radius: 4px; border: 1px solid #46cbb5; background: var(--teal); color: #06231f; padding: 0 12px; font-size: 12px; font-weight: 900; display: grid; place-items: center; }
  .button.alt { background: #0a151b; color: #b7cbd0; border-color: var(--line); }
  .content { display: grid; grid-template-columns: minmax(0, 1fr) 330px; gap: 16px; margin-top: 16px; }
  .panel, .side { border: 1px solid var(--line); background: var(--panel); }
  .section-title { height: 60px; border-bottom: 1px solid var(--line); display: flex; align-items: center; justify-content: space-between; padding: 0 16px; }
  .section-title h2 { margin: 4px 0 0; font-size: 15px; }
  .market-grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 10px; padding: 12px; }
  .card { min-height: 248px; padding: 13px; border: 1px solid #1d3942; border-radius: 6px; background: linear-gradient(180deg, #0a1920, #08141a); }
  .card-head { display: flex; align-items: center; justify-content: space-between; }
  .card-head strong { font-size: 22px; }
  .health { border: 1px solid #287a68; color: #79e0c5; background: #10352d; padding: 4px 6px; font-size: 10px; font-weight: 900; }
  .quotes { display: grid; grid-template-columns: 1fr 1fr; gap: 8px; margin-top: 12px; }
  .quote { min-height: 84px; padding: 10px; border: 1px solid #286459; background: #08231f; }
  .quote.no { border-color: #693240; background: #211018; }
  .quote span { color: #92aeb6; font-size: 10px; font-weight: 900; }
  .quote b { display: block; margin-top: 4px; font-size: 34px; line-height: 1; }
  .bars { margin-top: 13px; display: grid; gap: 9px; }
  .bar { height: 10px; background: #371c29; position: relative; overflow: hidden; }
  .bar i { position: absolute; inset: 0 auto 0 0; background: var(--teal); }
  .mini { margin-top: 12px; display: grid; grid-template-columns: 1fr 1fr; gap: 8px; }
  .mini div { border: 1px solid #263f49; padding: 9px; font-size: 11px; }
  .mini b { float: right; }
  table { width: 100%; border-collapse: collapse; }
  th, td { height: 38px; border-top: 1px solid #1a2d35; padding: 0 14px; text-align: left; font-size: 12px; }
  th { color: #78909a; background: #0a161c; font-size: 10px; text-transform: uppercase; }
  .pill { border: 1px solid #246b60; background: #10312d; color: #83e4d0; padding: 4px 7px; font-size: 10px; font-weight: 900; }
  .pill.down { border-color: #873849; background: #2d101b; color: #ff9baa; }
  .event { padding: 13px 14px; border-bottom: 1px solid #1a2d35; }
  .event time { color: #6d838a; font-size: 10px; }
  .event strong { display: block; margin-top: 4px; font-size: 11px; text-transform: uppercase; }
  .event p { color: #839aa1; margin: 6px 0 0; font-size: 11px; line-height: 1.45; }
`;

function card(asset, yes, no, model, width, ev, trend, health = "WS 0.4s") {
  return `
    <article class="card">
      <div class="card-head"><strong>${asset}</strong><span class="health">${health}</span></div>
      <div class="quotes">
        <div class="quote"><span>YES</span><b>${yes}c</b><span>bid ${Math.max(yes - 1, 1)}c</span></div>
        <div class="quote no"><span>NO</span><b>${no}c</b><span>bid ${Math.max(no - 1, 1)}c</span></div>
      </div>
      <div class="bars">
        <span class="label">Market vs model</span>
        <div class="bar"><i style="width:${width}%"></i></div>
        <div class="bar"><i style="width:${model}%"></i></div>
      </div>
      <div class="mini">
        <div><span class="label">EV</span><b class="${ev >= 0 ? "positive" : "negative"}">${ev > 0 ? "+" : ""}${ev}c</b></div>
        <div><span class="label">60s move</span><b class="${trend >= 0 ? "positive" : "negative"}">${trend > 0 ? "+" : ""}${trend} bp</b></div>
      </div>
    </article>
  `;
}

const dashboard = `
<!doctype html><html><head><meta charset="utf-8"><style>${baseCss}</style></head>
<body><main class="shell">
  <header class="topbar"><div class="brand"><div class="mark">P</div><div>Poly Pulse Trader <small>5m crypto markets</small></div></div><div class="status"><i></i>demo paper session</div></header>
  <section class="metrics">
    <div><span>Account equity</span><strong class="positive">$1,248.20</strong></div>
    <div><span>Position value</span><strong>$184.75</strong></div>
    <div><span>Open positions</span><strong>12</strong></div>
    <div><span>Today volume</span><strong>$326.40</strong></div>
    <div><span>Settled P/L</span><strong class="positive">+$18.72</strong></div>
    <div><span>Redeemed</span><strong>$42.00</strong></div>
  </section>
  <section class="deck">
    <div class="round"><div class="dial">3:12</div><div><span class="label">Binance target model</span><strong>BTC · ETH · SOL · XRP</strong></div></div>
    <div class="matrix"><div><span class="label">lead time</span><strong>BTC 2.1s · ETH 1.8s</strong></div><div><span class="label">mode</span><strong class="positive">paper only</strong></div><div><span class="label">session P/L</span><strong class="positive">+$4.86</strong></div><div><span class="label">price feed</span><strong class="positive">healthy</strong></div></div>
    <div class="controls"><div class="button">Start</div><div class="button alt">Scan</div><div class="button alt">Proxy off</div></div>
  </section>
  <section class="content">
    <div class="panel">
      <div class="section-title"><div><span class="label">Live features</span><h2>Four equal market cards</h2></div><span class="label">demo data</span></div>
      <div class="market-grid">
        ${card("BTC", 58, 43, 63, 58, 5, 7.2)}
        ${card("ETH", 51, 50, 56, 51, 4, 3.8)}
        ${card("SOL", 37, 64, 33, 37, -3, -8.4, "BOOK 0.8s")}
        ${card("XRP", 69, 32, 74, 69, 5, 11.1)}
      </div>
      <div class="section-title"><div><span class="label">Orders</span><h2>Current and previous round</h2></div><span class="label">settlement-aware</span></div>
      <table><thead><tr><th>Market</th><th>Side</th><th>Price</th><th>Fill</th><th>Status</th><th>P/L</th></tr></thead>
        <tbody>
          <tr><td>BTC 5m</td><td><span class="pill">UP</span></td><td>58c</td><td>57.8c</td><td>filled</td><td class="positive">+$2.11</td></tr>
          <tr><td>SOL 5m</td><td><span class="pill down">DOWN</span></td><td>64c</td><td>63.7c</td><td>filled</td><td class="negative">-$1.85</td></tr>
          <tr><td>XRP 5m</td><td><span class="pill">UP</span></td><td>69c</td><td>68.9c</td><td>paper</td><td>$0.00</td></tr>
        </tbody></table>
    </div>
    <aside class="side"><div class="section-title"><div><span class="label">Audit log</span><h2>Decision trace</h2></div></div>
      <div class="event"><time>12:45:03</time><strong>signal passed</strong><p>BTC UP: model 63% vs market 58%, Binance move agrees with 60s and 180s momentum.</p></div>
      <div class="event"><time>12:45:04</time><strong>order filled</strong><p>GTC order matched at 57.8c; online settlement will update realized P/L.</p></div>
      <div class="event"><time>12:46:11</time><strong>signal rejected</strong><p>ETH skipped because EV was below threshold after spread and latency checks.</p></div>
    </aside>
  </section>
</main></body></html>`;

const prices = `
<!doctype html><html><head><meta charset="utf-8"><style>${baseCss}
  .price-shell { padding: 22px; min-height: 100vh; }
  .chart-panel { margin-top: 16px; border: 1px solid var(--line); background: #0b171d; padding: 18px; }
  .tabs { display: flex; gap: 8px; margin-left: auto; }
  .tab { border: 1px solid var(--line); padding: 8px 12px; color: #a8bcc2; font-weight: 900; font-size: 12px; }
  .tab.active { background: #10352d; color: var(--teal); border-color: #287a68; }
  svg { width: 100%; height: 530px; display: block; }
  .legend { display: flex; gap: 18px; margin-top: 14px; color: #9db1b7; font-size: 12px; font-weight: 900; }
  .dot { width: 9px; height: 9px; display: inline-block; margin-right: 6px; background: var(--teal); }
  .dot.b { background: var(--red); }
</style></head>
<body><main class="price-shell">
  <header class="topbar"><div class="brand"><div class="mark">P</div><div>Price Lead Lab <small>Binance vs Chainlink</small></div></div><div class="tabs"><div class="tab active">BTC</div><div class="tab">ETH</div><div class="tab">SOL</div><div class="tab">XRP</div></div></header>
  <section class="metrics">
    <div><span>Asset</span><strong>BTC</strong></div><div><span>Binance</span><strong class="positive">121,824.6</strong></div><div><span>Chainlink</span><strong>121,819.1</strong></div><div><span>Lead estimate</span><strong class="positive">2.1s</strong></div><div><span>Samples</span><strong>3,840</strong></div><div><span>Health</span><strong class="positive">Live</strong></div>
  </section>
  <section class="chart-panel">
    <div class="section-title"><div><span class="label">Real-time comparison</span><h2>Two-source price trace</h2></div><span class="label">demo data · last 5m</span></div>
    <svg viewBox="0 0 1240 530" preserveAspectRatio="none">
      <rect x="0" y="0" width="1240" height="530" fill="#081319"/>
      ${Array.from({ length: 7 }, (_, i) => `<line x1="50" x2="1200" y1="${70 + i * 64}" y2="${70 + i * 64}" stroke="#18313a" stroke-width="1"/>`).join("")}
      ${Array.from({ length: 11 }, (_, i) => `<line x1="${70 + i * 110}" x2="${70 + i * 110}" y1="40" y2="470" stroke="#122832" stroke-width="1"/>`).join("")}
      <polyline fill="none" stroke="#58dcc4" stroke-width="4" points="50,360 130,352 210,338 290,330 370,292 450,286 530,244 610,236 690,208 770,204 850,160 930,150 1010,132 1090,104 1200,96"/>
      <polyline fill="none" stroke="#ff8fa0" stroke-width="4" opacity=".9" points="50,369 130,360 210,347 290,342 370,304 450,300 530,259 610,248 690,224 770,217 850,176 930,168 1010,148 1090,122 1200,110"/>
      <circle cx="1200" cy="96" r="7" fill="#58dcc4"/><circle cx="1200" cy="110" r="7" fill="#ff8fa0"/>
      <text x="54" y="505" fill="#7f99a2" font-size="14">-5m</text><text x="1130" y="505" fill="#7f99a2" font-size="14">now</text>
    </svg>
    <div class="legend"><span><i class="dot"></i>Binance spot</span><span><i class="dot b"></i>Chainlink/reference</span><span class="positive">Estimated Binance lead: 2.1s</span></div>
  </section>
</main></body></html>`;

const mobile = `
<!doctype html><html><head><meta charset="utf-8"><style>${baseCss}
  .shell { padding: 10px; }
  .topbar { height: 48px; padding: 0 10px; }
  .brand small, .metrics, .deck { display: none; }
  .content { display: block; margin-top: 10px; }
  .market-grid { grid-template-columns: 1fr; padding: 10px; gap: 8px; }
  .card { min-height: 118px; padding: 10px; }
  .quotes { grid-template-columns: 1fr 1fr; margin-top: 8px; }
  .quote { min-height: 58px; padding: 7px; }
  .quote b { font-size: 24px; }
  .bars, .mini, .side, table, .panel .section-title:nth-of-type(n+2) { display: none; }
  .section-title { height: 48px; padding: 0 12px; }
  .content { grid-template-columns: 1fr; }
</style></head><body><main class="shell">
  <header class="topbar"><div class="brand"><div class="mark">P</div><div>Poly Pulse</div></div><div class="status"><i></i>paper</div></header>
  <section class="content"><div class="panel"><div class="section-title"><div><span class="label">mobile</span><h2>Compact market cards</h2></div></div>
    <div class="market-grid">
      ${card("BTC", 58, 43, 63, 58, 5, 7.2)}
      ${card("ETH", 51, 50, 56, 51, 4, 3.8)}
      ${card("SOL", 37, 64, 33, 37, -3, -8.4, "BOOK")}
      ${card("XRP", 69, 32, 74, 69, 5, 11.1)}
    </div>
  </div></section>
</main></body></html>`;

const pages = [
  { name: "dashboard-overview", html: dashboard, size: "1440,980" },
  { name: "price-comparison", html: prices, size: "1440,860" },
  { name: "mobile-dashboard", html: mobile, size: "430,920" },
];

await mkdir(assetsDir, { recursive: true });
await mkdir(tempDir, { recursive: true });

for (const page of pages) {
  const htmlPath = resolve(tempDir, `${page.name}.html`);
  const pngPath = resolve(assetsDir, `${page.name}.png`);
  await writeFile(htmlPath, page.html);
  const result = spawnSync(
    chromium,
    [
      "--headless=new",
      "--disable-gpu",
      "--hide-scrollbars",
      `--window-size=${page.size}`,
      `--screenshot=${pngPath}`,
      `file://${htmlPath}`,
    ],
    { stdio: "inherit" },
  );
  if (result.status !== 0) {
    throw new Error(`Failed to capture ${page.name}`);
  }
  console.log(`wrote ${pngPath}`);
}
