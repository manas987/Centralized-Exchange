import "dotenv/config";
import express from "express";

type Side = "BUY" | "SELL";

type BookLevel = {
  price: number;
  quantity: number;
};

type OrderBook = {
  symbol: string;
  bids: BookLevel[];
  asks: BookLevel[];
};

type WalletBalance = {
  available: number;
  locked: number;
};

type WalletMap = Record<string, WalletBalance>;

type MarketConfig = {
  symbol: string;
  base: string;
  mid: number;
  tickSize: number;
  orderSize: number;
  spreadBps: number;
  stepBps: number;
  driftBps: number;
  levels: number;
  buyBotId: number;
  sellBotId: number;
};

type MarketState = {
  mid: number;
  candle: number[];
  step: number;
  ticks: number;
  ordersPlaced: number;
  tradesAttempted: number;
  lastError?: string;
  lastTickAt?: string;
};

const app = express();
app.use(express.json());

const PORT = numberFromEnv("BOT_PORT", 4010);
const AUTH_URL = process.env.AUTH_SERVICE_URL ?? "http://localhost:4001";
const TRADING_URL = process.env.TRADING_SERVICE_URL ?? "http://localhost:4002";
const BOT_INTERVAL_MS = numberFromEnv("BOT_INTERVAL_MS", 250);
const BOT_START_DELAY_MS = numberFromEnv("BOT_START_DELAY_MS", 12_000);
const MID_REVERSION = numberFromEnv("BOT_MID_REVERSION", 0.05);
const VOLATILITY = numberFromEnv("BOT_VOLATILITY", 0.0012);
const GAP_SCALE = numberFromEnv("BOT_GAP_SCALE", 0.0002);
const WICK_SCALE = numberFromEnv("BOT_WICK_SCALE", 0.0008);
const TAKES_PER_TICK = numberFromEnv("BOT_TAKES_PER_TICK", 8);
const DUST = 1e-9;
const BOT_AUTOSTART = process.env.BOT_AUTOSTART !== "false";
const ENABLED_SYMBOLS = new Set(
  (process.env.BOT_SYMBOLS ?? "BTCUSD,ETHUSD,SOLUSD,XAUUSD,EURUSD")
    .split(",")
    .map((symbol) => symbol.trim().toUpperCase())
    .filter(Boolean),
);

const allMarkets: MarketConfig[] = [
  makeMarket("BTCUSD", "BTC", 68000, 10, 0.004, 14, 6, 10, 9101, 9102),
  makeMarket("ETHUSD", "ETH", 3500, 0.1, 0.05, 16, 7, 12, 9201, 9202),
  makeMarket("SOLUSD", "SOL", 160, 0.01, 1.5, 18, 8, 14, 9301, 9302),
  makeMarket("XAUUSD", "XAU", 2350, 0.1, 0.08, 12, 5, 8, 9401, 9402),
  makeMarket("EURUSD", "EUR", 1.08, 0.0001, 2000, 8, 4, 4, 9501, 9502),
];

const markets = allMarkets.filter((market) => ENABLED_SYMBOLS.has(market.symbol));
const states = new Map<string, MarketState>(
  markets.map((market) => [
    market.symbol,
    {
      mid: market.mid,
      candle: [],
      step: 0,
      ticks: 0,
      ordersPlaced: 0,
      tradesAttempted: 0,
    },
  ]),
);

let running = false;
let busy = false;
let warmedUp = false;
let interval: NodeJS.Timeout | null = null;

app.get("/status", (_, res) => {
  res.json({
    success: true,
    running,
    intervalMs: BOT_INTERVAL_MS,
    markets: markets.map((market) => ({
      ...market,
      state: states.get(market.symbol),
    })),
  });
});

app.post("/start", async (_, res) => {
  await startBot();
  res.json({ success: true, running });
});

app.post("/stop", (_, res) => {
  stopBot();
  res.json({ success: true, running });
});

app.post("/tick", async (_, res) => {
  await tick();
  res.json({ success: true, markets: Object.fromEntries(states) });
});

app.listen(PORT, () => {
  console.log(`Bot service running on ${PORT}`);
  if (BOT_AUTOSTART) {
    startBot().catch((err) => console.error("bot start failed", err));
  }
});

async function startBot() {
  if (running) return;

  if (!warmedUp) {
    await waitForServices();
    await fundBots();
    warmedUp = true;
  }

  running = true;

  await tick();
  interval = setInterval(() => {
    tick().catch((err) => console.error("bot tick failed", err));
  }, BOT_INTERVAL_MS);

  console.log("liquidity bot started");
}

function stopBot() {
  running = false;

  if (interval) {
    clearInterval(interval);
    interval = null;
  }
}

async function waitForServices() {
  await waitForEndpoint(`${AUTH_URL}/balance?id=0`);
  await waitForEndpoint(`${TRADING_URL}/order`);
  await sleep(BOT_START_DELAY_MS);
}

async function fundBots() {
  for (const market of markets) {
    await topUpMarket(market, true);
  }
}

async function tick() {
  if (busy) return;
  busy = true;

  try {
    await Promise.all(markets.map((market) => tickMarket(market)));
  } finally {
    busy = false;
  }
}

async function tickMarket(market: MarketConfig) {
  const state = states.get(market.symbol)!;

  try {
    state.ticks += 1;
    state.lastTickAt = new Date().toISOString();
    driftMid(market, state);

    if (state.ticks % 30 === 1) {
      await topUpMarket(market, false);
    }

    const book = await fetchOrderBook(market.symbol);
    await maintainDepth(market, state, book);

    await takeLiquidity(market, state, book);

    state.lastError = undefined;
  } catch (err) {
    state.lastError = err instanceof Error ? err.message : "bot tick failed";
  }
}

async function maintainDepth(
  market: MarketConfig,
  state: MarketState,
  book: OrderBook,
) {
  const band = market.stepBps * (market.levels + 2);
  const nearBids = book.bids.filter((level) => inBand(level.price, state.mid, -band, 0));
  const nearAsks = book.asks.filter((level) => inBand(level.price, state.mid, 0, band));
  const missingBids = Math.max(0, market.levels - nearBids.length);
  const missingAsks = Math.max(0, market.levels - nearAsks.length);

  const ladder = [];

  for (let index = 0; index < missingBids; index += 1) {
    const level = nearBids.length + index + 1;
    ladder.push({
      userId: market.buyBotId,
      symbol: market.symbol,
      side: "BUY" as Side,
      price: roundToTick(
        state.mid * (1 - (market.spreadBps / 2 + level * market.stepBps) / 10_000),
        market.tickSize,
      ),
      quantity: sizeForLevel(market, level),
    });
  }

  for (let index = 0; index < missingAsks; index += 1) {
    const level = nearAsks.length + index + 1;
    ladder.push({
      userId: market.sellBotId,
      symbol: market.symbol,
      side: "SELL" as Side,
      price: roundToTick(
        state.mid * (1 + (market.spreadBps / 2 + level * market.stepBps) / 10_000),
        market.tickSize,
      ),
      quantity: sizeForLevel(market, level),
    });
  }

  await Promise.all(ladder.map((order) => placeOrder(order)));
  state.ordersPlaced += ladder.length;
}

async function takeLiquidity(
  market: MarketConfig,
  state: MarketState,
  book: OrderBook,
) {
  const takes = [];

  for (let index = 0; index < TAKES_PER_TICK; index += 1) {
    const takeAsk = index % 2 === 0;
    const side = takeAsk ? book.asks : book.bids;
    const target = side[Math.floor(index / 2)];

    if (!target) continue;

    const desiredQuantity = market.orderSize * (0.35 + Math.random() * 0.8);
    const quantity = roundQuantity(Math.min(target.quantity, desiredQuantity));

    if (quantity <= DUST) continue;

    takes.push({
      userId: takeAsk ? market.buyBotId : market.sellBotId,
      symbol: market.symbol,
      side: (takeAsk ? "BUY" : "SELL") as Side,
      price: target.price,
      quantity,
    });
  }

  if (takes.length === 0) return;

  await Promise.all(takes.map((order) => placeOrder(order)));
  state.tradesAttempted += takes.length;
  state.ordersPlaced += takes.length;
}

async function placeOrder({
  price,
  quantity,
  side,
  symbol,
  userId,
}: {
  price: number;
  quantity: number;
  side: Side;
  symbol: string;
  userId: number;
}) {
  const response = await postJson(`${TRADING_URL}/order`, {
    user_id: userId,
    symbol,
    side,
    type: "LIMIT",
    price,
    quantity,
    qtytype: "COIN",
  });

  if (!response?.success) {
    throw new Error(response?.error ?? `order rejected for ${symbol}`);
  }
}

async function deposit(userId: number, asset: string, amount: number) {
  const response = await postJson(`${AUTH_URL}/deposit`, {
    userId,
    asset,
    amount,
  });

  if (response?.error) {
    throw new Error(response.error);
  }
}

async function topUpMarket(market: MarketConfig, waitForFunds: boolean) {
  const usdFloor = Math.max(250_000, market.mid * market.orderSize * 200);
  const baseFloor = Math.max(market.orderSize * 200, 100);
  const users = [market.buyBotId, market.sellBotId];

  for (const userId of users) {
    if (waitForFunds) {
      await ensureBalance(userId, "USD", usdFloor, usdFloor * 20);
      await ensureBalance(userId, market.base, baseFloor, baseFloor * 20);
    } else {
      const wallet = await fetchWallet(userId);
      if ((wallet.USD?.available ?? 0) < usdFloor) {
        await deposit(userId, "USD", usdFloor * 20);
      }
      if ((wallet[market.base]?.available ?? 0) < baseFloor) {
        await deposit(userId, market.base, baseFloor * 20);
      }
    }
  }
}

async function ensureBalance(
  userId: number,
  asset: string,
  minimumAvailable: number,
  depositAmount: number,
) {
  const deadline = Date.now() + 45_000;
  let nextDepositAt = 0;

  while (Date.now() < deadline) {
    const wallet = await fetchWallet(userId);
    if ((wallet[asset]?.available ?? 0) >= minimumAvailable) {
      return;
    }

    if (Date.now() >= nextDepositAt) {
      await deposit(userId, asset, depositAmount);
      nextDepositAt = Date.now() + 4_000;
    }

    await sleep(800);
  }

  throw new Error(`bot wallet ${userId} never funded with ${asset}`);
}

async function fetchWallet(userId: number): Promise<WalletMap> {
  const response = await fetch(`${TRADING_URL}/wallet/${userId}`);

  if (!response.ok) {
    throw new Error(`wallet unavailable for ${userId}`);
  }

  const payload = await response.json();
  return payload.wallets ?? {};
}

async function fetchOrderBook(symbol: string): Promise<OrderBook> {
  const response = await fetch(`${TRADING_URL}/orderbook/${symbol}`);

  if (!response.ok) {
    throw new Error(`orderbook unavailable for ${symbol}`);
  }

  const payload = await response.json();
  const orderbook = payload.orderbook ?? payload;

  return {
    symbol,
    bids: Array.isArray(orderbook.bids) ? orderbook.bids : [],
    asks: Array.isArray(orderbook.asks) ? orderbook.asks : [],
  };
}

async function postJson(url: string, body: unknown) {
  const response = await fetch(url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
    },
    body: JSON.stringify(body),
  });
  const payload = await response.json().catch(() => ({}));

  if (!response.ok) {
    throw new Error(payload?.error ?? `request failed: ${url}`);
  }

  return payload;
}

async function waitForEndpoint(url: string) {
  const deadline = Date.now() + 30_000;

  while (Date.now() < deadline) {
    try {
      const response = await fetch(url);
      if (response.ok) return;
    } catch {
      // service is still booting
    }

    await sleep(500);
  }

  throw new Error(`service did not become ready: ${url}`);
}

function gaussian() {
  const u = 1 - Math.random();
  const v = Math.random();
  return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * v);
}

function nextCandle(market: MarketConfig, state: MarketState) {
  const prevClose = state.mid;
  const pull = ((market.mid - prevClose) / market.mid) * MID_REVERSION;
  const close = prevClose * Math.exp(gaussian() * VOLATILITY) * (1 + pull);
  const open = prevClose * (1 + gaussian() * GAP_SCALE);

  const maxBody = Math.max(open, close);
  const minBody = Math.min(open, close);
  const high = maxBody * (1 + Math.abs(gaussian()) * WICK_SCALE);
  const low = minBody * (1 - Math.abs(gaussian()) * WICK_SCALE);

  const extremesFirst = Math.random() > 0.5 ? [high, low] : [low, high];
  return [open, extremesFirst[0], extremesFirst[1], close].map((price) =>
    roundToTick(Math.max(market.tickSize, price), market.tickSize),
  );
}

function driftMid(market: MarketConfig, state: MarketState) {
  if (state.step === 0) {
    state.candle = nextCandle(market, state);
  }

  state.mid = state.candle[state.step];
  state.step = (state.step + 1) % state.candle.length;
}

function sizeForLevel(market: MarketConfig, level: number) {
  const multiplier = 0.75 + Math.random() * 0.8 + level * 0.08;
  return roundQuantity(market.orderSize * multiplier);
}

function inBand(price: number, mid: number, minBps: number, maxBps: number) {
  const distanceBps = ((price - mid) / mid) * 10_000;
  return distanceBps >= minBps && distanceBps <= maxBps;
}

function roundToTick(value: number, tickSize: number) {
  return Number((Math.round(value / tickSize) * tickSize).toFixed(8));
}

function roundQuantity(value: number) {
  return Number(value.toFixed(8));
}

function makeMarket(
  symbol: string,
  base: string,
  mid: number,
  tickSize: number,
  orderSize: number,
  spreadBps: number,
  stepBps: number,
  driftBps: number,
  buyBotId: number,
  sellBotId: number,
): MarketConfig {
  return {
    symbol,
    base,
    mid,
    tickSize,
    orderSize,
    spreadBps,
    stepBps,
    driftBps,
    levels: 5,
    buyBotId,
    sellBotId,
  };
}

function numberFromEnv(name: string, fallback: number) {
  const value = Number(process.env[name]);
  return Number.isFinite(value) && value > 0 ? value : fallback;
}

function sleep(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
