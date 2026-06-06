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
const BOT_INTERVAL_MS = numberFromEnv("BOT_INTERVAL_MS", 1600);
const BOT_START_DELAY_MS = numberFromEnv("BOT_START_DELAY_MS", 12_000);
const BOT_AUTOSTART = process.env.BOT_AUTOSTART !== "false";
const ENABLED_SYMBOLS = new Set(
  (process.env.BOT_SYMBOLS ?? "BTCUSD,ETHUSD,SOLUSD,XAUUSD,EURUSD")
    .split(",")
    .map((symbol) => symbol.trim().toUpperCase())
    .filter(Boolean),
);

const allMarkets: MarketConfig[] = [
  makeMarket("BTCUSD", "BTC", 68000, 1, 0.004, 14, 6, 10, 9101, 9102),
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
      ticks: 0,
      ordersPlaced: 0,
      tradesAttempted: 0,
    },
  ]),
);

let running = false;
let busy = false;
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

  await waitForServices();
  await fundBots();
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
    for (const market of markets) {
      await tickMarket(market);
    }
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

    if (state.ticks % 2 === 0) {
      await takeLiquidity(market, state, book);
    }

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

  for (let index = 0; index < missingBids; index += 1) {
    const level = nearBids.length + index + 1;
    const price = roundToTick(
      state.mid * (1 - (market.spreadBps / 2 + level * market.stepBps) / 10_000),
      market.tickSize,
    );

    await placeOrder({
      userId: market.buyBotId,
      symbol: market.symbol,
      side: "BUY",
      price,
      quantity: sizeForLevel(market, level),
    });
    state.ordersPlaced += 1;
  }

  for (let index = 0; index < missingAsks; index += 1) {
    const level = nearAsks.length + index + 1;
    const price = roundToTick(
      state.mid * (1 + (market.spreadBps / 2 + level * market.stepBps) / 10_000),
      market.tickSize,
    );

    await placeOrder({
      userId: market.sellBotId,
      symbol: market.symbol,
      side: "SELL",
      price,
      quantity: sizeForLevel(market, level),
    });
    state.ordersPlaced += 1;
  }
}

async function takeLiquidity(
  market: MarketConfig,
  state: MarketState,
  book: OrderBook,
) {
  const takeAsk = Math.random() > 0.5;
  const target = takeAsk ? book.asks[0] : book.bids[0];

  if (!target) return;

  const desiredQuantity = market.orderSize * (0.35 + Math.random() * 0.8);
  const quantity = roundQuantity(Math.min(target.quantity, desiredQuantity));

  if (quantity <= 0) return;

  await placeOrder({
    userId: takeAsk ? market.buyBotId : market.sellBotId,
    symbol: market.symbol,
    side: takeAsk ? "BUY" : "SELL",
    price: target.price,
    quantity,
  });

  state.tradesAttempted += 1;
  state.ordersPlaced += 1;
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

function driftMid(market: MarketConfig, state: MarketState) {
  const drift = ((Math.random() - 0.5) * 2 * market.driftBps) / 10_000;
  state.mid = roundToTick(Math.max(market.tickSize, state.mid * (1 + drift)), market.tickSize);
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
