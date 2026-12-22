import { Router } from "express";

const marketRouter = Router();

const markets = [
  { symbol: "BTCUSD", label: "BTC/USD", base: "BTC", quote: "USD" },
  { symbol: "ETHUSD", label: "ETH/USD", base: "ETH", quote: "USD" },
  { symbol: "SOLUSD", label: "SOL/USD", base: "SOL", quote: "USD" },
  { symbol: "XAUUSD", label: "XAU/USD", base: "XAU", quote: "USD" },
  { symbol: "EURUSD", label: "EUR/USD", base: "EUR", quote: "USD" },
];

const PERSISTENCE_SERVICE_URL = process.env.PERSISTENCE_SERVICE_URL ?? "http://localhost:4005";

marketRouter.get("/", (_, res) => {
  res.json({
    success: true,
    markets,
  });
});

marketRouter.get("/:symbol/orderbook", async (req, res) => {
  try {
    const response = await fetch(
      `${PERSISTENCE_SERVICE_URL}/snapshot/orderbook/` + req.params.symbol,
    );
    const data = await response.json();

    res.status(response.status).json(data);
  } catch {
    res.status(500).json({ error: "market data service failed" });
  }
});

marketRouter.get("/:symbol/candles", async (req, res) => {
  try {
    const interval = String(req.query.interval ?? "1s");
    const limit = req.query.limit ?? 500;
    const response = await fetch(
      `${PERSISTENCE_SERVICE_URL}/candles/${req.params.symbol}?interval=${interval}&limit=${limit}`,
    );
    const data = await response.json();

    res.status(response.status).json(data);
  } catch {
    res.status(500).json({ error: "candle service failed" });
  }
});

marketRouter.get("/:symbol/trades", async (req, res) => {
  try {
    const limit = req.query.limit ?? 200;
    const response = await fetch(
      `${PERSISTENCE_SERVICE_URL}/trades/${req.params.symbol}?limit=${limit}`,
    );
    const data = await response.json();

    res.status(response.status).json(data);
  } catch {
    res.status(500).json({ error: "trade history service failed" });
  }
});

export default marketRouter;
