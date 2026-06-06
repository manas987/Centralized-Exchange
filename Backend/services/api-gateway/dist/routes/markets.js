"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
const express_1 = require("express");
const marketRouter = (0, express_1.Router)();
const markets = [
    { symbol: "BTCUSD", label: "BTC/USD", base: "BTC", quote: "USD" },
    { symbol: "ETHUSD", label: "ETH/USD", base: "ETH", quote: "USD" },
    { symbol: "SOLUSD", label: "SOL/USD", base: "SOL", quote: "USD" },
    { symbol: "XAUUSD", label: "XAU/USD", base: "XAU", quote: "USD" },
    { symbol: "EURUSD", label: "EUR/USD", base: "EUR", quote: "USD" },
];
marketRouter.get("/", (_, res) => {
    res.json({
        success: true,
        markets,
    });
});
marketRouter.get("/:symbol/orderbook", async (req, res) => {
    try {
        const response = await fetch("http://localhost:4005/snapshot/orderbook/" + req.params.symbol);
        const data = await response.json();
        res.status(response.status).json(data);
    }
    catch {
        res.status(500).json({ error: "market data service failed" });
    }
});
marketRouter.get("/:symbol/trades", async (req, res) => {
    try {
        const limit = req.query.limit ?? 200;
        const response = await fetch(`http://localhost:4005/trades/${req.params.symbol}?limit=${limit}`);
        const data = await response.json();
        res.status(response.status).json(data);
    }
    catch {
        res.status(500).json({ error: "trade history service failed" });
    }
});
exports.default = marketRouter;
