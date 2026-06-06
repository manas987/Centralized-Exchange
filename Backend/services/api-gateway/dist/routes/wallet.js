"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
const express_1 = require("express");
const auth_1 = require("../middlewares/auth");
const walletRouter = (0, express_1.Router)();
walletRouter.get("/", auth_1.authMiddleware, async (req, res) => {
    const user = req.user;
    try {
        const url = "http://localhost:4001/balance?id=" + user.userId;
        const response = await fetch(url);
        const data = await response.json();
        if (!data.wallets || Object.keys(data.wallets).length === 0) {
            const fallback = await fetch("http://localhost:4002/wallet/" + user.userId);
            const fallbackData = await fallback.json();
            return res.status(fallback.status).json(fallbackData);
        }
        res.json(data);
    }
    catch {
        res.status(500).json({
            error: "wallet service failed",
        });
    }
});
walletRouter.post("/deposit", auth_1.authMiddleware, async (req, res) => {
    const user = req.user;
    const { amount, asset } = req.body;
    try {
        const response = await fetch("http://localhost:4001/deposit", {
            method: "POST",
            headers: { "Content-type": "application/json" },
            body: JSON.stringify({
                userId: user.userId,
                asset,
                amount,
            }),
        });
        const data = await response.json();
        res.status(response.status).json(data);
    }
    catch {
        res.status(500).json({
            error: "wallet service failed",
        });
    }
});
exports.default = walletRouter;
