"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
const express_1 = require("express");
const auth_1 = require("../middlewares/auth");
const orderRouter = (0, express_1.Router)();
orderRouter.post("/", auth_1.authMiddleware, async (req, res) => {
    try {
        const user = req.user;
        const response = await fetch("http://localhost:4002/order", {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
            },
            body: JSON.stringify({
                ...req.body,
                user_id: user.userId,
            }),
        });
        const data = await response.json();
        res.json(data);
    }
    catch (err) {
        res.status(500).json({ error: "Trading service failed" });
    }
});
orderRouter.get("/", auth_1.authMiddleware, async (req, res) => {
    try {
        const user = req.user;
        const response = await fetch("http://localhost:4002/order");
        const data = await response.json();
        if (Array.isArray(data.orders)) {
            return res.json({
                ...data,
                orders: data.orders.filter((order) => {
                    const remaining = Number(order.quantity) - Number(order.filled ?? 0);
                    return order.user_id === user.userId && remaining > 0.00000001;
                }),
            });
        }
        res.json(data);
    }
    catch (err) {
        res.status(500).json({ error: "Trading service failed" });
    }
});
orderRouter.get("/:orderId", async (req, res) => {
    try {
        const url = "http://localhost:4002/order/" + req.params.orderId;
        const response = await fetch(url);
        const data = await response.json();
        res.json(data);
    }
    catch (err) {
        res.status(500).json({ error: "Trading service failed" });
    }
});
exports.default = orderRouter;
