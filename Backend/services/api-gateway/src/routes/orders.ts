import { Router } from "express";
import { authMiddleware } from "../middlewares/auth";

const orderRouter = Router();

const TRADING_SERVICE_URL = process.env.TRADING_SERVICE_URL ?? "http://localhost:4002";

orderRouter.post("/", authMiddleware, async (req, res) => {
  try {
    const user = (req as any).user;
    const response = await fetch(`${TRADING_SERVICE_URL}/order`, {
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
  } catch (err) {
    res.status(500).json({ error: "Trading service failed" });
  }
});
orderRouter.get("/", authMiddleware, async (req, res) => {
  try {
    const user = (req as any).user;
    const response = await fetch(`${TRADING_SERVICE_URL}/order`);

    const data = await response.json();

    if (Array.isArray(data.orders)) {
      return res.json({
        ...data,
        orders: data.orders.filter((order: any) => {
          const remaining = Number(order.quantity) - Number(order.filled ?? 0);

          return order.user_id === user.userId && remaining > 0.00000001;
        }),
      });
    }

    res.json(data);
  } catch (err) {
    res.status(500).json({ error: "Trading service failed" });
  }
});
orderRouter.get("/:orderId", async (req, res) => {
  try {
    const url = `${TRADING_SERVICE_URL}/order/` + req.params.orderId;

    const response = await fetch(url);

    const data = await response.json();

    res.json(data);
  } catch (err) {
    res.status(500).json({ error: "Trading service failed" });
  }
});

export default orderRouter;
