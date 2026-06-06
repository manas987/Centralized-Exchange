import { Router } from "express";
import { authMiddleware } from "../middlewares/auth";

const walletRouter = Router();

const AUTH_SERVICE_URL = process.env.AUTH_SERVICE_URL ?? "http://localhost:4001";
const TRADING_SERVICE_URL = process.env.TRADING_SERVICE_URL ?? "http://localhost:4002";

walletRouter.get("/", authMiddleware, async (req, res) => {
  const user = (req as any).user;

  try {
    const url = `${AUTH_SERVICE_URL}/balance?id=` + user.userId;

    const response = await fetch(url);

    const data = await response.json();

    if (!data.wallets || Object.keys(data.wallets).length === 0) {
      const fallback = await fetch(`${TRADING_SERVICE_URL}/wallet/` + user.userId);
      const fallbackData = await fallback.json();
      return res.status(fallback.status).json(fallbackData);
    }

    res.json(data);
  } catch {
    res.status(500).json({
      error: "wallet service failed",
    });
  }
});

walletRouter.post("/deposit", authMiddleware, async (req, res) => {
  const user = (req as any).user;
  const { amount, asset } = req.body;

  try {
    const response = await fetch(`${AUTH_SERVICE_URL}/deposit`, {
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
  } catch {
    res.status(500).json({
      error: "wallet service failed",
    });
  }
});

export default walletRouter;
