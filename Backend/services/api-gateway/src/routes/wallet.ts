import { Router } from "express";
import { authMiddleware } from "../middlewares/auth";

const walletRouter = Router();

walletRouter.get("/", authMiddleware, async (req, res) => {
  const user = (req as any).user;

  try {
    const url = "http://localhost:4001/balance?id=" + user.userId;

    const response = await fetch(url);

    const data = await response.json();

    res.json(data);
  } catch {
    res.status(500).json({
      error: "wallet service failed",
    });
  }
});

walletRouter.post("/deposit", authMiddleware, async (req, res) => {
  const user = (req as any).user;
  const { amount } = req.body;

  const response = await fetch("http://localhost:4001/depostie", {
    method: "POST",
    headers: { "Content-type": "application/json" },
    body: JSON.stringify({
      userId: user.userId,
      amount,
    }),
  });
  
  const data = await response.json();

  res.status(response.status).json(data);
});

export default walletRouter;
