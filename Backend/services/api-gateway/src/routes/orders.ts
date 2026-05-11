import { Router } from "express";
import { authMiddleware } from "../middlewares/auth";

const orderRouter = Router();

orderRouter.post("/", authMiddleware, async (req, res) => {
  try {
    const response = await fetch("http://localhost:4002/order", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
      },
      body: JSON.stringify(req.body),
    });

    const data = await response.json();

    res.json(data);
  } catch (err) {
    res.status(500).json({ error: "Trading service failed" });
  }
});
orderRouter.get("/", authMiddleware, async (req, res) => {
  try {
    const response = await fetch("http://localhost:4002/orders");

    const data = await response.json();

    res.json(data);
  } catch (err) {
    res.status(500).json({ error: "Trading service failed" });
  }
});
orderRouter.get("/:orderId", async (req, res) => {
  try {
    const url = "http://localhost:4002/order/" + req.params.orderId;

    const response = await fetch(url);

    const data = await response.json();

    res.json(data);
  } catch (err) {
    res.status(500).json({ error: "Trading service failed" });
  }
});

export default orderRouter;
