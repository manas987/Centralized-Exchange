import { Router } from "express";

const botRouter = Router();

const BOT_SERVICE_URL = process.env.BOT_SERVICE_URL ?? "http://localhost:4010";

async function forward(path: string, method: "GET" | "POST") {
  const response = await fetch(`${BOT_SERVICE_URL}${path}`, { method });
  return { status: response.status, data: await response.json() };
}

botRouter.get("/status", async (_, res) => {
  try {
    const { status, data } = await forward("/status", "GET");
    res.status(status).json(data);
  } catch {
    res.status(500).json({ error: "bot service unavailable" });
  }
});

botRouter.post("/start", async (_, res) => {
  try {
    const { status, data } = await forward("/start", "POST");
    res.status(status).json(data);
  } catch {
    res.status(500).json({ error: "bot service unavailable" });
  }
});

botRouter.post("/stop", async (_, res) => {
  try {
    const { status, data } = await forward("/stop", "POST");
    res.status(status).json(data);
  } catch {
    res.status(500).json({ error: "bot service unavailable" });
  }
});

export default botRouter;
