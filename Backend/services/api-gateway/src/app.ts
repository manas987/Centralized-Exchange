import express from "express";
import orderRouter from "./routes/orders";
import authRouter from "./routes/auth";
import walletRouter from "./routes/wallet";
import marketRouter from "./routes/markets";
import botRouter from "./routes/bot";

const app = express();

app.use((req, res, next) => {
  res.header("Access-Control-Allow-Origin", process.env.CORS_ORIGIN ?? "http://localhost:5173");
  res.header("Access-Control-Allow-Headers", "Content-Type, token");
  res.header("Access-Control-Allow-Methods", "GET,POST,OPTIONS");

  if (req.method === "OPTIONS") {
    return res.sendStatus(204);
  }

  next();
});

app.use(express.json());

app.get("/health", (req, res) => {
  res.json({ status: "ok" });
});

app.use("/orders", orderRouter);
app.use("/auth", authRouter);
app.use("/wallet", walletRouter);
app.use("/markets", marketRouter);
app.use("/bot", botRouter);

export default app;
