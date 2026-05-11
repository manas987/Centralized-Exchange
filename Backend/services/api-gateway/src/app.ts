import express from "express";
import orderRouter from "./routes/orders";
import authRouter from "./routes/auth";
import walletRouter from "./routes/wallet";

const app = express();

app.use(express.json());

app.get("/health", (req, res) => {
  res.json({ status: "ok" });
});

app.use("/orders", orderRouter);
app.use("/auth", authRouter);
app.use("/wallet", walletRouter);

export default app;
