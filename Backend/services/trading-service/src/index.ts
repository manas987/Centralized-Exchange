import "dotenv/config";
import express from "express";
import { createProducer } from "../../../shared/kafka/producer";
import {
  kafka,
  createOrder,
  orders,
  publishWalletSnapshot,
  serializeLocalBook,
  serializeWallet,
} from "./memory";
import { balanceMiddleware } from "./bal_checker";

const app = express();
app.use(express.json());

const producertemp = createProducer(kafka);
console.log("producer ");

const publisher = async (topic: string, value: any) => {
  const producer = await producertemp;
  await producer.send({
    topic,
    value,
  });
};

app.post("/order", balanceMiddleware, async (req, res) => {
  const { user_id, symbol, side, type, price, quantity } = req.body;
  try {
    if (!symbol || !side || !type || quantity == null) {
      return res.json("input all fields pls");
    }

    const order = createOrder({
      user_id,
      symbol,
      side,
      type,
      price,
      quantity,
      locked_amount: req.body.locked_amount,
    });

    await publisher("orders_created", order);
    await publishWalletSnapshot(user_id);

    res.json({
      success: true,
      order,
    });
  } catch (err) {
    console.error(err);

    res.status(500).json({
      error: "Failed to create order",
    });
  }
});

app.get("/order", (req, res) => {
  res.json({
    success: true,
    orders: [...orders.values()],
  });
});

app.get("/order/:orderId", (req, res) => {
  const { orderId } = req.params;
  const order = orders.get(Number(orderId));

  if (!order) {
    return res.status(404).json({
      error: "order not found",
    });
  }

  res.json({
    success: true,
    order,
  });
});

app.get("/wallet/:userId", (req, res) => {
  res.json({
    success: true,
    wallets: serializeWallet(Number(req.params.userId)),
  });
});

app.get("/orderbook/:symbol", (req, res) => {
  res.json({
    success: true,
    orderbook: serializeLocalBook(req.params.symbol),
  });
});

app.listen(4002, () => {
  console.log("Trading service running on 4002");
});
