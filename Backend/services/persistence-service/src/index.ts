import { createKafka } from "../../../shared/kafka/index";
import { createConsumer } from "../../../shared/kafka/consumer";
import { engineorderbook, enginewallet, offsets } from "./engine";
import express from "express";
import { serializeOrderbooks, serializeWallets } from "./engine";
import { recoverOrderbooks, recoverWallets } from "./engine";
import { createClient } from "redis";
import { Pool } from "pg";

export const timescalePool = new Pool({
  host: "localhost",
  port: 5433,
  user: "user",
  password: "password",
  database: "marketdata",
});

const app = express();

const pub = createClient({
  url: "redis://localhost:6379",
});

app.get("/snapshot/orderbooks", (_, res) => {
  res.json(serializeOrderbooks());
});

app.get("/snapshot/wallets", (_, res) => {
  res.json(serializeWallets());
});

app.listen(4005, () => {
  console.log("Persistence service running on 4005");
});

async function start() {
  await pub.connect();
  const kafka = createKafka("persistence-service");
  await createConsumer({
    kafka,
    groupId: "persistence-group",
    topic: "order_completed",

    seekOffset:
      offsets.recoveredOrderbook > 0
        ? String(offsets.recoveredOrderbook + 1)
        : undefined,

    onMessage: async ({ value, message }: any) => {
      const { symbol, bigDeltaBids, bigDeltaAsks, delta } = value;
      await engineorderbook(symbol, bigDeltaBids, bigDeltaAsks);
      if (delta.trades.length > 0) {
        for (const trade of delta.trades) {
          await timescalePool.query(
            `
      INSERT INTO trades
      (
        time,
        symbol,
        price,
        quantity,
      )
      VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
      `,
            [trade.created_at, trade.symbol, trade.price, trade.quantity],
          );
        }
      }
      await pub.publish(
        `orderbook.${symbol}`,
        JSON.stringify({
          type: "ORDERBOOK_UPDATE",
          symbol,
          delta,
        }),
      );

      if (delta.trades.length > 0) {
        await pub.publish(
          `trades.${symbol}`,
          JSON.stringify({
            type: "TRADE_UPDATE",
            symbol,
            trades: delta.trades,
          }),
        );
      }
      offsets.latestOrderbook = Number(message.offset);
    },
  });

  await createConsumer({
    kafka,
    groupId: "wallet_snapshot_group",
    topic: "wallet_snapshot",

    seekOffset:
      offsets.recoveredWallet > 0
        ? String(offsets.recoveredWallet + 1)
        : undefined,

    onMessage: async ({ value, message }: any) => {
      const { userId, wallets } = value;
      enginewallet(userId, wallets);
      await pub.publish(
        `wallet.${userId}`,
        JSON.stringify({
          type: "WALLET_UPDATE",
          userId,
          wallets,
        }),
      );
      offsets.latestWallet = Number(message.offset);
    },
  });
}

async function bootstrap() {
  await recoverWallets();
  await recoverOrderbooks();

  await start();
}

bootstrap().catch(console.error);
