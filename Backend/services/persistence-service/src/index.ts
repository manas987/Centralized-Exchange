import { createKafka } from "../../../shared/kafka/index";
import { createConsumer } from "../../../shared/kafka/consumer";
import {
  engineorderbook,
  enginewallet,
  flushOrderbooksToDb,
  flushWalletsToDb,
  initPersistenceDb,
  offsets,
} from "./engine";
import express from "express";
import { serializeOrderbook, serializeOrderbooks, serializeWallets } from "./engine";
import { recoverOrderbooks, recoverWallets } from "./engine";
import { createClient } from "redis";
import { Pool } from "pg";

export const timescalePool = new Pool({
  host: process.env.TIMESCALEDB_HOST || "localhost",
  port: parseInt(process.env.TIMESCALEDB_PORT || "5433"),
  user: process.env.TIMESCALEDB_USER || "user",
  password: process.env.TIMESCALEDB_PASSWORD || "password",
  database: process.env.TIMESCALEDB_NAME || "marketdata",
});

const app = express();

const pub = createClient({
  url: process.env.REDIS_URL || "redis://localhost:6379",
});

app.get("/snapshot/orderbooks", (_, res) => {
  res.json(serializeOrderbooks());
});

app.get("/snapshot/orderbook/:symbol", (req, res) => {
  res.json({
    success: true,
    orderbook: serializeOrderbook(req.params.symbol),
  });
});

app.get("/snapshot/wallets", (_, res) => {
  res.json(serializeWallets());
});

app.get("/trades/:symbol", async (req, res) => {
  const limit = Math.min(Number(req.query.limit ?? 200), 1000);

  try {
    const result = await timescalePool.query(
      `
        SELECT
          EXTRACT(EPOCH FROM time) * 1000 AS id,
          time AS created_at,
          symbol,
          price,
          quantity
        FROM trades
        WHERE symbol = $1
        ORDER BY time DESC
        LIMIT $2
      `,
      [req.params.symbol, limit],
    );

    res.json({
      success: true,
      trades: result.rows,
    });
  } catch (err) {
    console.error(err);
    res.json({
      success: true,
      trades: [],
    });
  }
});

app.listen(4005, () => {
  console.log("Persistence service running on 4005");
});

async function initTimescaleDb() {
  await timescalePool.query(`
    CREATE EXTENSION IF NOT EXISTS timescaledb
  `);

  await timescalePool.query(`
    CREATE TABLE IF NOT EXISTS trades (
      time TIMESTAMPTZ NOT NULL,
      symbol TEXT NOT NULL,
      price DOUBLE PRECISION NOT NULL,
      quantity DOUBLE PRECISION NOT NULL
    )
  `);

  await timescalePool.query(`
    SELECT create_hypertable('trades', 'time', if_not_exists => TRUE)
  `);
}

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
      const { symbol, bigDeltaBids, bigDeltaAsks, delta } = value ?? {};

      if (
        !symbol ||
        !Array.isArray(bigDeltaBids) ||
        !Array.isArray(bigDeltaAsks) ||
        !delta
      ) {
        console.warn("skipping invalid order_completed message", value);
        return;
      }

      const trades = Array.isArray(delta.trades) ? delta.trades : [];
      await engineorderbook(symbol, bigDeltaBids, bigDeltaAsks);
      if (trades.length > 0) {
        for (const trade of trades) {
          try {
            await timescalePool.query(
              `
                INSERT INTO trades
                (
                  time,
                  symbol,
                  price,
                  quantity
                )
                VALUES ($1,$2,$3,$4)
              `,
              [trade.created_at, trade.symbol, trade.price, trade.quantity],
            );
          } catch (err) {
            console.error(err);
          }
        }
      }
      offsets.latestOrderbook = Number(message.offset);
      await flushOrderbooksToDb();
      await pub.publish(
        `orderbook.${symbol}`,
        JSON.stringify({
          type: "ORDERBOOK_UPDATE",
          symbol,
          delta,
        }),
      );

      if (trades.length > 0) {
        await pub.publish(
          `trades.${symbol}`,
          JSON.stringify({
            type: "TRADE_UPDATE",
            symbol,
            trades,
          }),
        );
      }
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
      const { userId, wallets } = value ?? {};

      if (userId == null || typeof wallets !== "object" || wallets == null) {
        console.warn("skipping invalid wallet_snapshot message", value);
        return;
      }

      enginewallet(userId, wallets);
      offsets.latestWallet = Number(message.offset);
      await flushWalletsToDb();
      await pub.publish(
        `wallet.${userId}`,
        JSON.stringify({
          type: "WALLET_UPDATE",
          userId,
          wallets,
        }),
      );
    },
  });
}

async function bootstrap() {
  await initPersistenceDb();
  await initTimescaleDb();
  await recoverWallets();
  await recoverOrderbooks();

  await start();
}

bootstrap().catch(console.error);
