import { createClient } from "redis";
import { WebSocketServer } from "ws";

const sub = createClient({
  url: process.env.REDIS_URL || "redis://localhost:6379",
});

const wss = new WebSocketServer({
  port: 8080,
});

const orderbookSubs = new Map<string, Set<any>>();

const walletSubs = new Map<number, Set<any>>();

const tradeSubs = new Map<string, Set<any>>();

console.log("ws server running on 8080");

async function start() {
  await sub.connect();
  console.log("subscriber connected");
}

start().catch(console.error);

wss.on("connection", (ws) => {
  ws.on("message", async (data) => {
    const msg = JSON.parse(data.toString());

    if (msg.type === "SUBSCRIBE_ORDERBOOK") {
      const symbol = msg.symbol;

      if (!orderbookSubs.has(symbol)) {
        orderbookSubs.set(symbol, new Set());

        await sub.subscribe(`orderbook.${symbol}`, (message) => {
          const clients = orderbookSubs.get(symbol);

          if (!clients) return;

          clients.forEach((client) => {
            client.send(message);
          });
        });
      }

      orderbookSubs.get(symbol)!.add(ws);
    }

    if (msg.type === "SUBSCRIBE_WALLET") {
      const userId = Number(msg.userId);

      if (!walletSubs.has(userId)) {
        walletSubs.set(userId, new Set());

        await sub.subscribe(`wallet.${userId}`, (message) => {
          const clients = walletSubs.get(userId);

          if (!clients) return;

          clients.forEach((client) => {
            client.send(message);
          });
        });
      }

      walletSubs.get(userId)!.add(ws);
    }

    if (msg.type === "SUBSCRIBE_TRADES") {
      const symbol = msg.symbol;

      if (!tradeSubs.has(symbol)) {
        tradeSubs.set(symbol, new Set());

        await sub.subscribe(`trades.${symbol}`, (message) => {
          const clients = tradeSubs.get(symbol);

          if (!clients) return;

          clients.forEach((client) => {
            client.send(message);
          });
        });
      }
      tradeSubs.get(symbol)!.add(ws);
    }
  });

  ws.on("close", () => {
    for (const clients of orderbookSubs.values()) {
      clients.delete(ws);
    }

    for (const clients of walletSubs.values()) {
      clients.delete(ws);
    }

    for (const clients of tradeSubs.values()) {
      clients.delete(ws);
    }
  });
});
