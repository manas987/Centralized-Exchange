import { createConsumer } from "../../../shared/kafka/consumer";
import { createProducer } from "../../../shared/kafka/producer";
import { createKafka } from "../../../shared/kafka";

export type Wallet = {
  available: number;
  locked: number;
};

export type LocalBook = {
  bids: Map<number, number>;
  asks: Map<number, number>;
  lastPrice: number;
};

export function getBaseAsset(symbol: string) {
  if (symbol.includes("/")) return symbol.split("/")[0];
  if (symbol.endsWith("USDT")) return symbol.slice(0, -4);
  if (symbol.endsWith("USD")) return symbol.slice(0, -3);
  return symbol;
}

export type Order = {
  id: number;
  user_id: number;
  symbol: string;
  side: "BUY" | "SELL";
  type: "LIMIT" | "MARKET";
  price: number;
  quantity: number;
  filled: number;
  locked_amount: number;
  created_at: string;
};

export const orders = new Map<number, Order>();

export function createOrder(
  data: Omit<Order, "id" | "filled" | "created_at">,
): Order {
  const order: Order = {
    ...data,
    id: Date.now(),
    filled: 0,
    created_at: new Date().toISOString(),
  };
  orders.set(order.id, order);
  return order;
}

export const wallets = new Map<number, Map<string, Wallet>>();

export function getWallet(userId: number, asset: string): Wallet {
  let userWallets = wallets.get(userId);

  if (!userWallets) {
    userWallets = new Map();
    wallets.set(userId, userWallets);
  }

  let wallet = userWallets.get(asset);

  if (!wallet) {
    wallet = { available: 0, locked: 0 };
    userWallets.set(asset, wallet);
  }

  return wallet;
}

export async function addWallet(wallet: any) {
  const { asset, userId, balance, lockedbalance } = wallet;
  let userWallets = wallets.get(userId);
  if (!userWallets) {
    userWallets = new Map<string, Wallet>();
    wallets.set(userId, userWallets);
  }
  userWallets.set(asset, {
    available: balance,
    locked: lockedbalance,
  });

  await publishWalletSnapshot(userId);
}

export async function depositAsset(userId: number, asset: string, amount: number) {
  const wallet = getWallet(userId, asset.toUpperCase());
  wallet.available += amount;

  await publishWalletSnapshot(userId);
}

export async function withdrawUsd(userId: number, amount: number) {
  const usdWallet = getWallet(userId, "USD");

  if (usdWallet.available < amount) {
    throw new Error("insufficient balance");
  }

  usdWallet.available -= amount;

  await publishWalletSnapshot(userId);
  return usdWallet;
}

export const localBooks = new Map<string, LocalBook>();

export function getLocalBook(symbol: string): LocalBook {
  let book = localBooks.get(symbol);

  if (!book) {
    book = {
      bids: new Map(),
      asks: new Map(),
      lastPrice: 0,
    };

    localBooks.set(symbol, book);
  }

  return book;
}

export function serializeWallet(userId: number) {
  const userWallets = wallets.get(userId);

  return userWallets ? Object.fromEntries(userWallets) : {};
}

export function serializeLocalBook(symbol: string) {
  const book = getLocalBook(symbol);

  return {
    symbol,
    bids: [...book.bids.entries()]
      .map(([price, quantity]) => ({ price, quantity }))
      .filter((level) => level.quantity > 0)
      .sort((a, b) => b.price - a.price),
    asks: [...book.asks.entries()]
      .map(([price, quantity]) => ({ price, quantity }))
      .filter((level) => level.quantity > 0)
      .sort((a, b) => a.price - b.price),
    lastPrice: book.lastPrice,
  };
}

export function estimateMarketBuyCoins(symbol: string, usdBudget: number) {
  const book = getLocalBook(symbol);
  const asks = [...book.asks.entries()].sort((a, b) => a[0] - b[0]);

  let remainingUsd = usdBudget;
  let coins = 0;

  for (const [price, qty] of asks) {
    const maxCoinsAtLevel = remainingUsd / price;
    const take = Math.min(qty, maxCoinsAtLevel);

    coins += take;
    remainingUsd -= take * price;

    if (remainingUsd <= 0) break;
  }

  if (coins <= 0) {
    throw new Error("insufficient liquidity");
  }

  return coins;
}

export function estimateMarketBuyCost(symbol: string, coinQty: number) {
  const book = getLocalBook(symbol);
  const asks = [...book.asks.entries()].sort((a, b) => a[0] - b[0]);

  let remaining = coinQty;
  let cost = 0;

  for (const [price, qty] of asks) {
    const take = Math.min(remaining, qty);
    cost += take * price;
    remaining -= take;

    if (remaining <= 0) break;
  }

  if (remaining > 0) {
    throw new Error("insufficient liquidity");
  }

  return cost;
}

function unlock(wallet: Wallet, amount: number) {
  const safeAmount = Math.max(0, amount);
  const released = Math.min(wallet.locked, safeAmount);
  wallet.locked -= released;
  return released;
}

function releaseFinishedOrderLock(order: Order) {
  const remainingLock = Math.max(0, order.locked_amount);
  const remainingQuantity = Math.max(0, order.quantity - order.filled);
  const shouldRelease = order.type === "MARKET" || remainingQuantity <= 0.00000001;

  if (!shouldRelease || remainingLock <= 0) {
    return false;
  }

  const asset = order.side === "BUY" ? "USD" : getBaseAsset(order.symbol);
  const wallet = getWallet(order.user_id, asset);
  const released = unlock(wallet, remainingLock);
  wallet.available += released;
  order.locked_amount = 0;

  return released > 0;
}

export async function settleTrade(trade: any) {
  const baseAsset = getBaseAsset(trade.symbol);
  const buyerUsd = getWallet(trade.buyer_id, "USD");
  const buyerCoin = getWallet(trade.buyer_id, baseAsset);
  const sellerUsd = getWallet(trade.seller_id, "USD");
  const sellerCoin = getWallet(trade.seller_id, baseAsset);

  const cost = trade.price * trade.quantity;
  const buyOrder = orders.get(trade.buy_order_id);
  const sellOrder = orders.get(trade.sell_order_id);
  const buyerReservedForTrade =
    buyOrder?.type === "LIMIT" ? buyOrder.price * trade.quantity : cost;

  const buyerUnlocked = unlock(buyerUsd, buyerReservedForTrade);
  buyerUsd.available += Math.max(0, buyerUnlocked - cost);
  buyerCoin.available += trade.quantity;

  unlock(sellerCoin, trade.quantity);
  sellerUsd.available += cost;

  if (buyOrder) {
    buyOrder.filled += trade.quantity;
    buyOrder.locked_amount = Math.max(
      0,
      buyOrder.locked_amount - buyerReservedForTrade,
    );
    releaseFinishedOrderLock(buyOrder);
  }

  if (sellOrder) {
    sellOrder.filled += trade.quantity;
    sellOrder.locked_amount = Math.max(
      0,
      sellOrder.locked_amount - trade.quantity,
    );
    releaseFinishedOrderLock(sellOrder);
  }

  await publishWalletSnapshot(trade.buyer_id);
  await publishWalletSnapshot(trade.seller_id);
}

export async function handleDelta(delta: any, matchedOrder?: Partial<Order>) {
  if (!delta?.symbol || !Array.isArray(delta.bids) || !Array.isArray(delta.asks)) {
    return;
  }

  const book = getLocalBook(delta.symbol);

  for (const bid of delta.bids) {
    if (bid.quantity === 0) {
      book.bids.delete(bid.price);
    } else {
      book.bids.set(bid.price, bid.quantity);
    }
  }

  for (const ask of delta.asks) {
    if (ask.quantity === 0) {
      book.asks.delete(ask.price);
    } else {
      book.asks.set(ask.price, ask.quantity);
    }
  }

  for (const trade of delta.trades ?? []) {
    book.lastPrice = trade.price;

    await settleTrade(trade);

    console.log("trade", trade.symbol, trade.price);
  }

  if (matchedOrder?.id != null) {
    const localOrder = orders.get(Number(matchedOrder.id));

    if (localOrder) {
      const filled = Number(matchedOrder.filled);
      if (Number.isFinite(filled)) {
        localOrder.filled = Math.max(localOrder.filled, filled);
      }

      if (releaseFinishedOrderLock(localOrder)) {
        await publishWalletSnapshot(localOrder.user_id);
      }
    }
  }
}

export const kafka = createKafka("trading_service");

const producertemp = createProducer(kafka);

async function publish(topic: string, value: any) {
  const producer = await producertemp;

  await producer.send({
    topic,
    value,
  });
}

export async function publishWalletSnapshot(userId: number) {
  const userWallets = wallets.get(userId);
  await publish("wallet_snapshot", {
    userId,
    wallets: userWallets ? Object.fromEntries(userWallets) : {},
  });
}

async function start() {
  await createConsumer({
    kafka,
    groupId: "trading_orderbook_group",
    topic: "orderbook_updates",

    onMessage: async ({ value }) => {
      await handleDelta(value?.delta, value?.order);
    },
  });
  console.log("orderbook consumer started");
  await createConsumer({
    kafka,
    groupId: "wallet_created_group",
    topic: "wallet_created",

    onMessage: async ({ value }) => {
      await addWallet(value);
    },
  });
  console.log("orderbook wallet consumer started");
  await createConsumer({
    kafka,
    groupId: "wallet_deposit_group",
    topic: "wallet_deposit",

    onMessage: async ({ value }) => {
      await depositAsset(value.userId, value.asset ?? "USD", value.amount);
    },
  });
  console.log("wallet deposit consumer started");
  await createConsumer({
    kafka,
    groupId: "wallet_withdraw_group",
    topic: "wallet_withdraw",

    onMessage: async ({ value }) => {
      await withdrawUsd(value.userId, value.amount);
    },
  });
  console.log("wallet withdraw consumer started");
}

const PERSISTENCE_SERVICE_URL = process.env.PERSISTENCE_SERVICE_URL ?? "http://localhost:4005";

async function recoverState() {
  const walletsSnapshot = await fetch(
    `${PERSISTENCE_SERVICE_URL}/snapshot/wallets`,
  ).then((r) => r.json());

  const booksSnapshot = await fetch(
    `${PERSISTENCE_SERVICE_URL}/snapshot/orderbooks`,
  ).then((r) => r.json());

  for (const [userId, userWallets] of Object.entries(walletsSnapshot)) {
    const walletMap = new Map<string, Wallet>();

    for (const [asset, wallet] of Object.entries(
      userWallets as Record<string, Wallet>,
    )) {
      walletMap.set(asset, wallet);
    }

    wallets.set(Number(userId), walletMap);
  }

  for (const [symbol, levels] of Object.entries(booksSnapshot.bids)) {
    const book = getLocalBook(symbol);

    for (const [price, orders] of levels as any) {
      const totalQty = orders.reduce(
        (sum: number, order: any) => sum + (order.quantity - order.filled),
        0,
      );

      book.bids.set(Number(price), totalQty);
    }
  }

  for (const [symbol, levels] of Object.entries(booksSnapshot.asks)) {
    const book = getLocalBook(symbol);

    for (const [price, orders] of levels as any) {
      const totalQty = orders.reduce(
        (sum: number, order: any) => sum + (order.quantity - order.filled),
        0,
      );

      book.asks.set(Number(price), totalQty);
    }
  }

  console.log("state recovered");
  await start();
}

recoverState().catch(console.error);
