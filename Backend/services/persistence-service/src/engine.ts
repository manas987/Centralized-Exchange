import { OrderedMap } from "js-sdsl";
import { Pool } from "pg";

export const pool = new Pool({
  host: "localhost",
  port: 5432,
  user: "user",
  password: "password",
  database: "trading",
});

type Order = {
  id: number;
  user_id: number;
  symbol: string;
  side: "BUY" | "SELL";
  type: "LIMIT" | "MARKET";
  price: number;
  quantity: number;
  filled: number;
  created_at: string;
};

type Level = [number, Order[]];

type Wallet = {
  available: number;
  locked: number;
};

export const offsets = {
  latestOrderbook: 0,
  latestWallet: 0,
  recoveredOrderbook: 0,
  recoveredWallet: 0,
};

export const walletcopy = new Map<number, Map<string, Wallet>>();

export function enginewallet(userId: number, wallets: Record<string, Wallet>) {
  walletcopy.set(userId, new Map(Object.entries(wallets)));
}

export const orderbookcopy = {
  bids: new Map<string, OrderedMap<number, Order[]>>(),
  asks: new Map<string, OrderedMap<number, Order[]>>(),
};

function getBidBook(symbol: string) {
  let book = orderbookcopy.bids.get(symbol);

  if (!book) {
    book = new OrderedMap<number, Order[]>();
    orderbookcopy.bids.set(symbol, book);
  }

  return book;
}

function getAskBook(symbol: string) {
  let book = orderbookcopy.asks.get(symbol);

  if (!book) {
    book = new OrderedMap<number, Order[]>();
    orderbookcopy.asks.set(symbol, book);
  }

  return book;
}

function applyLevels(book: OrderedMap<number, Order[]>, levels: Level[]) {
  for (const [price, orders] of levels) {
    if (!orders || orders.length === 0) {
      book.eraseElementByKey(price);
    } else {
      book.setElement(price, orders);
    }
  }
}

export async function engineorderbook(
  symbol: string,
  bids: Level[],
  asks: Level[],
) {
  const bidBook = getBidBook(symbol);
  const askBook = getAskBook(symbol);

  applyLevels(bidBook, bids);
  applyLevels(askBook, asks);
}

async function flushOrderbooksToDb() {
  const client = await pool.connect();

  try {
    await client.query("BEGIN");

    const symbols = new Set([
      ...orderbookcopy.bids.keys(),
      ...orderbookcopy.asks.keys(),
    ]);

    for (const symbol of symbols) {
      const bids = orderbookcopy.bids.get(symbol);
      const asks = orderbookcopy.asks.get(symbol);

      const snapshot = {
        bids: bids ? Array.from(bids) : [],
        asks: asks ? Array.from(asks) : [],
      };

      await client.query(
        `
          INSERT INTO orderbook_snapshot
          (symbol, snapshot, kafka_offset,updated_at)
          VALUES ($1, $2, $3, NOW())
          ON CONFLICT (symbol)
          DO UPDATE SET
            snapshot = EXCLUDED.snapshot,  
            kafka_offset = EXCLUDED.kafka_offset,
            updated_at = NOW()
          `,
        [symbol, JSON.stringify(snapshot), offsets.latestOrderbook],
      );
    }
    await client.query("COMMIT");
  } catch (err) {
    await client.query("ROLLBACK");
    console.error(err);
  } finally {
    client.release();
  }
}

async function flushWalletsToDb() {
  const snapshot = Object.fromEntries(
    [...walletcopy.entries()].map(([userId, wallets]) => [
      userId,
      Object.fromEntries(wallets),
    ]),
  );

  await pool.query(
    `
    INSERT INTO wallet_snapshot
    (id, snapshot, kafka_offset, updated_at)
    VALUES (1, $1, $2, NOW())
    ON CONFLICT (id)
    DO UPDATE SET
      snapshot = EXCLUDED.snapshot,
      kafka_offset = EXCLUDED.kafka_offset,
      updated_at = NOW()
    `,
    [JSON.stringify(snapshot), offsets.latestWallet],
  );
}

setInterval(() => {
  flushOrderbooksToDb().catch(console.error);
  flushWalletsToDb().catch(console.error);
}, 600000);

export function serializeOrderbooks() {
  return {
    bids: Object.fromEntries(
      [...orderbookcopy.bids.entries()].map(([symbol, book]) => [
        symbol,
        Array.from(book),
      ]),
    ),

    asks: Object.fromEntries(
      [...orderbookcopy.asks.entries()].map(([symbol, book]) => [
        symbol,
        Array.from(book),
      ]),
    ),
  };
}

export function serializeWallets() {
  return Object.fromEntries(
    [...walletcopy.entries()].map(([userId, wallets]) => [
      userId,
      Object.fromEntries(wallets),
    ]),
  );
}

export async function recoverWallets() {
  const result = await pool.query(`
    SELECT snapshot, kafka_offset
    FROM wallet_snapshot
    WHERE id = 1
  `);

  const row = result.rows[0];
  if (!row?.snapshot) return;

  offsets.recoveredWallet = Number(row.kafka_offset ?? 0);

  for (const [userId, wallets] of Object.entries(row.snapshot)) {
    walletcopy.set(Number(userId), new Map(Object.entries(wallets as any)));
  }

  console.log("wallets recovered");
}

export async function recoverOrderbooks() {
  const result = await pool.query(`
    SELECT symbol, snapshot, kafka_offset
    FROM orderbook_snapshot
  `);

  for (const row of result.rows) {
    const { symbol, snapshot, kafka_offset } = row;

    const offset = Number(kafka_offset ?? 0);

    if (offset > offsets.recoveredOrderbook) {
      offsets.recoveredOrderbook = offset;
    }

    const bidBook = new OrderedMap<number, Order[]>();
    const askBook = new OrderedMap<number, Order[]>();

    for (const [price, orders] of snapshot.bids) {
      bidBook.setElement(Number(price), orders);
    }

    for (const [price, orders] of snapshot.asks) {
      askBook.setElement(Number(price), orders);
    }

    orderbookcopy.bids.set(symbol, bidBook);
    orderbookcopy.asks.set(symbol, askBook);
  }

  console.log("orderbooks recovered");
}
