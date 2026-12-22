import { OrderedMap } from "js-sdsl";
import { Pool } from "pg";

export const pool = new Pool({
  host: process.env.DB_HOST || "localhost",
  port: parseInt(process.env.DB_PORT || "5432"),
  user: process.env.DB_USER || "user",
  password: process.env.DB_PASSWORD || "password",
  database: process.env.DB_NAME || "trading",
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

export type AggregatedLevel = {
  price: number;
  quantity: number;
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

export async function initPersistenceDb() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS orderbook_snapshot (
      symbol TEXT PRIMARY KEY,
      snapshot JSONB NOT NULL,
      kafka_offset BIGINT NOT NULL DEFAULT 0,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);

  await pool.query(`
    ALTER TABLE orderbook_snapshot
    ADD COLUMN IF NOT EXISTS symbol TEXT
  `);

  await pool.query(`
    ALTER TABLE orderbook_snapshot
    ADD COLUMN IF NOT EXISTS snapshot JSONB NOT NULL DEFAULT '{}'::jsonb
  `);

  await pool.query(`
    ALTER TABLE orderbook_snapshot
    ADD COLUMN IF NOT EXISTS kafka_offset BIGINT NOT NULL DEFAULT 0
  `);

  await pool.query(`
    ALTER TABLE orderbook_snapshot
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  `);

  await pool.query(`
    CREATE UNIQUE INDEX IF NOT EXISTS orderbook_snapshot_symbol_uidx
    ON orderbook_snapshot (symbol)
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS wallet_snapshot (
      id INTEGER PRIMARY KEY,
      snapshot JSONB NOT NULL,
      kafka_offset BIGINT NOT NULL DEFAULT 0,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);

  await pool.query(`
    ALTER TABLE wallet_snapshot
    ADD COLUMN IF NOT EXISTS id INTEGER
  `);

  await pool.query(`
    ALTER TABLE wallet_snapshot
    ALTER COLUMN user_id DROP NOT NULL
  `).catch(() => {});

  await pool.query(`
    ALTER TABLE wallet_snapshot
    ADD COLUMN IF NOT EXISTS snapshot JSONB NOT NULL DEFAULT '{}'::jsonb
  `);

  await pool.query(`
    ALTER TABLE wallet_snapshot
    ADD COLUMN IF NOT EXISTS kafka_offset BIGINT NOT NULL DEFAULT 0
  `);

  await pool.query(`
    ALTER TABLE wallet_snapshot
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  `);

  await pool.query(`
    UPDATE wallet_snapshot
    SET id = 1
    WHERE id IS NULL
  `);

  await pool.query(`
    DELETE FROM wallet_snapshot a
    USING wallet_snapshot b
    WHERE a.id = b.id
      AND a.ctid < b.ctid
  `);

  await pool.query(`
    CREATE UNIQUE INDEX IF NOT EXISTS wallet_snapshot_id_uidx
    ON wallet_snapshot (id)
  `);
}

export async function flushOrderbooksToDb() {
  if (offsets.latestOrderbook === 0) return;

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

export async function flushWalletsToDb() {
  if (offsets.latestWallet === 0) return;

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

const FLUSH_INTERVAL_MS = Number(process.env.PERSISTENCE_FLUSH_MS) || 1000;
let flushing = false;

setInterval(async () => {
  if (flushing) return;
  flushing = true;

  try {
    await flushOrderbooksToDb();
    await flushWalletsToDb();
  } catch (err) {
    console.error(err);
  } finally {
    flushing = false;
  }
}, FLUSH_INTERVAL_MS);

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

function aggregateBook(book?: OrderedMap<number, Order[]>): AggregatedLevel[] {
  if (!book) return [];

  return Array.from(book)
    .map(([price, orders]) => ({
      price,
      quantity: orders.reduce((total, order) => total + (order.quantity - order.filled), 0),
    }))
    .filter((level) => level.quantity > 1e-9);
}

export function serializeOrderbook(symbol: string) {
  return {
    symbol,
    bids: aggregateBook(orderbookcopy.bids.get(symbol)).sort((a, b) => b.price - a.price),
    asks: aggregateBook(orderbookcopy.asks.get(symbol)).sort((a, b) => a.price - b.price),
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
    ORDER BY updated_at DESC
    LIMIT 1
  `);

  const row = result.rows[0];
  if (!row?.snapshot) return;

  offsets.recoveredWallet = Number(row.kafka_offset ?? 0);

  const snapshot =
    typeof row.snapshot === "string" ? JSON.parse(row.snapshot) : row.snapshot;

  for (const [userId, wallets] of Object.entries(snapshot)) {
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
    const { symbol, kafka_offset } = row;
    const snapshot =
      typeof row.snapshot === "string" ? JSON.parse(row.snapshot) : row.snapshot;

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
