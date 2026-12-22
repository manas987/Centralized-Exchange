import { OrderedMap } from "js-sdsl";

const DUST = 1e-9;

export type Order = {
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

type Trade = {
  id: number;
  symbol: string;
  price: number;
  quantity: number;
  buyer_id: number;
  seller_id: number;
  buy_order_id: number;
  sell_order_id: number;
  created_at: string;
};
type OrderBookDelta = {
  symbol: string;
  bids: { price: number; quantity: number }[];
  asks: { price: number; quantity: number }[];
  trades: Trade[];
};

export const bids = new Map<string, OrderedMap<number, Order[]>>();
export const asks = new Map<string, OrderedMap<number, Order[]>>();
const trades = new Map<string, Trade[]>();

function getBid(symbol: string) {
  if (!bids.has(symbol)) {
    bids.set(symbol, new OrderedMap());
  }
  return bids.get(symbol)!;
}

function getAsk(symbol: string) {
  if (!asks.has(symbol)) {
    asks.set(symbol, new OrderedMap());
  }
  return asks.get(symbol)!;
}

function addBid(order: Order) {
  const book = getBid(order.symbol);
  let queue = book.getElementByKey(order.price);

  if (!queue) {
    book.setElement(order.price, []);
    queue = book.getElementByKey(order.price);
  }

  queue!.push(order);
}

function addAsk(order: Order) {
  const book = getAsk(order.symbol);
  let queue = book.getElementByKey(order.price);

  if (!queue) {
    book.setElement(order.price, []);
    queue = book.getElementByKey(order.price);
  }

  queue!.push(order);
}

function getLevelRemainingQuantity(orders: Order[]) {
  let total = 0;

  for (const order of orders) {
    total += order.quantity - order.filled;
  }

  return total;
}

function matchLimitBuy(
  order: Order,
  delta: OrderBookDelta,
  bigDeltaBids: any,
  bigDeltaAsks: any,
) {
  const askBook = getAsk(order.symbol);
  const bidBook = getBid(order.symbol);

  while (order.quantity - order.filled > DUST) {
    const bestAsk = askBook.front();

    if (!bestAsk) break;

    const askPrice = bestAsk[0];

    if (order.price < askPrice) break;

    const availableSellers = bestAsk[1];
    const seller = availableSellers[0];

    const buyerRemaining = order.quantity - order.filled;
    const sellerRemaining = seller.quantity - seller.filled;

    const tradeamount = Math.min(buyerRemaining, sellerRemaining);

    order.filled += tradeamount;
    seller.filled += tradeamount;

    const trade: Trade = {
      id: Date.now(),
      symbol: order.symbol,
      price: askPrice,
      quantity: tradeamount,
      buyer_id: order.user_id,
      seller_id: seller.user_id,
      buy_order_id: order.id,
      sell_order_id: seller.id,
      created_at: new Date().toISOString(),
    };

    if (!trades.has(order.symbol)) {
      trades.set(order.symbol, []);
    }
    trades.get(order.symbol)!.push(trade);
    delta.trades.push(trade);

    if (seller.quantity - seller.filled <= DUST) {
      availableSellers.shift();
    }

    if (availableSellers.length === 0) {
      askBook.eraseElementByKey(askPrice);
      delta.asks.push({ price: askPrice, quantity: 0 });
    } else {
      const remaining = getLevelRemainingQuantity(availableSellers);
      delta.asks.push({ price: askPrice, quantity: remaining });
    }
    bigDeltaAsks.set(askPrice, availableSellers);
  }
  if (order.quantity - order.filled > DUST) {
    addBid(order);
    delta.bids.push({
      price: order.price,
      quantity: order.quantity - order.filled,
    });
    bigDeltaBids.set(order.price, bidBook.getElementByKey(order.price));
  }
}

function matchLimitSell(
  order: Order,
  delta: OrderBookDelta,
  bigDeltaBids: any,
  bigDeltaAsks: any,
) {
  const bidBook = getBid(order.symbol);
  const askBook = getAsk(order.symbol);

  while (order.quantity - order.filled > DUST) {
    const bestBid = bidBook.back();
    if (!bestBid) break;

    const bidPrice = bestBid[0];
    if (order.price > bidPrice) break;

    const availableBuyers = bestBid[1];
    const buyer = availableBuyers[0];

    const sellerRemaining = order.quantity - order.filled;
    const buyerRemaining = buyer.quantity - buyer.filled;

    const tradeAmount = Math.min(sellerRemaining, buyerRemaining);

    order.filled += tradeAmount;
    buyer.filled += tradeAmount;

    const trade: Trade = {
      id: Date.now(),
      symbol: order.symbol,
      price: bidPrice,
      quantity: tradeAmount,
      buyer_id: buyer.user_id,
      seller_id: order.user_id,
      buy_order_id: buyer.id,
      sell_order_id: order.id,
      created_at: new Date().toISOString(),
    };

    if (!trades.has(order.symbol)) {
      trades.set(order.symbol, []);
    }
    trades.get(order.symbol)!.push(trade);
    delta.trades.push(trade);

    if (buyer.quantity - buyer.filled <= DUST) {
      availableBuyers.shift();
    }

    if (availableBuyers.length === 0) {
      bidBook.eraseElementByKey(bidPrice);
      delta.bids.push({ price: bidPrice, quantity: 0 });
    } else {
      const remaining = getLevelRemainingQuantity(availableBuyers);
      delta.bids.push({ price: bidPrice, quantity: remaining }); // level updated
    }

    bigDeltaBids.set(bidPrice, availableBuyers);
  }

  if (order.quantity - order.filled > DUST) {
    addAsk(order);
    delta.asks.push({
      price: order.price,
      quantity: order.quantity - order.filled,
    });
    bigDeltaAsks.set(order.price, askBook.getElementByKey(order.price));
  }
}

function matchMarketBuy(order: Order, delta: OrderBookDelta, bigDelta: any) {
  const askBook = getAsk(order.symbol);

  while (order.quantity - order.filled > DUST) {
    const bestAsk = askBook.front();

    if (!bestAsk) {
      break;
    }

    const askPrice = bestAsk[0];

    const availableSellers = bestAsk[1];
    const seller = availableSellers[0];

    const buyerRemaining = order.quantity - order.filled;
    const sellerRemaining = seller.quantity - seller.filled;

    const tradeAmount = Math.min(buyerRemaining, sellerRemaining);

    order.filled += tradeAmount;
    seller.filled += tradeAmount;

    const trade: Trade = {
      id: Date.now(),

      symbol: order.symbol,

      price: askPrice,
      quantity: tradeAmount,

      buyer_id: order.user_id,
      seller_id: seller.user_id,

      buy_order_id: order.id,
      sell_order_id: seller.id,

      created_at: new Date().toISOString(),
    };

    if (!trades.has(order.symbol)) {
      trades.set(order.symbol, []);
    }

    trades.get(order.symbol)!.push(trade);
    delta.trades.push(trade);

    if (seller.quantity - seller.filled <= DUST) {
      availableSellers.shift();
    }

    if (availableSellers.length === 0) {
      askBook.eraseElementByKey(askPrice);
      delta.asks.push({ price: askPrice, quantity: 0 });
    } else {
      const remaining = getLevelRemainingQuantity(availableSellers);

      delta.asks.push({
        price: askPrice,
        quantity: remaining,
      });
    }
    bigDelta.set(askPrice, availableSellers);
  }
}

function matchMarketSell(order: Order, delta: OrderBookDelta, bigDelta: any) {
  const bidBook = getBid(order.symbol);

  while (order.quantity - order.filled > DUST) {
    const bestBid = bidBook.back();

    if (!bestBid) {
      break;
    }

    const bidPrice = bestBid[0];

    const availableBuyers = bestBid[1];
    const buyer = availableBuyers[0];

    const sellerRemaining = order.quantity - order.filled;
    const buyerRemaining = buyer.quantity - buyer.filled;

    const tradeAmount = Math.min(sellerRemaining, buyerRemaining);

    order.filled += tradeAmount;
    buyer.filled += tradeAmount;

    const trade: Trade = {
      id: Date.now(),

      symbol: order.symbol,

      price: bidPrice,
      quantity: tradeAmount,

      buyer_id: buyer.user_id,
      seller_id: order.user_id,

      buy_order_id: buyer.id,
      sell_order_id: order.id,

      created_at: new Date().toISOString(),
    };

    if (!trades.has(order.symbol)) {
      trades.set(order.symbol, []);
    }

    trades.get(order.symbol)!.push(trade);
    delta.trades.push(trade);

    if (buyer.quantity - buyer.filled <= DUST) {
      availableBuyers.shift();
    }

    if (availableBuyers.length === 0) {
      bidBook.eraseElementByKey(bidPrice);

      delta.bids.push({ price: bidPrice, quantity: 0 });
    } else {
      const remaining = getLevelRemainingQuantity(availableBuyers);

      delta.bids.push({
        price: bidPrice,
        quantity: remaining,
      });
    }

    bigDelta.set(bidPrice, availableBuyers);
  }
}

export async function matching_engine({ order }: { order: Order }) {
  const delta: OrderBookDelta = {
    symbol: order.symbol,
    bids: [],
    asks: [],
    trades: [],
  };

  const bigDeltaBids = new Map<number, any>();
  const bigDeltaAsks = new Map<number, any>();

  if (order.side === "BUY") {
    if (order.type === "LIMIT") {
      matchLimitBuy(order, delta, bigDeltaBids, bigDeltaAsks);
    } else {
      matchMarketBuy(order, delta, bigDeltaAsks);
    }
  }
  if (order.side === "SELL") {
    if (order.type === "LIMIT") {
      matchLimitSell(order, delta, bigDeltaBids, bigDeltaAsks);
    } else {
      matchMarketSell(order, delta, bigDeltaBids);
    }
  }
  const symbol = order.symbol;
  return { delta, bigDeltaAsks, bigDeltaBids, symbol };
}
