import { Request, Response, NextFunction } from "express";
import {
  getWallet,
  estimateMarketBuyCost,
  estimateMarketBuyCoins,
  getBaseAsset,
} from "./memory";

export async function balanceMiddleware(
  req: Request,
  res: Response,
  next: NextFunction,
) {
  try {
    const { user_id, symbol, side, type, price } = req.body;
    let { quantity, qtytype } = req.body;

    if (user_id == null || !symbol || !side || !type || quantity == null) {
      return res.status(400).json({ error: "Missing fields" });
    }

    const usdWallet = getWallet(user_id, "USD");
    const coinWallet = getWallet(user_id, getBaseAsset(symbol));

    let lockedAmount = 0;

    if (side === "BUY") {
      if (qtytype === "USD") {
        if (type === "MARKET") {
          lockedAmount = quantity;
          quantity = estimateMarketBuyCoins(symbol, quantity);
        } else {
          lockedAmount = quantity;
          quantity = quantity / price;
        }
      } else {
        if (type === "MARKET") {
          lockedAmount = estimateMarketBuyCost(symbol, quantity);
        } else {
          lockedAmount = price * quantity;
        }
      }

      if (usdWallet.available < lockedAmount) {
        return res.status(400).json({ error: "not enough balance" });
      }

      usdWallet.available -= lockedAmount;
      usdWallet.locked += lockedAmount;
    } else if (side === "SELL") {
      if (qtytype === "USD") {
        return res.status(400).json({
          error: "SELL orders must use coin quantity",
        });
      }

      lockedAmount = quantity;

      if (coinWallet.available < quantity) {
        return res.status(400).json({ error: "not enough balance" });
      }

      coinWallet.available -= quantity;
      coinWallet.locked += quantity;
    }

    req.body.quantity = quantity;
    req.body.qtytype = "COIN";
    req.body.locked_amount = lockedAmount;

    next();
  } catch (err: any) {
    return res.status(400).json({
      error: err?.message ?? "Validation failed",
    });
  }
}
