import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { CSSProperties, FormEvent, ReactNode } from "react";
import {
  Activity,
  ArrowDownLeft,
  ArrowUpRight,
  BarChart3,
  Bell,
  ChevronDown,
  CircleDollarSign,
  Clock,
  Database,
  LogOut,
  Radio,
  RefreshCw,
  Search,
  ShieldCheck,
  TrendingUp,
  Wallet,
  Zap,
} from "lucide-react";
import {
  CandlestickSeries,
  CrosshairMode,
  HistogramSeries,
  createChart,
} from "lightweight-charts";
import type {
  CandlestickData,
  IChartApi,
  ISeriesApi,
  UTCTimestamp,
} from "lightweight-charts";

const API_BASE = import.meta.env.VITE_API_BASE ?? "/api";
const WS_URL = import.meta.env.VITE_WS_URL ?? "ws://localhost:8080";
const TOKEN_STORAGE_KEY = "exness.exchange.token";
const DUST = 1e-9;

type Side = "BUY" | "SELL";
type OrderType = "LIMIT" | "MARKET";
type QtyType = "COIN" | "USD";
type StreamState = "connecting" | "live" | "offline" | "degraded";

type Market = {
  symbol: string;
  label: string;
  base: string;
  quote: string;
};

type BookLevel = {
  price: number;
  quantity: number;
};

type OrderBook = {
  symbol: string;
  bids: BookLevel[];
  asks: BookLevel[];
};

type StreamTrade = {
  id?: number | string;
  symbol?: string;
  price: number;
  quantity: number;
  buyer_id?: number;
  seller_id?: number;
  created_at?: string;
};

type Trade = {
  id: string;
  side: Side;
  price: number;
  quantity: number;
  created_at: string;
};

type WalletBalance = {
  available: number;
  locked: number;
};

type WalletMap = Record<string, WalletBalance>;

type Order = {
  id: number;
  user_id: number;
  symbol: string;
  side: Side;
  type: OrderType;
  price: number;
  quantity: number;
  filled: number;
  locked_amount?: number;
  created_at: string;
};

type MarketResponse = {
  markets?: Market[];
};

type BotStatus = {
  running: boolean;
  intervalMs: number;
  markets: Array<{ symbol: string; state?: { ordersPlaced: number } }>;
};

type OrderBookResponse = {
  orderbook?: OrderBook;
};

type TradesResponse = {
  trades?: StreamTrade[];
};

type OrdersResponse = {
  orders?: Order[];
};

type WalletResponse = {
  wallets?: WalletMap;
};

type VerifyResponse = {
  token?: string;
  error?: string;
};

type MagicLinkResponse = {
  link?: string;
  error?: string;
};

type OrderResponse = {
  order?: Order;
  error?: string;
};

type OrderBookMessage = {
  type: "ORDERBOOK_UPDATE";
  symbol: string;
  delta: {
    bids: BookLevel[];
    asks: BookLevel[];
    trades: StreamTrade[];
  };
};

type TradeMessage = {
  type: "TRADE_UPDATE";
  symbol: string;
  trades: StreamTrade[];
};

type WalletMessage = {
  type: "WALLET_UPDATE";
  userId: number;
  wallets: WalletMap;
};

type StreamMessage = OrderBookMessage | TradeMessage | WalletMessage;

type Candle = {
  time: number;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
};

type CandlesResponse = {
  candles?: Candle[];
};

type ChartInterval = "1s" | "1m" | "5m";

const CHART_INTERVALS: Array<{
  id: ChartInterval;
  label: string;
  seconds: number;
}> = [
  { id: "1s", label: "1s", seconds: 1 },
  { id: "1m", label: "1m", seconds: 60 },
  { id: "5m", label: "5m", seconds: 300 },
];

const systemNodes = [
  { key: "gateway", label: "API Gateway", icon: ShieldCheck },
  { key: "stream", label: "Kafka", icon: Radio },
  { key: "matching", label: "Matching Engine", icon: Zap },
  { key: "persistence", label: "Persistence Engine", icon: Database },
] as const;

function App() {
  const [markets, setMarkets] = useState<Market[]>([]);
  const [selectedSymbol, setSelectedSymbol] = useState("");
  const [searchTerm, setSearchTerm] = useState("");
  const [book, setBook] = useState<OrderBook>(() => createEmptyBook(""));
  const [trades, setTrades] = useState<Trade[]>([]);
  const [prices, setPrices] = useState<Record<string, number>>({});
  const [orders, setOrders] = useState<Order[]>([]);
  const [wallets, setWallets] = useState<WalletMap>({});
  const [token, setToken] = useState(
    () => localStorage.getItem(TOKEN_STORAGE_KEY) ?? "",
  );
  const [email, setEmail] = useState("");
  const [manualVerifyToken, setManualVerifyToken] = useState("");
  const [devMagicLink, setDevMagicLink] = useState("");
  const [loginState, setLoginState] = useState<
    "idle" | "sending" | "sent" | "verifying" | "verified" | "error"
  >("idle");
  const [authMessage, setAuthMessage] = useState("");
  const [side, setSide] = useState<Side>("BUY");
  const [orderType, setOrderType] = useState<OrderType>("LIMIT");
  const [qtyType, setQtyType] = useState<QtyType>("COIN");
  const [quantity, setQuantity] = useState("0.01");
  const [price, setPrice] = useState("");
  const [depositAsset, setDepositAsset] = useState("USD");
  const [depositAmount, setDepositAmount] = useState("1000");
  const [orderState, setOrderState] = useState<
    "idle" | "submitting" | "success" | "error"
  >("idle");
  const [orderMessage, setOrderMessage] = useState("");
  const [apiOnline, setApiOnline] = useState(false);
  const [streamState, setStreamState] = useState<StreamState>("connecting");
  const [lastBookUpdate, setLastBookUpdate] = useState<string | null>(null);
  const [isLoadingMarketData, setIsLoadingMarketData] = useState(false);
  const [botStatus, setBotStatus] = useState<BotStatus | null>(null);
  const [botOrdersPerSec, setBotOrdersPerSec] = useState<number | null>(null);
  const [botBusy, setBotBusy] = useState(false);

  const selectedMarket = useMemo(
    () => markets.find((market) => market.symbol === selectedSymbol) ?? null,
    [markets, selectedSymbol],
  );
  const userId = useMemo(() => getUserIdFromToken(token), [token]);
  const marketSymbolKey = useMemo(
    () => markets.map((market) => market.symbol).join(","),
    [markets],
  );
  const filteredMarkets = useMemo(() => {
    const query = searchTerm.trim().toLowerCase();
    return markets.filter(
      (market) =>
        !query ||
        market.symbol.toLowerCase().includes(query) ||
        market.label.toLowerCase().includes(query),
    );
  }, [markets, searchTerm]);
  const stats = useMemo(() => buildStats(book, trades), [book, trades]);
  const estimatedNotional = useMemo(() => {
    const parsedQuantity = Number(quantity) || 0;
    const parsedPrice =
      orderType === "LIMIT" ? Number(price) || 0 : (stats.lastPrice ?? 0);
    if (side === "BUY" && qtyType === "USD") return parsedQuantity;
    return parsedQuantity * parsedPrice;
  }, [orderType, price, qtyType, quantity, side, stats.lastPrice]);
  const serviceStates = useMemo(
    () => ({
      gateway: apiOnline ? "online" : "offline",
      stream: streamState,
      matching: lastBookUpdate
        ? "online"
        : streamState === "live"
          ? "waiting"
          : "offline",
      persistence: isLoadingMarketData
        ? "syncing"
        : apiOnline
          ? "online"
          : "offline",
    }),
    [apiOnline, isLoadingMarketData, lastBookUpdate, streamState],
  );
  const depositAssets = useMemo(
    () =>
      Array.from(
        new Set(["USD", selectedMarket?.base].filter(Boolean) as string[]),
      ),
    [selectedMarket?.base],
  );

  const refreshMarketData = useCallback(
    async (symbol = selectedSymbol) => {
      if (!symbol) {
        setBook(createEmptyBook(""));
        setTrades([]);
        return;
      }

      setIsLoadingMarketData(true);
      try {
        const [bookResponse, tradeResponse] = await Promise.all([
          apiRequest<OrderBookResponse>(`/markets/${symbol}/orderbook`),
          apiRequest<TradesResponse>(`/markets/${symbol}/trades?limit=200`),
        ]);

        setBook(pruneBook(bookResponse.orderbook ?? createEmptyBook(symbol)));
        setTrades(normalizeTrades(tradeResponse.trades ?? []));
        setApiOnline(true);
      } catch {
        setApiOnline(false);
        setBook(createEmptyBook(symbol));
        setTrades([]);
      } finally {
        setIsLoadingMarketData(false);
      }
    },
    [selectedSymbol],
  );

  const refreshAccount = useCallback(
    async (activeToken = token) => {
      if (!activeToken) return;

      try {
        const [walletResponse, orderResponse] = await Promise.all([
          apiRequest<WalletResponse>("/wallet", undefined, activeToken),
          apiRequest<OrdersResponse>("/orders", undefined, activeToken),
        ]);

        setWallets(walletResponse.wallets ?? {});
        setOrders(
          (orderResponse.orders ?? [])
            .filter(isOpenOrder)
            .slice()
            .sort((a, b) => b.id - a.id),
        );
      } catch (error) {
        setAuthMessage(getErrorMessage(error));
      }
    },
    [token],
  );

  const verifyToken = useCallback(
    async (magicToken: string) => {
      const cleanToken = magicToken.trim();
      if (!cleanToken) return;

      setLoginState("verifying");
      setAuthMessage("");

      try {
        const response = await apiRequest<VerifyResponse>(
          `/auth/verify?token=${encodeURIComponent(cleanToken)}`,
        );
        if (!response.token)
          throw new Error(response.error ?? "Verification failed");

        setToken(response.token);
        localStorage.setItem(TOKEN_STORAGE_KEY, response.token);
        setManualVerifyToken("");
        setDevMagicLink("");
        setLoginState("verified");
        setAuthMessage("Session verified. Wallet will sync as events arrive.");
        window.setTimeout(() => refreshAccount(response.token), 900);
      } catch (error) {
        setLoginState("error");
        setAuthMessage(getErrorMessage(error));
      }
    },
    [refreshAccount],
  );

  useEffect(() => {
    let cancelled = false;

    async function seedPrices(list: Market[]) {
      const seeded = await Promise.all(
        list.map(async (market) => {
          try {
            const response = await apiRequest<TradesResponse>(
              `/markets/${market.symbol}/trades?limit=1`,
            );
            return [market.symbol, response.trades?.[0]?.price] as const;
          } catch {
            return [market.symbol, undefined] as const;
          }
        }),
      );

      if (cancelled) return;
      setPrices((current) => {
        const next = { ...current };
        seeded.forEach(([symbol, price]) => {
          if (typeof price === "number" && next[symbol] === undefined)
            next[symbol] = price;
        });
        return next;
      });
    }

    async function loadMarkets() {
      try {
        const response = await apiRequest<MarketResponse>("/markets");
        if (!cancelled && response.markets?.length) {
          setMarkets(response.markets);
          setSelectedSymbol((current) =>
            response.markets!.some((market) => market.symbol === current)
              ? current
              : response.markets![0].symbol,
          );
          void seedPrices(response.markets);
        }
        if (!cancelled) setApiOnline(true);
      } catch {
        if (!cancelled) {
          setMarkets([]);
          setSelectedSymbol("");
          setApiOnline(false);
        }
      }
    }

    loadMarkets();

    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    const url = new URL(window.location.href);
    const magicToken = url.searchParams.get("token");

    if (window.location.pathname.includes("/auth/verify") && magicToken) {
      queueMicrotask(() => {
        verifyToken(magicToken);
      });
      window.history.replaceState(null, "", "/");
    }
  }, [verifyToken]);

  useEffect(() => {
    let cancelled = false;
    if (!selectedSymbol) {
      return;
    }

    const firstLoad = window.setTimeout(() => {
      if (!cancelled) refreshMarketData(selectedSymbol);
    }, 0);
    const interval = window.setInterval(() => {
      if (!cancelled) refreshMarketData(selectedSymbol);
    }, 5000);

    return () => {
      cancelled = true;
      window.clearTimeout(firstLoad);
      window.clearInterval(interval);
    };
  }, [refreshMarketData, selectedSymbol]);

  useEffect(() => {
    if (!token) {
      return;
    }

    const firstLoad = window.setTimeout(() => refreshAccount(token), 0);
    const interval = window.setInterval(() => refreshAccount(token), 4000);

    return () => {
      window.clearTimeout(firstLoad);
      window.clearInterval(interval);
    };
  }, [refreshAccount, token]);

  useEffect(() => {
    const timer = window.setTimeout(() => setStreamState("connecting"), 0);
    const subscribedSymbols = marketSymbolKey
      ? marketSymbolKey.split(",")
      : selectedSymbol
        ? [selectedSymbol]
        : [];
    const ws = new WebSocket(WS_URL);
    let closedByEffect = false;

    ws.addEventListener("open", () => {
      setStreamState("live");
      if (selectedSymbol) {
        ws.send(
          JSON.stringify({
            type: "SUBSCRIBE_ORDERBOOK",
            symbol: selectedSymbol,
          }),
        );
      }
      subscribedSymbols.forEach((symbol) => {
        ws.send(JSON.stringify({ type: "SUBSCRIBE_TRADES", symbol }));
      });
      if (userId) {
        ws.send(JSON.stringify({ type: "SUBSCRIBE_WALLET", userId }));
      }
    });

    ws.addEventListener("message", (event) => {
      try {
        const message = JSON.parse(event.data) as StreamMessage;

        if ("symbol" in message) {
          const streamed =
            message.type === "TRADE_UPDATE"
              ? message.trades
              : message.delta.trades;
          const latest = streamed[streamed.length - 1]?.price;
          if (typeof latest === "number") {
            setPrices((current) =>
              current[message.symbol] === latest
                ? current
                : { ...current, [message.symbol]: latest },
            );
          }
        }

        if ("symbol" in message && message.symbol !== selectedSymbol) return;

        if (message.type === "ORDERBOOK_UPDATE") {
          setBook((current) =>
            applyOrderBookDelta(
              current.symbol === selectedSymbol
                ? current
                : createEmptyBook(selectedSymbol),
              message.delta,
            ),
          );
          if (message.delta.trades.length > 0) {
            setTrades((current) =>
              mergeTrades(current, normalizeTrades(message.delta.trades)),
            );
          }
          setLastBookUpdate(new Date().toISOString());
        }

        if (message.type === "TRADE_UPDATE") {
          setTrades((current) =>
            mergeTrades(current, normalizeTrades(message.trades)),
          );
          setLastBookUpdate(new Date().toISOString());
        }

        if (message.type === "WALLET_UPDATE") {
          setWallets(message.wallets);
        }
      } catch {
        setStreamState("degraded");
      }
    });

    ws.addEventListener("error", () => setStreamState("degraded"));
    ws.addEventListener("close", () => {
      if (!closedByEffect) setStreamState("offline");
    });

    return () => {
      closedByEffect = true;
      window.clearTimeout(timer);
      ws.close();
    };
  }, [marketSymbolKey, selectedSymbol, userId]);

  useEffect(() => {
    let cancelled = false;
    let previous: { orders: number; at: number } | null = null;

    async function pollBot() {
      try {
        const status = await apiRequest<BotStatus>("/bot/status");
        if (cancelled) return;

        const orders = status.markets.reduce(
          (total, market) => total + (market.state?.ordersPlaced ?? 0),
          0,
        );
        const at = Date.now();

        if (previous && at > previous.at) {
          const rate = ((orders - previous.orders) / (at - previous.at)) * 1000;
          setBotOrdersPerSec(Math.max(0, Math.round(rate)));
        }

        previous = { orders, at };
        setBotStatus(status);
      } catch {
        if (!cancelled) {
          setBotStatus(null);
          setBotOrdersPerSec(null);
        }
      }
    }

    pollBot();
    const poll = window.setInterval(pollBot, 1000);

    return () => {
      cancelled = true;
      window.clearInterval(poll);
    };
  }, []);

  async function toggleBot() {
    const next = botStatus?.running ? "stop" : "start";
    setBotBusy(true);
    try {
      await apiRequest(`/bot/${next}`, { method: "POST" });
      setBotStatus((current) =>
        current ? { ...current, running: next === "start" } : current,
      );
      if (next === "stop") setBotOrdersPerSec(0);
    } catch {
      void 0;
    } finally {
      setBotBusy(false);
    }
  }

  function selectMarket(symbol: string) {
    const nextMarket = markets.find((market) => market.symbol === symbol);
    if (!nextMarket) return;
    setSelectedSymbol(symbol);
    setBook(createEmptyBook(symbol));
    setTrades([]);
    setPrice("");
    setDepositAsset("USD");
    if (side === "SELL") setQtyType("COIN");
    if (!depositAssets.includes(nextMarket.base)) setDepositAsset("USD");
  }

  function selectSide(nextSide: Side) {
    setSide(nextSide);
    if (nextSide === "SELL") setQtyType("COIN");
  }

  async function requestMagicLink(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!email.trim()) return;

    setLoginState("sending");
    setAuthMessage("");
    setDevMagicLink("");

    try {
      const response = await apiRequest<MagicLinkResponse>("/auth/magic-link", {
        method: "POST",
        body: JSON.stringify({ email: email.trim() }),
      });

      setLoginState("sent");
      setDevMagicLink(response.link ?? "");
      setAuthMessage(
        response.link
          ? "Magic link generated. You can verify it here for local dev."
          : "Magic link sent.",
      );
    } catch (error) {
      setLoginState("error");
      setAuthMessage(getErrorMessage(error));
    }
  }

  async function submitManualVerify(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    await verifyToken(manualVerifyToken);
  }

  async function verifyDevLink() {
    if (!devMagicLink) return;
    const link = new URL(devMagicLink);
    const magicToken = link.searchParams.get("token");
    if (magicToken) await verifyToken(magicToken);
  }

  function logout() {
    localStorage.removeItem(TOKEN_STORAGE_KEY);
    setToken("");
    setWallets({});
    setOrders([]);
    setAuthMessage("");
    setLoginState("idle");
  }

  async function placeOrder(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();

    if (!selectedMarket) {
      setOrderState("error");
      setOrderMessage("Market data is not available yet.");
      return;
    }

    if (!token || !userId) {
      setOrderState("error");
      setOrderMessage("Sign in before placing live orders.");
      return;
    }

    const parsedQuantity = Number(quantity);
    const parsedPrice = Number(price || stats.lastPrice || 0);

    if (!Number.isFinite(parsedQuantity) || parsedQuantity <= 0) {
      setOrderState("error");
      setOrderMessage("Enter a valid quantity.");
      return;
    }

    if (
      orderType === "LIMIT" &&
      (!Number.isFinite(parsedPrice) || parsedPrice <= 0)
    ) {
      setOrderState("error");
      setOrderMessage("Enter a valid limit price.");
      return;
    }

    setOrderState("submitting");
    setOrderMessage("");

    try {
      const response = await apiRequest<OrderResponse>(
        "/orders",
        {
          method: "POST",
          body: JSON.stringify({
            symbol: selectedMarket.symbol,
            side,
            type: orderType,
            price:
              orderType === "LIMIT"
                ? parsedPrice
                : (stats.lastPrice ?? parsedPrice),
            quantity: parsedQuantity,
            qtytype: side === "BUY" ? qtyType : "COIN",
          }),
        },
        token,
      );

      if (!response.order) throw new Error(response.error ?? "Order rejected");

      setOrders((current) =>
        [response.order!, ...current].filter(isOpenOrder).slice(0, 20),
      );
      setOrderState("success");
      setOrderMessage(`${side} ${orderType.toLowerCase()} order accepted.`);
      window.setTimeout(() => {
        refreshAccount(token);
        refreshMarketData(selectedMarket.symbol);
      }, 800);
    } catch (error) {
      setOrderState("error");
      setOrderMessage(getErrorMessage(error));
    }
  }

  async function depositFunds() {
    if (!token) {
      setAuthMessage("Sign in before depositing funds.");
      return;
    }

    const amount = Number(depositAmount);
    if (!Number.isFinite(amount) || amount <= 0) {
      setAuthMessage("Enter a valid deposit amount.");
      return;
    }

    try {
      await apiRequest(
        "/wallet/deposit",
        {
          method: "POST",
          body: JSON.stringify({ asset: depositAsset, amount }),
        },
        token,
      );

      setWallets((current) => ({
        ...current,
        [depositAsset]: {
          available: (current[depositAsset]?.available ?? 0) + amount,
          locked: current[depositAsset]?.locked ?? 0,
        },
      }));
      setAuthMessage(`${depositAsset} deposit queued.`);
      window.setTimeout(() => refreshAccount(token), 900);
    } catch (error) {
      setAuthMessage(getErrorMessage(error));
    }
  }

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="brand-lockup">
          <div className="brand-mark">EX</div>
          <div>
            <div className="brand-title">Exness Exchange</div>
            <div className="brand-subtitle">Live distributed trading stack</div>
          </div>
        </div>

        <label className="market-search">
          <Search size={17} />
          <input
            value={searchTerm}
            onChange={(event) => setSearchTerm(event.target.value)}
            placeholder="Search markets"
          />
        </label>

        <div className="topbar-actions">
          <StatusPill
            tone={apiOnline ? "good" : "bad"}
            icon={<Activity size={15} />}>
            Gateway {apiOnline ? "online" : "offline"}
          </StatusPill>
          <StatusPill
            tone={
              streamState === "live"
                ? "good"
                : streamState === "connecting"
                  ? "warn"
                  : "bad"
            }
            icon={<Radio size={15} />}>
            Stream {streamState}
          </StatusPill>
          <button
            className="icon-button"
            type="button"
            aria-label="Notifications"
            title="Notifications">
            <Bell size={18} />
          </button>
        </div>
      </header>

      <main className="exchange-grid">
        <aside className="left-rail">
          <section className="panel market-panel">
            <PanelTitle
              icon={<BarChart3 size={18} />}
              label="Markets"
              action={`${filteredMarkets.length}`}
            />
            <div className="market-list">
              {filteredMarkets.length === 0 ? (
                <div className="empty-state">No markets from backend.</div>
              ) : (
                filteredMarkets.map((market) => (
                  <button
                    className={`market-row ${selectedMarket && market.symbol === selectedMarket.symbol ? "active" : ""}`}
                    key={market.symbol}
                    type="button"
                    onClick={() => selectMarket(market.symbol)}>
                    <span>
                      <strong>{market.label}</strong>
                      <small>{market.symbol}</small>
                    </span>
                    <span className="market-row-price">
                      <strong>
                        {formatOptionalPrice(prices[market.symbol])}
                      </strong>
                      <small className="market-meta">backend</small>
                    </span>
                  </button>
                ))
              )}
            </div>
          </section>

          <section className="panel system-panel">
            <PanelTitle
              icon={<Database size={18} />}
              label="System"
              action="mesh"
            />
            <div className="system-flow">
              {systemNodes.map((node) => {
                const Icon = node.icon;
                return (
                  <div className="system-node" key={node.key}>
                    <div
                      className={`node-light ${stateTone(serviceStates[node.key])}`}
                    />
                    <Icon size={17} />
                    <span>{node.label}</span>
                    <small>{serviceStates[node.key]}</small>
                  </div>
                );
              })}
            </div>
          </section>

          <section className="panel bot-panel">
            <PanelTitle
              icon={<Zap size={18} />}
              label="Liquidity Bot"
              action={botStatus ? `${botStatus.intervalMs}ms` : "-"}
            />
            <div className="bot-rate">
              <strong>
                {botOrdersPerSec === null ? "—" : botOrdersPerSec}
              </strong>
              <small>orders / sec</small>
            </div>
            <button
              className={`bot-toggle ${botStatus?.running ? "on" : "off"}`}
              disabled={botBusy}
              onClick={toggleBot}
              type="button">
              {botBusy
                ? "Working…"
                : botStatus?.running
                  ? "Stop Bot"
                  : "Start Bot"}
            </button>
          </section>
        </aside>

        <section className="center-stage">
          {selectedMarket ? (
            <>
              <section className="market-header">
                <div>
                  <div className="eyebrow">Spot</div>
                  <h1>{selectedMarket.label}</h1>
                </div>
                <Metric
                  label="Last Trade"
                  value={formatOptionalCurrency(stats.lastPrice)}
                  tone={stats.change >= 0 ? "good" : "bad"}
                />
                <Metric
                  label="Session Change"
                  value={
                    stats.hasTrades
                      ? `${stats.change >= 0 ? "+" : ""}${stats.change.toFixed(2)}%`
                      : "-"
                  }
                  tone={stats.change >= 0 ? "good" : "bad"}
                />
                <Metric
                  label="High"
                  value={formatOptionalCurrency(stats.high)}
                />
                <Metric label="Low" value={formatOptionalCurrency(stats.low)} />
                <Metric label="Mid" value={formatOptionalCurrency(stats.mid)} />
              </section>

              <TradeChart market={selectedMarket} trades={trades} />

              <div className="market-depth-grid">
                <OrderBookPanel
                  book={book}
                  lastPrice={stats.lastPrice}
                  market={selectedMarket}
                  midPrice={stats.mid}
                />
                <TradeTape trades={trades} />
              </div>
            </>
          ) : (
            <section className="panel backend-empty-panel">
              <PanelTitle
                icon={<Database size={18} />}
                label="Backend Data"
                action="waiting"
              />
              <div className="empty-state">
                Start the gateway and persistence service to load markets.
              </div>
            </section>
          )}
        </section>

        <aside className="right-rail">
          <AuthPanel
            authMessage={authMessage}
            devMagicLink={devMagicLink}
            email={email}
            loginState={loginState}
            manualVerifyToken={manualVerifyToken}
            onDevLinkVerify={verifyDevLink}
            onEmailChange={setEmail}
            onLogout={logout}
            onMagicLinkSubmit={requestMagicLink}
            onManualTokenChange={setManualVerifyToken}
            onManualVerifySubmit={submitManualVerify}
            token={token}
            userId={userId}
          />

          <section className="panel ticket-panel">
            <PanelTitle
              icon={<CircleDollarSign size={18} />}
              label="Order Ticket"
              action={selectedMarket?.symbol ?? "no market"}
            />
            <form className="ticket-form" onSubmit={placeOrder}>
              <div className="segmented">
                <button
                  className={side === "BUY" ? "active buy" : ""}
                  type="button"
                  onClick={() => selectSide("BUY")}>
                  <ArrowDownLeft size={16} />
                  Buy
                </button>
                <button
                  className={side === "SELL" ? "active sell" : ""}
                  type="button"
                  onClick={() => selectSide("SELL")}>
                  <ArrowUpRight size={16} />
                  Sell
                </button>
              </div>

              <div className="segmented compact">
                <button
                  className={orderType === "LIMIT" ? "active" : ""}
                  type="button"
                  onClick={() => setOrderType("LIMIT")}>
                  Limit
                </button>
                <button
                  className={orderType === "MARKET" ? "active" : ""}
                  type="button"
                  onClick={() => setOrderType("MARKET")}>
                  Market
                </button>
              </div>

              {side === "BUY" && (
                <div className="segmented compact">
                  <button
                    className={qtyType === "COIN" ? "active" : ""}
                    type="button"
                    onClick={() => setQtyType("COIN")}>
                    {selectedMarket?.base ?? "COIN"}
                  </button>
                  <button
                    className={qtyType === "USD" ? "active" : ""}
                    type="button"
                    onClick={() => setQtyType("USD")}>
                    USD
                  </button>
                </div>
              )}

              <LabeledInput
                label={
                  side === "BUY" && qtyType === "USD" ? "Spend" : "Quantity"
                }
                suffix={
                  side === "BUY" && qtyType === "USD"
                    ? "USD"
                    : (selectedMarket?.base ?? "COIN")
                }
                value={quantity}
                onChange={setQuantity}
              />
              <LabeledInput
                disabled={orderType === "MARKET"}
                label="Price"
                suffix="USD"
                value={orderType === "MARKET" ? "Market" : price}
                placeholder={
                  stats.lastPrice ? String(stats.lastPrice) : "No trades yet"
                }
                onChange={setPrice}
              />

              <div className="ticket-summary">
                <span>Est. notional</span>
                <strong>
                  {formatOptionalCurrency(estimatedNotional || undefined)}
                </strong>
              </div>

              <button
                className={`primary-action ${side === "SELL" ? "sell" : "buy"}`}
                disabled={orderState === "submitting"}
                type="submit">
                {orderState === "submitting" ? (
                  <RefreshCw size={17} className="spin" />
                ) : (
                  <TrendingUp size={17} />
                )}
                {side === "BUY" ? "Place Buy" : "Place Sell"}
              </button>
              {orderMessage && (
                <div className={`form-message ${orderState}`}>
                  {orderMessage}
                </div>
              )}
            </form>
          </section>

          <WalletPanel
            depositAmount={depositAmount}
            depositAsset={depositAsset}
            depositAssets={depositAssets}
            market={selectedMarket}
            onDeposit={depositFunds}
            onDepositAmountChange={setDepositAmount}
            onDepositAssetChange={setDepositAsset}
            wallets={wallets}
          />

          <OrdersPanel orders={orders} />
        </aside>
      </main>
    </div>
  );
}

function AuthPanel({
  authMessage,
  devMagicLink,
  email,
  loginState,
  manualVerifyToken,
  onDevLinkVerify,
  onEmailChange,
  onLogout,
  onMagicLinkSubmit,
  onManualTokenChange,
  onManualVerifySubmit,
  token,
  userId,
}: {
  authMessage: string;
  devMagicLink: string;
  email: string;
  loginState: string;
  manualVerifyToken: string;
  onDevLinkVerify: () => void;
  onEmailChange: (value: string) => void;
  onLogout: () => void;
  onMagicLinkSubmit: (event: FormEvent<HTMLFormElement>) => void;
  onManualTokenChange: (value: string) => void;
  onManualVerifySubmit: (event: FormEvent<HTMLFormElement>) => void;
  token: string;
  userId: number | null;
}) {
  return (
    <section className="panel auth-panel">
      <PanelTitle
        icon={<Wallet size={18} />}
        label="Account"
        action={token ? `UID ${userId ?? "-"}` : "guest"}
      />
      {token ? (
        <div className="signed-in-box">
          <div>
            <span>Session</span>
            <strong>Verified</strong>
          </div>
          <button className="ghost-button" type="button" onClick={onLogout}>
            <LogOut size={16} />
            Logout
          </button>
        </div>
      ) : (
        <div className="auth-forms">
          <form className="stack-form" onSubmit={onMagicLinkSubmit}>
            <label>
              Email
              <input
                value={email}
                onChange={(event) => onEmailChange(event.target.value)}
                placeholder="trader@example.com"
                type="email"
              />
            </label>
            <button
              className="secondary-action"
              disabled={loginState === "sending"}
              type="submit">
              {loginState === "sending" ? (
                <RefreshCw size={16} className="spin" />
              ) : (
                <ShieldCheck size={16} />
              )}
              Send Link
            </button>
          </form>

          {devMagicLink && (
            <button
              className="ghost-button full-width"
              type="button"
              onClick={onDevLinkVerify}>
              <Zap size={16} />
              Verify Generated Link
            </button>
          )}

          <form className="stack-form" onSubmit={onManualVerifySubmit}>
            <label>
              Verification token
              <input
                value={manualVerifyToken}
                onChange={(event) => onManualTokenChange(event.target.value)}
                placeholder="eyJhbGciOi..."
              />
            </label>
            <button
              className="ghost-button full-width"
              disabled={loginState === "verifying"}
              type="submit">
              {loginState === "verifying" ? (
                <RefreshCw size={16} className="spin" />
              ) : (
                <Zap size={16} />
              )}
              Verify
            </button>
          </form>
        </div>
      )}
      {authMessage && (
        <div className={`form-message ${loginState}`}>{authMessage}</div>
      )}
    </section>
  );
}

function TradeChart({ market, trades }: { market: Market; trades: Trade[] }) {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const chartRef = useRef<IChartApi | null>(null);
  const candlesRef = useRef<ISeriesApi<"Candlestick"> | null>(null);
  const volumeRef = useRef<ISeriesApi<"Histogram"> | null>(null);
  const currentRef = useRef<CandlestickData<UTCTimestamp> | null>(null);
  const readyRef = useRef(false);
  const [hasCandles, setHasCandles] = useState(false);
  const [chartInterval, setChartInterval] = useState<ChartInterval>("1s");
  const bucketSeconds = CHART_INTERVALS.find(
    (item) => item.id === chartInterval,
  )!.seconds;

  useEffect(() => {
    const container = containerRef.current;
    if (!container) return;

    const styles = getComputedStyle(document.documentElement);
    const token = (name: string, fallback: string) =>
      styles.getPropertyValue(name).trim() || fallback;
    const green = token("--green", "#24c18a");
    const red = token("--red", "#ff5d73");
    const grid = token("--line-soft", "rgba(255,255,255,0.07)");

    const chart = createChart(container, {
      autoSize: true,
      layout: {
        background: { color: "transparent" },
        textColor: token("--muted", "#8d9aa7"),
        fontFamily: token("--sans", "Inter, sans-serif"),
      },
      grid: { vertLines: { color: grid }, horzLines: { color: grid } },
      rightPriceScale: { borderColor: grid },
      timeScale: { borderColor: grid, timeVisible: true, secondsVisible: true },
      crosshair: { mode: CrosshairMode.Normal },
    });

    candlesRef.current = chart.addSeries(CandlestickSeries, {
      upColor: green,
      downColor: red,
      borderUpColor: green,
      borderDownColor: red,
      wickUpColor: green,
      wickDownColor: red,
    });

    chartRef.current = chart;
    volumeRef.current = chart.addSeries(HistogramSeries, {
      priceFormat: { type: "volume" },
      priceScaleId: "volume",
    });
    chart
      .priceScale("volume")
      .applyOptions({ scaleMargins: { top: 0.8, bottom: 0 } });

    return () => {
      chart.remove();
      chartRef.current = null;
      candlesRef.current = null;
      volumeRef.current = null;
    };
  }, []);

  useEffect(() => {
    let cancelled = false;
    readyRef.current = false;
    currentRef.current = null;
    setHasCandles(false);

    async function loadCandles() {
      try {
        const response = await apiRequest<CandlesResponse>(
          `/markets/${market.symbol}/candles?interval=${chartInterval}&limit=500`,
        );
        if (cancelled || !candlesRef.current || !volumeRef.current) return;

        const candles = (response.candles ?? []).map((candle) => ({
          ...candle,
          time: candle.time as UTCTimestamp,
        }));
        candlesRef.current.setData(candles);
        volumeRef.current.setData(
          candles.map((candle) => ({
            time: candle.time,
            value: candle.volume,
            color:
              candle.close >= candle.open
                ? "rgba(36,193,138,0.45)"
                : "rgba(255,93,115,0.45)",
          })),
        );

        currentRef.current = candles.length
          ? candles[candles.length - 1]
          : null;
        readyRef.current = true;
        setHasCandles(candles.length > 0);
      } catch {
        if (!cancelled) setHasCandles(false);
      }
    }

    loadCandles();
    return () => {
      cancelled = true;
    };
  }, [chartInterval, market.symbol]);

  useEffect(() => {
    chartRef.current?.applyOptions({
      timeScale: { secondsVisible: bucketSeconds < 60 },
    });
  }, [bucketSeconds]);

  const latestTrade = trades[0];
  useEffect(() => {
    if (
      !readyRef.current ||
      !latestTrade ||
      !candlesRef.current ||
      !volumeRef.current
    )
      return;

    const seconds = Math.floor(
      new Date(latestTrade.created_at).getTime() / 1000,
    );
    const time = (seconds - (seconds % bucketSeconds)) as UTCTimestamp;
    const price = latestTrade.price;
    const open = currentRef.current;
    if (open && time < open.time) return;

    const next: CandlestickData<UTCTimestamp> =
      open && open.time === time
        ? {
            time,
            open: open.open,
            high: Math.max(open.high, price),
            low: Math.min(open.low, price),
            close: price,
          }
        : { time, open: price, high: price, low: price, close: price };

    currentRef.current = next;
    candlesRef.current.update(next);
    volumeRef.current.update({
      time,
      value: latestTrade.quantity,
      color:
        next.close >= next.open
          ? "rgba(36,193,138,0.45)"
          : "rgba(255,93,115,0.45)",
    });
    setHasCandles(true);
  }, [bucketSeconds, latestTrade]);

  return (
    <section className="chart-panel">
      <div className="chart-toolbar">
        <div className="chart-tabs">
          {CHART_INTERVALS.map((item) => (
            <button
              className={item.id === chartInterval ? "active" : ""}
              key={item.id}
              onClick={() => setChartInterval(item.id)}
              type="button">
              {item.label}
            </button>
          ))}
        </div>
        <StatusPill
          tone={hasCandles ? "good" : "neutral"}
          icon={<Activity size={15} />}>
          Backend {market.symbol}
        </StatusPill>
      </div>
      <div className="chart-frame real-chart-frame">
        <div className="chart-canvas" ref={containerRef} />
        {!hasCandles && (
          <div className="chart-empty chart-empty-overlay">
            <TrendingUp size={28} />
            <strong>No trades for {market.symbol} yet</strong>
            <span>
              Place matching buy and sell orders to generate real chart candles
              and tape entries.
            </span>
          </div>
        )}
      </div>
    </section>
  );
}

function OrderBookPanel({
  book,
  lastPrice,
  market,
  midPrice,
}: {
  book: OrderBook;
  lastPrice?: number;
  market: Market;
  midPrice?: number;
}) {
  const { askRows, bidRows, buyShare, maxTotal } = useMemo(() => {
    let running = 0;
    const asks = book.asks
      .slice(0, 12)
      .map((level) => ({ ...level, total: (running += level.quantity) }));
    const askDepth = running;

    running = 0;
    const bids = book.bids
      .slice(0, 12)
      .map((level) => ({ ...level, total: (running += level.quantity) }));
    const bidDepth = running;

    const combined = bidDepth + askDepth;
    return {
      askRows: asks,
      bidRows: bids,
      buyShare: combined > 0 ? (bidDepth / combined) * 100 : 50,
      maxTotal: Math.max(askDepth, bidDepth, Number.MIN_VALUE),
    };
  }, [book]);

  const isEmpty = askRows.length === 0 && bidRows.length === 0;
  const lastIsUp =
    lastPrice !== undefined && midPrice !== undefined
      ? lastPrice >= midPrice
      : true;

  return (
    <section className="panel depth-panel">
      <PanelTitle
        icon={<Activity size={18} />}
        label="Order Book"
        action="L2"
      />
      <div className="book-head">
        <span>Price ({market.quote})</span>
        <span>Size ({market.base})</span>
        <span>Total ({market.base})</span>
      </div>
      {isEmpty ? (
        <div className="empty-state">No live orders in this book.</div>
      ) : (
        <>
          <div className="book-levels ask-levels">
            {askRows
              .slice()
              .reverse()
              .map((level) => (
                <BookRow
                  key={`ask-${level.price}`}
                  level={level}
                  maxTotal={maxTotal}
                  side="SELL"
                />
              ))}
          </div>

          <div className="book-last">
            <strong className={lastIsUp ? "up" : "down"}>
              {formatMarketPrice(lastPrice ?? midPrice ?? 0)}
              {lastIsUp ? (
                <ArrowUpRight size={15} />
              ) : (
                <ArrowDownLeft size={15} />
              )}
            </strong>
            <span>mid {formatOptionalCurrency(midPrice)}</span>
          </div>

          <div className="book-levels bid-levels">
            {bidRows.map((level) => (
              <BookRow
                key={`bid-${level.price}`}
                level={level}
                maxTotal={maxTotal}
                side="BUY"
              />
            ))}
          </div>

          <div
            className="book-ratio"
            title={`${buyShare.toFixed(0)}% bids / ${(100 - buyShare).toFixed(0)}% asks`}>
            <span className="book-ratio-buy" style={{ width: `${buyShare}%` }}>
              {buyShare.toFixed(0)}%
            </span>
            <span
              className="book-ratio-sell"
              style={{ width: `${100 - buyShare}%` }}>
              {(100 - buyShare).toFixed(0)}%
            </span>
          </div>
        </>
      )}
    </section>
  );
}

function BookRow({
  level,
  maxTotal,
  side,
}: {
  level: BookLevel & { total: number };
  maxTotal: number;
  side: Side;
}) {
  const depthStyle = {
    "--depth": `${Math.min((level.total / maxTotal) * 100, 100)}%`,
  } as CSSProperties;

  return (
    <div
      className={`book-row ${side === "BUY" ? "bid" : "ask"}`}
      style={depthStyle}>
      <span>{formatMarketPrice(level.price)}</span>
      <span>{formatAmount(level.quantity)}</span>
      <span>{formatAmount(level.total)}</span>
    </div>
  );
}

function TradeTape({ trades }: { trades: Trade[] }) {
  return (
    <section className="panel tape-panel">
      <PanelTitle
        icon={<Clock size={18} />}
        label="Trades"
        action={`${trades.length}`}
      />
      <div className="trade-list">
        {trades.length === 0 ? (
          <div className="empty-state">No matched trades yet.</div>
        ) : (
          trades.slice(0, 100).map((trade) => (
            <div
              className={`trade-row ${trade.side === "BUY" ? "bid" : "ask"}`}
              key={trade.id}>
              <span>{formatMarketPrice(trade.price)}</span>
              <span>{formatAmount(trade.quantity)}</span>
              <span>{formatTime(trade.created_at)}</span>
            </div>
          ))
        )}
      </div>
    </section>
  );
}

function WalletPanel({
  depositAmount,
  depositAsset,
  depositAssets,
  market,
  onDeposit,
  onDepositAmountChange,
  onDepositAssetChange,
  wallets,
}: {
  depositAmount: string;
  depositAsset: string;
  depositAssets: string[];
  market: Market | null;
  onDeposit: () => void;
  onDepositAmountChange: (value: string) => void;
  onDepositAssetChange: (value: string) => void;
  wallets: WalletMap;
}) {
  const visibleAssets = Array.from(
    new Set(
      ["USD", market?.base, ...Object.keys(wallets)].filter(
        Boolean,
      ) as string[],
    ),
  ).slice(0, 8);

  return (
    <section className="panel wallet-panel">
      <PanelTitle
        icon={<Wallet size={18} />}
        label="Wallet"
        action="persisted"
      />
      <div className="wallet-list">
        {visibleAssets.length === 0 ? (
          <div className="empty-state">Sign in to sync wallet balances.</div>
        ) : (
          visibleAssets.map((asset) => {
            const balance = wallets[asset] ?? { available: 0, locked: 0 };
            return (
              <div className="wallet-row" key={asset}>
                <span>{asset}</span>
                <strong>{formatAmount(balance.available)}</strong>
                <small>{formatAmount(balance.locked)} locked</small>
              </div>
            );
          })
        )}
      </div>
      <div className="deposit-row with-asset">
        <select
          value={depositAsset}
          onChange={(event) => onDepositAssetChange(event.target.value)}>
          {depositAssets.map((asset) => (
            <option key={asset} value={asset}>
              {asset}
            </option>
          ))}
        </select>
        <input
          value={depositAmount}
          onChange={(event) => onDepositAmountChange(event.target.value)}
          inputMode="decimal"
        />
        <button className="ghost-button" type="button" onClick={onDeposit}>
          Deposit
        </button>
      </div>
    </section>
  );
}

function OrdersPanel({ orders }: { orders: Order[] }) {
  const openOrders = orders.filter(isOpenOrder);

  return (
    <section className="panel orders-panel">
      <PanelTitle
        icon={<ChevronDown size={18} />}
        label="Open Orders"
        action={`${openOrders.length}`}
      />
      <div className="order-list">
        {openOrders.length === 0 ? (
          <div className="empty-state">No live orders yet.</div>
        ) : (
          openOrders.slice(0, 8).map((order) => (
            <div className="order-row" key={order.id}>
              <span className={order.side === "BUY" ? "positive" : "negative"}>
                {order.side}
              </span>
              <strong>{order.symbol}</strong>
              <small>
                {formatAmount(Math.max(order.quantity - order.filled, 0))} @{" "}
                {formatMarketPrice(order.price)}
              </small>
            </div>
          ))
        )}
      </div>
    </section>
  );
}

function LabeledInput({
  disabled,
  label,
  onChange,
  placeholder,
  suffix,
  value,
}: {
  disabled?: boolean;
  label: string;
  onChange: (value: string) => void;
  placeholder?: string;
  suffix: string;
  value: string;
}) {
  return (
    <label className="labeled-input">
      <span>{label}</span>
      <div>
        <input
          disabled={disabled}
          inputMode="decimal"
          onChange={(event) => onChange(event.target.value)}
          placeholder={placeholder}
          value={value}
        />
        <small>{suffix}</small>
      </div>
    </label>
  );
}

function Metric({
  label,
  tone = "neutral",
  value,
}: {
  label: string;
  tone?: "good" | "bad" | "neutral";
  value: string;
}) {
  return (
    <div className={`metric ${tone}`}>
      <span>{label}</span>
      <strong>{value}</strong>
    </div>
  );
}

function PanelTitle({
  action,
  icon,
  label,
}: {
  action?: string;
  icon: ReactNode;
  label: string;
}) {
  return (
    <div className="panel-title">
      <span>
        {icon}
        {label}
      </span>
      {action && <small>{action}</small>}
    </div>
  );
}

function StatusPill({
  children,
  icon,
  tone,
}: {
  children: ReactNode;
  icon: ReactNode;
  tone: "good" | "bad" | "warn" | "neutral";
}) {
  return (
    <span className={`status-pill ${tone}`}>
      {icon}
      {children}
    </span>
  );
}

async function apiRequest<T>(
  path: string,
  options?: RequestInit,
  token?: string,
): Promise<T> {
  const headers = new Headers(options?.headers);
  if (options?.body && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }
  if (token) {
    headers.set("token", token);
  }

  const response = await fetch(`${API_BASE}${path}`, {
    ...options,
    headers,
  });
  const contentType = response.headers.get("content-type") ?? "";
  const payload = contentType.includes("application/json")
    ? await response.json()
    : await response.text();

  if (!response.ok) {
    const possibleError =
      payload && typeof payload === "object" && "error" in payload
        ? String(payload.error)
        : "Request failed";
    throw new Error(possibleError);
  }

  return payload as T;
}

function createEmptyBook(symbol: string): OrderBook {
  return {
    symbol,
    bids: [],
    asks: [],
  };
}

function isOpenOrder(order: Order) {
  return Number(order.quantity) - Number(order.filled ?? 0) > 0.00000001;
}

function applyOrderBookDelta(
  current: OrderBook,
  delta: OrderBookMessage["delta"],
): OrderBook {
  return {
    symbol: current.symbol,
    bids: applyLevels(current.bids, delta.bids, "BUY"),
    asks: applyLevels(current.asks, delta.asks, "SELL"),
  };
}

function pruneBook(book: OrderBook): OrderBook {
  return {
    symbol: book.symbol,
    bids: (book.bids ?? []).filter((level) => level.quantity > DUST),
    asks: (book.asks ?? []).filter((level) => level.quantity > DUST),
  };
}

function applyLevels(current: BookLevel[], updates: BookLevel[], side: Side) {
  const levels = new Map(current.map((level) => [level.price, level.quantity]));
  updates.forEach((level) => {
    if (level.quantity <= DUST) {
      levels.delete(level.price);
    } else {
      levels.set(level.price, level.quantity);
    }
  });

  return Array.from(levels, ([price, quantity]) => ({ price, quantity }))
    .sort((a, b) => (side === "BUY" ? b.price - a.price : a.price - b.price))
    .slice(0, 40);
}

function normalizeTrades(incoming: StreamTrade[]): Trade[] {
  return incoming
    .map((trade, index, all) => {
      const previous = all[index + 1];
      const side: Side =
        previous && trade.price < previous.price ? "SELL" : "BUY";

      return {
        id: `${trade.id ?? trade.created_at ?? Date.now()}-${trade.price}-${trade.quantity}`,
        side,
        price: Number(trade.price),
        quantity: Number(trade.quantity),
        created_at: trade.created_at ?? new Date().toISOString(),
      };
    })
    .filter(
      (trade) =>
        Number.isFinite(trade.price) && Number.isFinite(trade.quantity),
    )
    .sort(
      (a, b) =>
        new Date(b.created_at).getTime() - new Date(a.created_at).getTime(),
    );
}

function mergeTrades(current: Trade[], incoming: Trade[]) {
  const byId = new Map<string, Trade>();
  [...incoming, ...current].forEach((trade) => {
    byId.set(trade.id, trade);
  });

  return [...byId.values()]
    .sort(
      (a, b) =>
        new Date(b.created_at).getTime() - new Date(a.created_at).getTime(),
    )
    .slice(0, 300);
}

function buildStats(book: OrderBook, trades: Trade[]) {
  const prices = trades.map((trade) => trade.price);
  const lastPrice = trades[0]?.price;
  const firstPrice = trades[trades.length - 1]?.price;
  const bestBid = book.bids[0]?.price;
  const bestAsk = book.asks[0]?.price;
  const mid = bestBid && bestAsk ? (bestBid + bestAsk) / 2 : lastPrice;
  const change =
    lastPrice && firstPrice ? ((lastPrice - firstPrice) / firstPrice) * 100 : 0;

  return {
    hasTrades: trades.length > 0,
    lastPrice,
    high: prices.length ? Math.max(...prices) : undefined,
    low: prices.length ? Math.min(...prices) : undefined,
    mid,
    change,
  };
}

function getUserIdFromToken(token: string) {
  if (!token) return null;
  try {
    const payload = token.split(".")[1];
    if (!payload) return null;
    const normalized = payload.replace(/-/g, "+").replace(/_/g, "/");
    const padded = normalized.padEnd(Math.ceil(normalized.length / 4) * 4, "=");
    const parsed = JSON.parse(atob(padded)) as {
      userId?: number | string;
      exp?: number;
    };
    if (parsed.exp && parsed.exp * 1000 < Date.now()) return null;
    const userId = Number(parsed.userId);
    return Number.isFinite(userId) ? userId : null;
  } catch {
    return null;
  }
}

function getErrorMessage(error: unknown) {
  return error instanceof Error ? error.message : "Something went wrong.";
}

function formatCurrency(value: number) {
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: value > 100 ? 2 : 5,
  }).format(value);
}

function formatOptionalCurrency(value?: number) {
  return typeof value === "number" && Number.isFinite(value)
    ? formatCurrency(value)
    : "-";
}

function formatOptionalPrice(value?: number) {
  return typeof value === "number" && Number.isFinite(value)
    ? formatMarketPrice(value)
    : "No trades";
}

function formatMarketPrice(value: number) {
  return new Intl.NumberFormat("en-US", {
    maximumFractionDigits: value > 100 ? 2 : 5,
    minimumFractionDigits: value > 100 ? 2 : 4,
  }).format(value);
}

function formatAmount(value: number) {
  return new Intl.NumberFormat("en-US", {
    maximumFractionDigits: 6,
  }).format(value);
}

function formatTime(value: string) {
  return new Intl.DateTimeFormat("en-US", {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  }).format(new Date(value));
}

function stateTone(state: string) {
  if (state === "online" || state === "live") return "good";
  if (state === "syncing" || state === "connecting" || state === "waiting")
    return "warn";
  return "bad";
}

export default App;
