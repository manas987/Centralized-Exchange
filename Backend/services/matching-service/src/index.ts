import "dotenv/config";
import { createKafka } from "../../../shared/kafka";
import { createConsumer } from "../../../shared/kafka/consumer";
import { asks, bids, matching_engine, Order } from "./maching_engine";
import { createProducer } from "../../../shared/kafka/producer";
import { OrderedMap } from "js-sdsl";

async function start() {
  const kafka = createKafka("matching_service");
  const producertemp = createProducer(kafka);

  await createConsumer({
    kafka,
    groupId: "matching_group",
    topic: "orders_created",
    onMessage: async ({ value }) => {
      const delta = await matching_engine(value);
      const producer = await producertemp;
      await producer.send({
        topic: "order_completed",
        value: {
          symbol: delta.symbol,
          delta: delta.delta,

          bigDeltaBids: [...delta.bigDeltaBids.entries()],

          bigDeltaAsks: [...delta.bigDeltaAsks.entries()],
        },
      });
    },
  });
}

async function recoverState() {
  const snapshot = await fetch(
    "http://localhost:4005/snapshot/orderbooks",
  ).then((r) => r.json());

  for (const [symbol, levels] of Object.entries(snapshot.bids)) {
    const book = new OrderedMap<number, Order[]>();

    for (const [price, orders] of levels as any) {
      book.setElement(Number(price), orders);
    }

    bids.set(symbol, book);
  }

  for (const [symbol, levels] of Object.entries(snapshot.asks)) {
    const book = new OrderedMap<number, Order[]>();

    for (const [price, orders] of levels as any) {
      book.setElement(Number(price), orders);
    }

    asks.set(symbol, book);
  }

  console.log("matching engine recovered");
}

async function bootstrap() {
  await recoverState();
  await start();
}

bootstrap().catch(console.error);
