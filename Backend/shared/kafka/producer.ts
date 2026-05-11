import { Kafka } from "kafkajs";

export async function createProducer(kafka: Kafka) {
  const kafkaProducer = kafka.producer();

  await kafkaProducer.connect();

  return {
    send: async ({ topic, value }: { topic: string; value: any }) => {
      await kafkaProducer.send({
        topic,
        messages: [
          {
            value: JSON.stringify(value),
          },
        ],
      });
    },
  };
}

/*
import { kafka } from "./kafka";

const producer = kafka.producer();

export const sendTradeExecuted = async (trade: any) => {
  await producer.connect();

  await producer.send({
    topic: "trades",
    messages: [
      {
        value: JSON.stringify({
          event: "trade.executed",
          data: trade,
        }),
      },
    ],
  });

  console.log("Trade executed event sent");¯
};
*/
