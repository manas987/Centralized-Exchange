import { Kafka } from "kafkajs";

export async function createConsumer({
  kafka,
  groupId,
  topic,
  onMessage,
  seekOffset,
}: {
  kafka: Kafka;
  groupId: string;
  topic: string;
  seekOffset?: string;
  onMessage: (data: { value: any; message: any }) => Promise<void>;
}) {
  const consumer = kafka.consumer({ groupId });

  await consumer.connect();

  await consumer.subscribe({ topic, fromBeginning: true });

  if (seekOffset) {
    consumer.seek({
      topic,
      partition: 0,
      offset: seekOffset,
    });
  }

  await consumer.run({
    eachMessage: async ({ message }) => {
      const value = message.value?.toString();

      await onMessage({
        value: value ? JSON.parse(value) : null,
        message,
      });
    },
  });

  return consumer;
}
