import { Kafka } from "kafkajs";

export async function createConsumer({
  kafka,
  groupId,
  topic,
  onMessage,
  seekOffset,
  fromBeginning,
}: {
  kafka: Kafka;
  groupId: string;
  topic: string;
  seekOffset?: string;
  fromBeginning?: boolean;
  onMessage: (data: { value: any; message: any }) => Promise<void>;
}) {
  const consumer = kafka.consumer({ groupId });

  await consumer.connect();

  await consumer.subscribe({
    topic,
    fromBeginning: fromBeginning ?? (seekOffset != null),
  });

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
      let parsedValue = null;

      if (value) {
        try {
          parsedValue = JSON.parse(value);
        } catch (err) {
          console.warn(`Skipping invalid Kafka payload on ${topic}`, err);
          return;
        }
      }

      await onMessage({
        value: parsedValue,
        message,
      });
    },
  });

  return consumer;
}
