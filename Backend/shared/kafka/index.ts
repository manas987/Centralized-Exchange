import { Kafka } from "kafkajs";

export const createKafka = (clientId: string) => {
  return new Kafka({
    clientId,
    brokers: [process.env.KAFKA_BROKER || "localhost:9092"],
  });
};


/*
import { Kafka } from "kafkajs";

export const kafka = new Kafka({
  clientId: "matching-service",
  brokers: ["localhost:9092"],
});
*/
