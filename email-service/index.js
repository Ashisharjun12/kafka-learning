import express from "express";
import { Kafka } from "kafkajs";

const app = express();

const PORT = 3002;

const kafka = new Kafka({
    clientId: "email-service",
    brokers: ["localhost:9092"],
});
const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: "email-service" });

const createConsumer = async () => {
    await producer.connect();
    await consumer.connect();
    console.log("connected to kafka");
    
    await consumer.subscribe({ topic: "email-topic" });
}






app.listen(PORT, () => {
    createConsumer();
    console.log(`Email service is running on port ${PORT}`);
});




