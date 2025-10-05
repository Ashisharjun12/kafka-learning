import express from "express";
import { Kafka } from "kafkajs";

const app = express();


const PORT = 3003;

const kafka = new Kafka({
    clientId: "analytic-service",
    brokers: ["localhost:9092"],
});
const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: "analytic-service" });

const createConsumer = async () => {
    await producer.connect();
    await consumer.connect();
    console.log("connected to kafka");
    
    await consumer.subscribe({ topic: "payment-topic" });
    await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
            console.log("payment data received from kafka", message.value.toString());
        },
    });
    console.log("Consumer started and subscribed to payment-topic");
}



app.listen(PORT, () => {
    createConsumer();
    console.log(`Analytic service is running on port ${PORT}`);
});