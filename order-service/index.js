import express from "express";
import { Kafka } from "kafkajs";

const app = express();

const PORT = 3001;


const kafka = new Kafka({
    clientId: "order-service",
    brokers: ["localhost:9092"],
  });

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: "order-service" });

const createConsumer = async () => {
    try {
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
    } catch (error) {
        console.log("error in connecting to kafka", error);
    }
}

app.use(express.json());

app.use((err, req, res, next) => {
    res.status(err.statusCode || 500);
    res.json({
        message: err.message,
        stack: err.stack,
    });
});




app.listen(PORT, () => {
    createConsumer();
    console.log(`Order service is running on port ${PORT}`);
});