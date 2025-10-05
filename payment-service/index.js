import express from "express";
import { Kafka } from "kafkajs";

const app = express();
const PORT = 8000;

app.use(express.json());

const kafka = new Kafka({
  clientId: "payment-service",
  brokers: ["localhost:9092"],
});

const producer = kafka.producer();


const connectToKafka = async () => {
  try {
    await producer.connect();
    console.log("connectd to kafka");
  } catch (error) {
    console.log("error in  connecting kafka :", error);
  }
};

connectToKafka();

app.post("/payment", async (req, res) => {
  const { cart } = req.body;

  const userId = "123";

  //payment process service
  const paymentData = {
    userId,
    cart,
    status: "success",
    amount: cart.total || 500,
    createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
  };

  //send to kafka

  await producer.send({
    topic: "payment-topic",
    messages: [{ key: userId, value: JSON.stringify(paymentData) }],
  });
  console.log("payment data sent to kafka");

  res.status(200).json({
    success: true,
    message: "Payment processed successfully",
    data: paymentData,
  });
});

app.use((err, req, res, next) => {
  res.status(err.statusCode || 500);
  res.json({
    message: err.message,
    stack: err.stack,
  });
});

app.listen(PORT, () => {
  console.log(`Payment service is running on port ${PORT}`);
});


// Graceful shutdown
process.on('SIGINT', async () => {
    await producer.disconnect();
    console.log('Kafka producer disconnected');
    process.exit(0);
});