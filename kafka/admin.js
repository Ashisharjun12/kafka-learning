import {Kafka} from "kafkajs";

const kafka = new Kafka({
    clientId: "kafka-service",
    brokers: ["localhost:9092"],
});


export const admin = kafka.admin();

// this is one time setup script for kafka topics creation and listing

//connect to kafka

export const connect = async () => {
    try {
        await admin.connect();
        console.log("Connected to Kafka");
    } catch (error) {
        console.log("Error connecting to Kafka",error);
    }
}

//create topic
export const createTopics = async () => {
    try {
      await admin.createTopics({
        topics: [
          {
            topic: "payment-topic",
           
          },
          {
            topic: "order-topic",
            
          },
          {
            topic: "email-topic",
           
          }
        ],
      });
      console.log("Topic created");
    } catch (error) {
      console.log("Error creating topic", error);
    }
  };

  // List all topics
export const listTopics = async () => {
    try {
        const topics = await admin.listTopics();
        console.log("Available topics:", topics);
        return topics;
    } catch (error) {
        console.log("Error listing topics", error);
    }
};


// Disconnect admin
export const disconnect = async () => {
    try {
        await admin.disconnect();
        console.log("Disconnected from Kafka");
    } catch (error) {
        console.log("Error disconnecting", error);
    }
};


export const initKafka = async () => {
    await connect();
    await createTopics();
    await listTopics();
    await disconnect();
};


