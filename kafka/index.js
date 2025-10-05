import express from "express";

import { initKafka } from "./admin.js";

const app = express();


const PORT = 3000;

initKafka();


app.listen(PORT, () => {
    console.log(`Kafka service is running on port ${PORT}`);
});







