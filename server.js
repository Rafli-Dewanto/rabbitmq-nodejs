const express = require("express");
const { connectRabbitMQ } = require("./rabbitmq");
const { startWorker } = require("./worker");

const app = express();
app.use(express.json());

app.post("/v1/bookings", async (req, res) => {
  const { orderId, courier } = req.body;

  const channel = await connectRabbitMQ();

  // Declare a direct exchange for "commands"
  const exchange = "shipping.commands";
  await channel.assertExchange(exchange, "direct", { durable: true });

  // Publish command
  const routingKey = "booking.create";
  const message = JSON.stringify({ orderId, courier, createdAt: new Date() });

  channel.publish(exchange, routingKey, Buffer.from(message), {
    persistent: true, // survive broker restart
  });

  console.log(`[API] Published command: ${message}`);
  res.status(202).json({ status: "accepted", orderId });
});
startWorker();
app.listen(3000, () => console.log("API Gateway running on port 3000"));
