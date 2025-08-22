const { connectRabbitMQ } = require("./rabbitmq");

async function startWorker() {
  const channel = await connectRabbitMQ();

  // Command exchange
  const commandExchange = "shipping.commands";
  await channel.assertExchange(commandExchange, "direct", { durable: true });

  // Queue for booking.create commands
  const queue = "shipping.create.queue";
  await channel.assertQueue(queue, { durable: true });
  await channel.bindQueue(queue, commandExchange, "booking.create");

  console.log("[Worker] Waiting for commands...");

  channel.consume(queue, async (msg) => {
    if (msg !== null) {
      const content = JSON.parse(msg.content.toString());
      console.log(`[Worker] Received command:`, content);

      // 1. Call Courier API (simulated)
      console.log(`[Worker] Calling courier API for order ${content.orderId}`);
      await new Promise((r) => setTimeout(r, 1000)); // simulate delay

      // 2. Persist transaction (simulate DB)
      console.log(`[Worker] Persisting booking for ${content.orderId}`);

      // 3. Publish "event" (fanout exchange)
      const eventExchange = "shipping.events";
      await channel.assertExchange(eventExchange, "fanout", { durable: true });
      const eventMsg = JSON.stringify({
        orderId: content.orderId,
        status: "BOOKED",
        courier: content.courier,
        timestamp: new Date(),
      });

      channel.publish(eventExchange, "", Buffer.from(eventMsg), {
        persistent: true,
      });
      console.log(`[Worker] Published event: ${eventMsg}`);

      // Acknowledge message
      channel.ack(msg);
    }
  });
}

module.exports = { startWorker };