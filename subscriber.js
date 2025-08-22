const { connectRabbitMQ } = require("./rabbitmq");

async function startSubscriber() {
  const channel = await connectRabbitMQ();

  // Event exchange
  const eventExchange = "shipping.events";
  await channel.assertExchange(eventExchange, "fanout", { durable: true });

  // Each subscriber gets its own queue
  const q = await channel.assertQueue("", { exclusive: true });
  await channel.bindQueue(q.queue, eventExchange, "");

  console.log("[Subscriber] Waiting for events...");

  channel.consume(q.queue, (msg) => {
    if (msg !== null) {
      const content = JSON.parse(msg.content.toString());
      console.log(`[Subscriber] Got event:`, content);
      // e.g., send notification email
    }
  });
}

startSubscriber();
