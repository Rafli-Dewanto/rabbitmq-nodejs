const amqp = require("amqplib");

let connection, channel;

async function connectRabbitMQ() {
  if (!connection) {
    connection = await amqp.connect("amqp://localhost"); // or RabbitMQ cloud URL
    channel = await connection.createChannel();
  }
  return channel;
}

module.exports = { connectRabbitMQ };
