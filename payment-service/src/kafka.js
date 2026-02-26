const { Kafka } = require('kafkajs');
const config = require('./config');

let producer = null;

async function init() {
  const kafka = new Kafka({
    clientId: 'payment-service',
    brokers: config.kafka.brokers,
  });

  producer = kafka.producer();
  await producer.connect();
  console.log('Kafka producer connected');
}

async function publish(event) {
  if (!producer) {
    console.error('Kafka producer not initialized');
    return;
  }

  await producer.send({
    topic: 'payment.events',
    messages: [
      {
        key: String(event.paymentId),
        value: JSON.stringify(event),
      },
    ],
  });
}

async function publishPaymentCompleted(payment) {
  await publish({
    eventType: 'payment.completed',
    paymentId: payment.id,
    orderId: payment.order_id,
    amount: payment.amount,
    status: payment.status,
  });
}

async function publishPaymentFailed(payment) {
  await publish({
    eventType: 'payment.failed',
    paymentId: payment.id,
    orderId: payment.order_id,
    amount: payment.amount,
    status: payment.status,
  });
}

async function close() {
  if (producer) {
    await producer.disconnect();
  }
}

module.exports = {
  init,
  publish,
  publishPaymentCompleted,
  publishPaymentFailed,
  close,
};
