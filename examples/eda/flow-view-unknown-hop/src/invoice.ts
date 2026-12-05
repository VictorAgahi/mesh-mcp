import { Kafka } from 'kafkajs';

const producer = new Kafka({ brokers: ['localhost:9092'] }).producer();

export async function publishInvoice(orderId: string): Promise<void> {
  await producer.send({ topic: 'invoice.created', messages: [{ value: orderId }] });
}
