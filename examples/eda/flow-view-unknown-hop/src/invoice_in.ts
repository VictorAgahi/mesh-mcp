import { Kafka } from 'kafkajs';

const consumer = new Kafka({ brokers: ['localhost:9092'] }).consumer({ groupId: 'invoices' });

export async function startInvoice(): Promise<void> {
  await consumer.subscribe({ topic: 'invoice.created' });
}
