import amqp from 'amqplib';

export async function enqueueOrder(ch: amqp.Channel, orderId: string): Promise<void> {
  ch.sendToQueue('orders', Buffer.from(orderId));
}
