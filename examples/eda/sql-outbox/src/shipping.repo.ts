import { Pool } from 'pg';

export class ShippingRepo {
  constructor(private readonly pool: Pool) {}

  async markShipped(orderId: string): Promise<void> {
    // INSERT INTO outbox (topic, payload) VALUES ('comment.only', 1) in a comment is not a producer.
    await this.pool.query(
      `INSERT INTO outbox (topic, payload)
       VALUES ('order.shipped', $1)`,
      [JSON.stringify({ orderId })],
    );
  }

  async publish(topic: string, body: string): Promise<void> {
    await this.pool.query('INSERT INTO outbox (topic, payload) VALUES ($1, $2)', [topic, body]);
  }

  async audit(message: string): Promise<void> {
    await this.pool.query("INSERT INTO audit_log (topic) VALUES ('audit.only')", [message]);
  }

  hint(): string {
    return "to publish, run INSERT INTO outbox (topic, payload) VALUES ('prose.only', 1)";
  }

  async escaped(): Promise<void> {
    await this.pool.query('INSERT INTO outbox (topic, payload) VALUES (\'order.escaped\', 1)');
  }

  announce(log: { info(message: string): void }): void {
    log.info("Notify admins");
    log.info("Listen 3000");
  }

  async claim(orderId: string): Promise<void> {
    await this.pool.query(
      `WITH claimed AS (
         UPDATE orders SET state = 'claimed' WHERE id = $1::uuid
       )
       INSERT INTO outbox (source, routing_key, payload)
       VALUES ('shipping', 'order.claimed', $2::jsonb)`,
      [orderId, '{}'],
    );
  }

  note(): string {
    return "with a data-modifying CTE, then INSERT INTO outbox (topic, payload) VALUES ('cte.prose', 1)";
  }
}
