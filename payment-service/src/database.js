const { Pool } = require('pg');
const config = require('./config');

const pool = new Pool(config.db);

async function connect() {
  const client = await pool.connect();
  await client.release();

  // Run migrations
  await migrate();
}

async function migrate() {
  const migrations = [
    `CREATE TABLE IF NOT EXISTS payments (
      id SERIAL PRIMARY KEY,
      order_id INTEGER NOT NULL,
      user_id INTEGER NOT NULL,
      amount DECIMAL(10, 2) NOT NULL,
      currency VARCHAR(10) DEFAULT 'USD',
      payment_method VARCHAR(50) NOT NULL,
      status VARCHAR(20) DEFAULT 'pending',
      transaction_id VARCHAR(255) UNIQUE,
      payment_details JSONB DEFAULT '{}',
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )`,
    `CREATE TABLE IF NOT EXISTS refunds (
      id SERIAL PRIMARY KEY,
      payment_id INTEGER REFERENCES payments(id) ON DELETE CASCADE,
      amount DECIMAL(10, 2) NOT NULL,
      reason TEXT,
      status VARCHAR(20) DEFAULT 'pending',
      transaction_id VARCHAR(255) UNIQUE,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )`,
    `CREATE INDEX IF NOT EXISTS idx_payments_order_id ON payments(order_id)`,
    `CREATE INDEX IF NOT EXISTS idx_payments_status ON payments(status)`,
    `CREATE INDEX IF NOT EXISTS idx_refunds_payment_id ON refunds(payment_id)`,
  ];

  for (const migration of migrations) {
    await pool.query(migration);
  }
}

async function query(text, params) {
  return pool.query(text, params);
}

module.exports = {
  connect,
  query,
  pool,
};
