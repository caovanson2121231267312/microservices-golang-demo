const express = require('express');
const { v4: uuidv4 } = require('uuid');
const db = require('./database');
const kafka = require('./kafka');
const config = require('./config');

const router = express.Router();

// Create payment
router.post('/create', async (req, res) => {
  try {
    const { orderId, amount, paymentMethod, userId } = req.body;

    if (!orderId || !amount || !paymentMethod) {
      return res.status(400).json({ error: 'Missing required fields' });
    }

    // Generate transaction ID
    const transactionId = `txn_${uuidv4()}`;

    // Mock Stripe payment processing
    const paymentStatus = Math.random() > 0.1 ? 'completed' : 'failed';

    const result = await db.query(
      `INSERT INTO payments (order_id, user_id, amount, payment_method, status, transaction_id)
       VALUES ($1, $2, $3, $4, $5, $6)
       RETURNING *`,
      [orderId, userId || 1, amount, paymentMethod, paymentStatus, transactionId]
    );

    const payment = result.rows[0];

    // Publish Kafka event
    if (paymentStatus === 'completed') {
      await kafka.publishPaymentCompleted(payment);
    } else {
      await kafka.publishPaymentFailed(payment);
    }

    res.status(201).json(payment);
  } catch (error) {
    console.error('Error creating payment:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Get payment by ID
router.get('/:id', async (req, res) => {
  try {
    const { id } = req.params;

    const result = await db.query('SELECT * FROM payments WHERE id = $1', [id]);

    if (result.rows.length === 0) {
      return res.status(404).json({ error: 'Payment not found' });
    }

    res.json(result.rows[0]);
  } catch (error) {
    console.error('Error getting payment:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Get payments by order ID
router.get('/order/:orderId', async (req, res) => {
  try {
    const { orderId } = req.params;

    const result = await db.query(
      'SELECT * FROM payments WHERE order_id = $1 ORDER BY created_at DESC',
      [orderId]
    );

    res.json(result.rows);
  } catch (error) {
    console.error('Error getting payments:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Refund payment
router.post('/:id/refund', async (req, res) => {
  try {
    const { id } = req.params;
    const { amount, reason } = req.body;

    // Get payment
    const paymentResult = await db.query('SELECT * FROM payments WHERE id = $1', [id]);

    if (paymentResult.rows.length === 0) {
      return res.status(404).json({ error: 'Payment not found' });
    }

    const payment = paymentResult.rows[0];

    if (payment.status !== 'completed') {
      return res.status(400).json({ error: 'Payment not completed' });
    }

    // Refund amount
    const refundAmount = amount || payment.amount;

    if (refundAmount > payment.amount) {
      return res.status(400).json({ error: 'Refund amount exceeds payment amount' });
    }

    // Generate refund transaction ID
    const refundTransactionId = `ref_${uuidv4()}`;

    // Create refund record
    const refundResult = await db.query(
      `INSERT INTO refunds (payment_id, amount, reason, status, transaction_id)
       VALUES ($1, $2, $3, $4, $5)
       RETURNING *`,
      [id, refundAmount, reason || 'Customer request', 'completed', refundTransactionId]
    );

    // Update payment status if fully refunded
    if (refundAmount === payment.amount) {
      await db.query(
        'UPDATE payments SET status = $1, updated_at = CURRENT_TIMESTAMP WHERE id = $2',
        ['refunded', id]
      );
    }

    res.status(201).json(refundResult.rows[0]);
  } catch (error) {
    console.error('Error processing refund:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Payment webhook (mock Stripe webhook)
router.post('/webhook', async (req, res) => {
  try {
    const { eventType, paymentId, status } = req.body;

    // Update payment status based on webhook
    if (paymentId) {
      await db.query(
        'UPDATE payments SET status = $1, updated_at = CURRENT_TIMESTAMP WHERE id = $2',
        [status, paymentId]
      );
    }

    // Publish Kafka event
    const paymentResult = await db.query('SELECT * FROM payments WHERE id = $1', [paymentId]);
    if (paymentResult.rows.length > 0) {
      const payment = paymentResult.rows[0];

      if (status === 'completed') {
        await kafka.publishPaymentCompleted(payment);
      } else if (status === 'failed') {
        await kafka.publishPaymentFailed(payment);
      }
    }

    res.json({ received: true });
  } catch (error) {
    console.error('Error processing webhook:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

module.exports = router;
