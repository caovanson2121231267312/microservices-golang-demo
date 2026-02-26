const express = require('express');
const cors = require('cors');
const helmet = require('helmet');
const morgan = require('morgan');

const config = require('./config');
const database = require('./src/database');
const kafka = require('./src/kafka');
const routes = require('./src/routes');
const paymentRoutes = require('./src/routes/payments');

const app = express();

// Middleware
app.use(helmet());
app.use(cors());
app.use(morgan('dev'));
app.use(express.json());

// Health check
app.get('/health', (req, res) => {
  res.json({ status: 'healthy', service: 'payment-service' });
});

// Routes
app.use('/api/payments', paymentRoutes);

async function start() {
  try {
    // Connect to database
    await database.connect();
    console.log('Connected to database');

    // Initialize Kafka
    await kafka.init();
    console.log('Kafka initialized');

    // Start server
    app.listen(config.port, () => {
      console.log(`Payment service listening on port ${config.port}`);
    });
  } catch (error) {
    console.error('Failed to start server:', error);
    process.exit(1);
  }
}

start();

module.exports = app;
