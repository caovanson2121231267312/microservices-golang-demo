module.exports = {
  port: process.env.PORT || 8084,
  db: {
    host: process.env.DB_HOST || 'localhost',
    port: process.env.DB_PORT || 5432,
    user: process.env.DB_USER || 'ecommerce',
    password: process.env.DB_PASSWORD || 'ecommerce123',
    database: process.env.DB_NAME || 'ecommerce',
  },
  kafka: {
    brokers: process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(',') : ['localhost:9092'],
  },
  stripe: {
    secretKey: process.env.STRIPE_SECRET_KEY || 'sk_test_mock',
  },
  orderServiceUrl: process.env.ORDER_SERVICE_URL || 'http://localhost:8083',
};
