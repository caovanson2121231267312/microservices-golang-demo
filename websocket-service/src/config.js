module.exports = {
  port: process.env.PORT || 8087,
  redis: {
    url: process.env.REDIS_URL || 'redis://localhost:6379',
  },
  jwt: {
    secret: process.env.JWT_SECRET || 'ecommerce-secret-key-2024',
  },
};
