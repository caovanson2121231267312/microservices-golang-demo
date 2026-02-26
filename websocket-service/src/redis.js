const Redis = require('ioredis');
const config = require('./config');

let client = null;

function connect() {
  try {
    client = new Redis(config.redis.url, {
      retryStrategy: (times) => {
        const delay = Math.min(times * 50, 2000);
        return delay;
      },
      maxRetriesPerRequest: 3,
    });

    client.on('connect', () => {
      console.log('Connected to Redis');
    });

    client.on('error', (err) => {
      console.error('Redis error:', err);
    });
  } catch (error) {
    console.error('Failed to connect to Redis:', error);
    client = null;
  }
}

function setPresence(userId, status) {
  if (!client) return;
  client.set(`presence:${userId}`, status, 'EX', 300); // 5 min expiry
}

function removePresence(userId) {
  if (!client) return;
  client.del(`presence:${userId}`);
}

function getPresence(userId) {
  if (!client) return null;
  return client.get(`presence:${userId}`);
}

function getOnlineUsers() {
  if (!client) return [];
  // This is a simplified version - in production use SET
  return [];
}

module.exports = {
  connect,
  setPresence,
  removePresence,
  getPresence,
  getOnlineUsers,
};
