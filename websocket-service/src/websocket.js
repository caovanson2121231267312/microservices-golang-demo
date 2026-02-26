const WebSocket = require('ws');
const jwt = require('jsonwebtoken');
const redis = require('./redis');
const config = require('./config');

const clients = new Map(); // userId -> WebSocket

function handleConnection(ws, req) {
  console.log('New WebSocket connection');

  // Parse query params
  const url = new URL(req.url, `http://${req.headers.host}`);
  const userId = url.searchParams.get('user_id');
  const token = url.searchParams.get('token');

  if (!userId) {
    ws.close(4001, 'User ID required');
    return;
  }

  // Optional: validate JWT token
  if (token) {
    try {
      const decoded = jwt.verify(token, config.jwt.secret);
      if (decoded.user_id !== parseInt(userId)) {
        ws.close(4002, 'Invalid token');
        return;
      }
    } catch (err) {
      console.log('Token validation failed, allowing connection anyway');
    }
  }

  // Store client
  clients.set(parseInt(userId), ws);
  ws.userId = parseInt(userId);

  // Store in Redis for presence
  redis.setPresence(userId, 'online');

  // Send welcome message
  ws.send(JSON.stringify({
    type: 'connected',
    userId: userId,
    message: 'Connected to WebSocket server'
  }));

  // Handle messages
  ws.on('message', (message) => {
    handleMessage(ws, message);
  });

  // Handle close
  ws.on('close', () => {
    console.log(`User ${userId} disconnected`);
    clients.delete(parseInt(userId));
    redis.removePresence(userId);
  });

  // Handle errors
  ws.on('error', (error) => {
    console.error('WebSocket error:', error);
    clients.delete(parseInt(userId));
  });
}

function handleMessage(ws, message) {
  try {
    const data = JSON.parse(message);

    switch (data.type) {
      case 'ping':
        ws.send(JSON.stringify({ type: 'pong' }));
        break;

      case 'subscribe':
        // Subscribe to specific channels
        console.log(`User ${ws.userId} subscribed to ${data.channel}`);
        ws.subscriptions = ws.subscriptions || [];
        ws.subscriptions.push(data.channel);
        break;

      case 'message':
        // Send message to specific user or channel
        if (data.to) {
          sendToUser(data.to, {
            type: 'message',
            from: ws.userId,
            content: data.content,
            timestamp: new Date().toISOString()
          });
        }
        break;

      case 'typing':
        // Broadcast typing indicator
        if (data.to) {
          sendToUser(data.to, {
            type: 'typing',
            from: ws.userId,
            isTyping: data.isTyping
          });
        }
        break;

      default:
        console.log('Unknown message type:', data.type);
    }
  } catch (error) {
    console.error('Error handling message:', error);
  }
}

function sendToUser(userId, message) {
  const client = clients.get(userId);
  if (client && client.readyState === WebSocket.OPEN) {
    client.send(JSON.stringify(message));
    return true;
  }
  return false;
}

function broadcastToAll(message) {
  const data = JSON.stringify(message);
  clients.forEach((client) => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(data);
    }
  });
}

function broadcastToChannel(channel, message) {
  const data = JSON.stringify(message);
  clients.forEach((client) => {
    if (client.subscriptions && client.subscriptions.includes(channel)) {
      if (client.readyState === WebSocket.OPEN) {
        client.send(data);
      }
    }
  });
}

// Send order status update to user
function sendOrderUpdate(userId, orderData) {
  sendToUser(userId, {
    type: 'order_update',
    order: orderData,
    timestamp: new Date().toISOString()
  });
}

// Send notification to user
function sendNotification(userId, notification) {
  sendToUser(userId, {
    type: 'notification',
    notification: notification,
    timestamp: new Date().toISOString()
  });
}

module.exports = {
  handleConnection,
  sendToUser,
  broadcastToAll,
  broadcastToChannel,
  sendOrderUpdate,
  sendNotification,
  clients
};
