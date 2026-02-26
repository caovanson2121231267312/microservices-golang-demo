const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const cors = require('cors');

const config = require('./config');
const websocket = require('./src/websocket');
const redis = require('./src/redis');

const app = express();
app.use(cors());
app.use(express.json());

// Health check
app.get('/health', (req, res) => {
  res.json({ status: 'healthy', service: 'websocket-service' });
});

// Create HTTP server
const server = http.createServer(app);

// Create WebSocket server
const wss = new WebSocket.Server({ server });

// Initialize Redis
redis.connect();

// Handle WebSocket connections
wss.on('connection', (ws, req) => {
  websocket.handleConnection(ws, req);
});

server.listen(config.port, () => {
  console.log(`WebSocket service listening on port ${config.port}`);
});

module.exports = { app, server, wss };
