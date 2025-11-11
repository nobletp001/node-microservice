// notification-service/index.js
const express = require('express');
const bodyParser = require('body-parser');
const amqp = require('amqplib');

const app = express();
app.use(bodyParser.json());

const PORT = 3002;
const QUEUE = 'notifications';
// Use real user; "guest" won't work from other containers
const RABBIT_URL = 'amqp://app:app@rabbitmq:5672/';

let conn = null;
let channel = null;

/** Connect + (re)connect with retries; assert queue; start consumer */
async function initRabbit() {
  let attempt = 0;
  while (!channel && attempt < 60) {
    try {
      conn = await amqp.connect(RABBIT_URL);
      // Confirm channel: lets us await broker acks when publishing
      channel = await conn.createConfirmChannel();
      await channel.assertQueue(QUEUE, { durable: true });
      channel.prefetch(10);
      console.log('✅ Connected to RabbitMQ; queue asserted:', QUEUE);

      // Consumer: logs each message then ack
      channel.consume(QUEUE, async (msg) => {
        if (!msg) return;
        try {
          const text = msg.content.toString('utf8');
          const data = JSON.parse(text);
          console.log('📥 Received notification:', data);
          // Simulate small processing delay
          await new Promise((r) => setTimeout(r, 25));
          channel.ack(msg);
        } catch (err) {
          console.error('❌ Consumer error:', err);
          // Drop bad messages (malformed JSON, etc.)
          channel.nack(msg, false, false);
        }
      });

      conn.on('close', () => {
        console.error('⚠️ RabbitMQ connection closed. Reconnecting...');
        cleanupAndRetry();
      });
      conn.on('error', (e) => {
        console.error('⚠️ RabbitMQ connection error:', e?.message || e);
      });

      return; // connected
    } catch (e) {
      attempt++;
      console.error(`🐇 RabbitMQ connect failed (attempt ${attempt}):`, e?.message || e);
      await new Promise((r) => setTimeout(r, 2000));
    }
  }
  if (!channel) {
    console.error('❌ Could not establish RabbitMQ connection after many attempts.');
  }
}

function cleanupAndRetry() {
  try { channel && channel.close(); } catch {}
  try { conn && conn.close(); } catch {}
  channel = null;
  conn = null;
  setTimeout(initRabbit, 2000);
}

/** Publish helper: confirm delivery to broker */
async function publish(payload) {
  if (!channel) throw new Error('RabbitMQ not ready');
  const buffer = Buffer.from(JSON.stringify(payload));
  const ok = channel.sendToQueue(QUEUE, buffer, {
    persistent: true,
    contentType: 'application/json',
  });
  if (!ok) console.warn('Backpressure: write buffer full (queued in memory).');
  await channel.waitForConfirms(); // broker ack
}

// Health/readiness
app.get('/health', (_req, res) => {
  res.json({
    ok: !!channel,
    queue: QUEUE,
    rabbitmq: !!conn ? 'connected' : 'disconnected',
  });
});

app.get('/', (_req, res) => res.send('Notification Service ✅'));

// Publish endpoint
app.post('/notify', async (req, res) => {
  try {
    const payload = {
      to: req.body.to || 'unknown',
      subject: req.body.subject || 'No subject',
      message: req.body.message || '',
      ts: new Date().toISOString(),
      event: 'NOTIFY',
    };
    await publish(payload);
    res.json({ status: 'queued', queue: QUEUE, payload });
  } catch (err) {
    console.error('❌ Publish failed:', err?.message || err);
    res.status(503).json({ error: 'RabbitMQ not ready or publish failed', detail: String(err) });
  }
});

// Start server then connect to RabbitMQ
app.listen(PORT, async () => {
  console.log(`🚀 Notification Service running on port ${PORT}`);
  initRabbit(); // run without blocking startup
});

// Graceful shutdown
process.on('SIGINT', async () => {
  console.log('🛑 Shutting down...');
  try { channel && (await channel.close()); } catch {}
  try { conn && (await conn.close()); } catch {}
  process.exit(0);
});
