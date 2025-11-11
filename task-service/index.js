// task-service/index.js
const express = require('express');
const mongoose = require('mongoose');
const bodyParser = require('body-parser');
const amqp = require('amqplib');

const app = express();
app.use(bodyParser.json());

// ===== Mongo =====
mongoose.connect('mongodb://mongo:27017/taskservice', {
  useNewUrlParser: true,
  useUnifiedTopology: true,
})
  .then(() => console.log('✅ MongoDB connected for Task Service'))
  .catch(err => console.error('Mongo error:', err));

const TaskSchema = new mongoose.Schema(
  {
    userId: { type: mongoose.Schema.Types.ObjectId, required: true },
    title: { type: String, required: true },
    description: { type: String },
    completed: { type: Boolean, default: false },
  },
  { timestamps: true }
);
const Task = mongoose.model('Task', TaskSchema);

// ===== RabbitMQ =====
const RABBIT_URL = 'amqp://app:app@rabbitmq:5672/'; // hard-coded
const QUEUE = 'notifications';
let channel;

(async function initRabbit() {
  let retries = 0;
  while (!channel && retries < 60) {
    try {
      const conn = await amqp.connect(RABBIT_URL);
      channel = await conn.createConfirmChannel(); // confirm channel
      await channel.assertQueue(QUEUE, { durable: true });
      console.log('🐇 RabbitMQ connected; queue ready:', QUEUE);

      conn.on('close', () => {
        console.error('RabbitMQ connection closed. Reconnecting...');
        channel = null;
        setTimeout(initRabbit, 2000);
      });
      conn.on('error', (e) => {
        console.error('RabbitMQ connection error:', e?.message || e);
      });
    } catch (e) {
      retries++;
      console.error(`RabbitMQ connect failed (attempt ${retries}):`, e?.message || e);
      await new Promise(r => setTimeout(r, 2000));
    }
  }
})();

async function publish(event, payload = {}) {
  if (!channel) {
    console.warn('⚠️ RabbitMQ not ready; skipping publish:', event);
    return;
  }
  const msg = { event, ts: new Date().toISOString(), ...payload };
  const buffer = Buffer.from(JSON.stringify(msg));
  const ok = channel.sendToQueue(QUEUE, buffer, {
    persistent: true,
    contentType: 'application/json',
  });
  if (!ok) console.warn('Backpressure: write buffer full for', event);
  await channel.waitForConfirms(); // ensure broker ack
  console.log('📤 confirmed publish', event, msg);
}

// ===== Helpers =====
const isValidId = (id) => mongoose.Types.ObjectId.isValid(id);

// ===== Routes =====
app.get('/', (_req, res) => res.send('Task Service Running ✅'));

// Debug route to manually push a test message
app.post('/debug/publish', async (req, res) => {
  try {
    await publish('DEBUG_PING', { note: 'manual test', body: req.body || null });
    res.json({ ok: true });
  } catch (e) {
    console.error('Publish failed:', e);
    res.status(500).json({ ok: false, error: String(e) });
  }
});

// Create
app.post('/tasks', async (req, res) => {
  try {
    const task = await Task.create(req.body);
    await publish('TASK_CREATED', { task });
    res.json({ message: 'Task created', task });
  } catch (err) {
    res.status(400).json({ error: err.message });
  }
});

// Read all
app.get('/tasks', async (_req, res) => {
  const tasks = await Task.find().sort({ createdAt: -1 });
  res.json(tasks);
});

// Read by user
app.get('/tasks/user/:userId', async (req, res) => {
  const tasks = await Task.find({ userId: req.params.userId }).sort({ createdAt: -1 });
  res.json(tasks);
});

// Update (partial) — publishes before/after diff
app.patch('/tasks/:id', async (req, res) => {
  try {
    const { id } = req.params;
    if (!isValidId(id)) return res.status(400).json({ error: 'Invalid id' });

    const before = await Task.findById(id);
    if (!before) return res.status(404).json({ error: 'Task not found' });

    const after = await Task.findByIdAndUpdate(id, req.body, { new: true });
    await publish('TASK_UPDATED', { id, before, after, changed: Object.keys(req.body) });

    if (typeof req.body.completed === 'boolean' && req.body.completed !== before.completed) {
      await publish('TASK_COMPLETION_TOGGLED', { id, completed: after.completed, userId: after.userId });
    }

    res.json({ message: 'Task updated', task: after });
  } catch (err) {
    res.status(400).json({ error: err.message });
  }
});

// Toggle completion
app.post('/tasks/:id/toggle', async (req, res) => {
  try {
    const { id } = req.params;
    if (!isValidId(id)) return res.status(400).json({ error: 'Invalid id' });
    const before = await Task.findById(id);
    if (!before) return res.status(404).json({ error: 'Task not found' });

    const after = await Task.findByIdAndUpdate(id, { completed: !before.completed }, { new: true });
    await publish('TASK_COMPLETION_TOGGLED', { id, completed: after.completed, userId: after.userId });
    await publish('TASK_UPDATED', { id, before, after, changed: ['completed'] });

    res.json({ message: 'Task completion toggled', task: after });
  } catch (err) {
    res.status(400).json({ error: err.message });
  }
});

// Delete
app.delete('/tasks/:id', async (req, res) => {
  try {
    const { id } = req.params;
    if (!isValidId(id)) return res.status(400).json({ error: 'Invalid id' });

    const before = await Task.findById(id);
    if (!before) return res.status(404).json({ error: 'Task not found' });

    await Task.findByIdAndDelete(id);
    await publish('TASK_DELETED', { id, task: before });

    res.json({ message: 'Task deleted' });
  } catch (err) {
    res.status(400).json({ error: err.message });
  }
});

// Start
app.listen(3001, () => console.log('🚀 Task Service running on port 3001'));
