const express = require('express');
const mongoose = require('mongoose');
const bodyParser = require('body-parser');

// Create app
const app = express();

// Middleware
app.use(bodyParser.json());

// Connect to MongoDB
mongoose.connect('mongodb://mongo:27017/userservice', { 
    useNewUrlParser: true, 
    useUnifiedTopology: true })
  .then(() => console.log('MongoDB connected'))
  .catch(err => console.log(err));

// Create a simple schema
const UserSchema = new mongoose.Schema({
  name: String,
  email: String
});

// Create model
const User = mongoose.model('User', UserSchema);

// Routes
app.get('/', (req, res) => {
  res.send('Hello from Express!');
});

// Add new user
app.post('/users', async (req, res) => {
  try {
    const user = new User(req.body);
    await user.save();
    res.json({ message: 'User saved', user });
  } catch (err) {
    res.status(400).json({ error: err.message });
  }
});

// Get all users
app.get('/users', async (req, res) => {
  const users = await User.find();
  res.json(users);
});

// Start server
app.listen(3000, () => console.log('Server running on port 3000'));
