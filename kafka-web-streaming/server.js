// server.js
const express = require('express');
const bodyParser = require('body-parser');
const { Kafka } = require('kafkajs');

const app = express();
const PORT = 3000;

// Middleware
app.use(bodyParser.json());
app.use(express.static('public')); // pasta com o HTML

// Kafka setup
const kafka = new Kafka({
  clientId: 'web-streaming-client',
  brokers: ['localhost:9092']
});

const producer = kafka.producer();

// Conectar produtor
producer.connect().then(() => {
  console.log('✅ Produtor Kafka conectado');
});

// Rota para receber eventos do frontend
app.post('/event', async (req, res) => {
  try {
    const event = req.body;
    console.log('📩 Recebido evento:', event);

    await producer.send({
      topic: 'web-events',
      messages: [{ value: JSON.stringify(event) }]
    });

    res.status(200).json({ status: 'Evento enviado ao Kafka!' });
  } catch (err) {
    console.error('❌ Erro ao enviar para Kafka:', err);
    res.status(500).json({ error: 'Falha ao enviar evento' });
  }
});

// Servir página HTML
app.get('/', (req, res) => {
  res.sendFile(__dirname + '/public/index.html');
});

app.listen(PORT, () => {
  console.log(`🚀 Servidor rodando em http://localhost:${PORT}`);
});