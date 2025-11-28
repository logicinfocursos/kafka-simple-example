# Kafka - tutorial
Tutorial passo a passo para **instalar e configurar o Apache Kafka com Docker** e, em seguida, **conectar um site (ou aplicação web) ao Kafka** para fazer **streaming de dados** — por exemplo, capturar cliques, eventos de navegação ou qualquer outro dado do frontend e enviá-lo para um tópico do Kafka.

Vamos dividir o tutorial em partes:

---

### 🎯 Objetivo
- Rodar Kafka + ZooKeeper com Docker
- Criar um tópico Kafka
- Criar uma página web simples que envie eventos (ex: cliques) para o Kafka via um backend (Node.js ou Python)
- Consumir esses eventos para verificar o streaming

> **Nota importante**: O Kafka **não é acessado diretamente do browser** por motivos de segurança e arquitetura. Por isso, usaremos um **backend simples** como intermediário entre o site e o Kafka.

---

## 🧰 Parte 1: Instalação do Kafka com Docker

### 1. Crie um arquivo `docker-compose.yml`

```yaml
# docker-compose.yml
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:latest
    container_name: zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:latest
    container_name: kafka
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
      - "29092:29092"  # para acesso interno (dentro da rede Docker)
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: |
        PLAINTEXT://localhost:9092,
        PLAINTEXT_INTERNAL://kafka:29092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_INTERNAL:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT_INTERNAL
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
```

> Esse setup é adequado para **ambiente de desenvolvimento**.

### 2. Suba os containers

```bash
docker-compose up -d
```

Aguarde alguns segundos até o Kafka estar pronto.

---

## 📥 Parte 2: Criar um tópico Kafka

### 1. Crie um tópico chamado `web-events`

```bash
docker exec -it kafka kafka-topics --create \
  --topic web-events \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```

### 2. (Opcional) Liste os tópicos

```bash
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

---

## 🌐 Parte 3: Criar um site simples + backend para enviar eventos

Vamos usar **Node.js + Express** para criar um endpoint que receba dados do frontend e envie ao Kafka.

### 1. Crie uma pasta para o projeto

```bash
mkdir kafka-web-streaming
cd kafka-web-streaming
npm init -y
```

### 2. Instale as dependências

```bash
npm install express kafka-node body-parser
```

> Alternativa moderna: `kafkajs` (mais leve e atualizada). Vamos usar `kafkajs`.

Então, melhor:

```bash
npm install express kafkajs body-parser
```

### 3. Crie o arquivo `server.js`

```js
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
```

### 4. Crie a pasta e o HTML do site

```bash
mkdir public
```

Crie `public/index.html`:

```html
<!-- public/index.html -->
<!DOCTYPE html>
<html lang="pt-BR">
<head>
  <meta charset="UTF-8" />
  <title>Streaming com Kafka</title>
</head>
<body>
  <h1>Clique nos botões para enviar eventos ao Kafka!</h1>
  <button onclick="sendEvent('botao1')">Botão 1</button>
  <button onclick="sendEvent('botao2')">Botão 2</button>
  <button onclick="sendEvent('pagina_visitada')">Página Visitada</button>

  <script>
    // Envia evento para o backend
    async function sendEvent(tipo) {
      const payload = {
        tipo: tipo,
        usuario: 'anonimo',
        timestamp: new Date().toISOString(),
        url: window.location.href
      };

      try {
        const response = await fetch('/event', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload)
        });

        if (response.ok) {
          console.log('✅ Evento enviado com sucesso!');
        } else {
          console.error('❌ Falha ao enviar evento');
        }
      } catch (err) {
        console.error('Erro na requisição:', err);
      }
    }

    // Envia evento de visita automática
    window.onload = () => sendEvent('pagina_visitada');
  </script>
</body>
</html>
```

### 5. Rode o servidor

```bash
node server.js
```

Acesse: [http://localhost:3000](http://localhost:3000)

Clique nos botões — cada clique envia um evento JSON para `/event`, que o backend envia ao Kafka.

---

## 👀 Parte 4: Consumir os eventos (ver o streaming)

Abra um terminal e execute um consumer do Kafka:

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic web-events \
  --from-beginning
```

Agora, ao clicar nos botões do site, você verá os eventos aparecerem aqui em **tempo real**!

Exemplo de saída:
```json
{"tipo":"botao1","usuario":"anonimo","timestamp":"2025-11-27T12:00:00.000Z","url":"http://localhost:3000/"}
```

---

## ✅ Resumo do Fluxo

```
[Frontend (HTML/JS)] 
       ↓ (fetch POST /event)
[Backend (Node.js)] 
       ↓ (Kafka Producer)
[Kafka (tópico web-events)] 
       ↓ (kafka-console-consumer ou outro serviço)
[Visualização/Processamento]
```

---

## 🛠️ Dicas Finais

- Em produção, use **Kafka REST Proxy** ou **WebSocket + backend** se precisar de comunicação bidirecional.
- Para escalar, use `kafkajs` com pools de conexão e tratamento de erros.
- Considere usar **Schema Registry** (Confluent) se quiser validar os dados.
- O frontend **nunca** se conecta diretamente ao Kafka (não há suporte a TCP puro no browser).

---

Excelente escolha! Vamos estender o tutorial anterior para:

1. **Consumir os eventos do tópico `web-events` com Kafka Streams** (usando Java ou uma alternativa mais simples como Python com `faust` ou `kafka-python` + lógica).
2. **Salvar os eventos processados em um arquivo JSON** (um por linha, ou como array, como preferir).

Como Kafka Streams “oficial” é em Java (e pode ser pesado para prototipagem rápida), vou te oferecer duas opções:

- ✅ **Opção Simples**: Usar um **consumer em Python** para ler do Kafka, processar (se quiser) e escrever em um arquivo `.json`.
- 💼 **Opção Kafka Streams (Java)**: Código mínimo com Kafka Streams API (caso queira seguir o “padrão” da comunidade Kafka).

Vamos começar com a **Opção Simples (Python)**, que é mais acessível e atende seu objetivo.

---

## 📁 Parte 1: Salvar Eventos do Kafka em um Arquivo JSON (com Python)

### 1. Instale as dependências

Na raiz do seu projeto (`kafka-web-streaming`), crie um novo diretório:

```bash
mkdir kafka-consumer
cd kafka-consumer
```

Crie um ambiente virtual (opcional, mas recomendado):

```bash
python3 -m venv venv
source venv/bin/activate  # Linux/Mac
# ou no Windows: venv\Scripts\activate
```

Instale o cliente Kafka para Python:

```bash
pip install kafka-python
```

> Nota: `kafka-python` é simples e suficiente para consumir mensagens. Para produção, considere `confluent-kafka` (mais rápido), mas exige instalação de libs nativas.

---

### 2. Crie o script `consumer_to_json.py`

```python
# consumer_to_json.py
import json
from kafka import KafkaConsumer
import os
from datetime import datetime

# Configurações
KAFKA_TOPIC = 'web-events'
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092']
OUTPUT_FILE = 'web_events.json'

# Cria o consumer
consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_deserializer=lambda x: x.decode('utf-8'),  # mantemos como string
    auto_offset_reset='earliest'  # lê do início se não houver offset
)

print(f"🚀 Consumindo mensagens do tópico '{KAFKA_TOPIC}' e salvando em '{OUTPUT_FILE}'...")

# Abre o arquivo em modo append (adiciona novas linhas)
with open(OUTPUT_FILE, 'a', encoding='utf-8') as f:
    try:
        for message in consumer:
            try:
                # A mensagem já é string JSON (enviada pelo Node.js)
                event_str = message.value
                event = json.loads(event_str)  # valida como JSON

                # (OPCIONAL) Processamento com Kafka Streams conceito:
                # Ex: adicionar campo "processado_em"
                event['processado_em'] = datetime.utcnow().isoformat() + 'Z'

                # Escreve como linha JSON (JSONL - JSON Lines)
                f.write(json.dumps(event, ensure_ascii=False) + '\n')
                f.flush()  # garante que é salvo imediatamente

                print(f"✅ Salvo: {event}")
            except json.JSONDecodeError as e:
                print(f"⚠️ Mensagem inválida (não é JSON): {message.value} | Erro: {e}")
            except Exception as e:
                print(f"❌ Erro ao processar mensagem: {e}")

    except KeyboardInterrupt:
        print("\n🛑 Consumo interrompido pelo usuário.")
    finally:
        consumer.close()
```

> Esse script salva **um evento por linha** no formato **JSONL** (muito usado para streaming). Se quiser um array JSON (`[ {...}, {...} ]`), é mais complicado com streaming (precisa reescrever o arquivo inteiro). Recomendo JSONL.

---

### 3. Rode o consumer

Certifique-se de que o Kafka está rodando (`docker-compose up -d`) e o frontend/backend estão enviando eventos.

Em um novo terminal:

```bash
cd kafka-web-streaming/kafka-consumer
python consumer_to_json.py
```

Agora, acesse `http://localhost:3000`, clique nos botões e veja os eventos sendo salvos em `web_events.json`!

Exemplo de conteúdo do arquivo:

```json
{"tipo": "botao1", "usuario": "anonimo", "timestamp": "2025-11-27T13:00:00.000Z", "url": "http://localhost:3000/", "processado_em": "2025-11-27T13:00:01.123Z"}
{"tipo": "pagina_visitada", "usuario": "anonimo", "timestamp": "2025-11-27T13:00:02.000Z", "url": "http://localhost:3000/", "processado_em": "2025-11-27T13:00:02.456Z"}
```

---

## 🌊 Parte 2 (Opcional): Usando Kafka Streams em Java (puro)

Se quiser fazer **processamento mais avançado** (filtros, agregações, janelas de tempo), o **Kafka Streams API** é ideal.

Aqui vai um exemplo mínimo em Java que:

- Lê do tópico `web-events`
- Converte para um objeto
- Adiciona um campo `processado = true`
- Escreve em um novo tópico (`web-events-processed`)
- Depois, um consumer salva esse novo tópico em JSON

### 1. Requisitos

- Java 11+
- Maven

### 2. Estrutura do projeto Maven

```bash
mkdir kafka-streams-app
cd kafka-streams-app
```

Crie `pom.xml`:

```xml
<!-- pom.xml -->
<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>com.exemplo</groupId>
  <artifactId>kafka-streams-web</artifactId>
  <version>1.0</version>
  <properties>
    <maven.compiler.source>11</maven.compiler.source>
    <maven.compiler.target>11</maven.compiler.target>
  </properties>
  <dependencies>
    <dependency>
      <groupId>org.apache.kafka</groupId>
      <artifactId>kafka-streams</artifactId>
      <version>3.6.0</version>
    </dependency>
    <dependency>
      <groupId>com.fasterxml.jackson.core</groupId>
      <artifactId>jackson-databind</artifactId>
      <version>2.15.2</version>
    </dependency>
  </dependencies>
</project>
```

### 3. Crie a classe `WebEventProcessor.java`

```java
// src/main/java/WebEventProcessor.java
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.Properties;

public class WebEventProcessor {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "web-event-processor");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> source = builder.stream("web-events");

        ObjectMapper mapper = new ObjectMapper();

        KStream<String, String> processed = source.mapValues(value -> {
            try {
                JsonNode node = mapper.readTree(value);
                if (node instanceof ObjectNode) {
                    ((ObjectNode) node).put("processado", true);
                    ((ObjectNode) node).put("via_kafka_streams", "sim");
                }
                return mapper.writeValueAsString(node);
            } catch (Exception e) {
                return value; // mantém original se falhar
            }
        });

        processed.to("web-events-processed");

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }
}
```

### 4. Compile e rode

```bash
mvn compile exec:java -Dexec.mainClass="WebEventProcessor"
```

### 5. Salve o tópico processado em JSON

Agora, crie um consumer (em Python ou console) para `web-events-processed` e salve em arquivo:

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic web-events-processed \
  --from-beginning > eventos_processados.json
```

Ou adapte o `consumer_to_json.py` para consumir do novo tópico.

---

## ✅ Conclusão

Você agora tem duas abordagens:

| Abordagem | Linguagem | Complexidade | Ideal para |
|---------|----------|------------|-----------|
| **Consumer Python simples** | Python | ⭐ | Protótipo rápido, salvar em JSON |
| **Kafka Streams (Java)** | Java | ⭐⭐⭐ | Processamento complexo, produção |

Para seu caso (salvar em `.json` e processar), **a primeira opção já é suficiente**. Use Kafka Streams só se precisar de **transformações avançadas, janelas, joins, etc.**

---

## 🚀 Próximos passos (sugestões)

- Adicionar **filtro**: só salvar cliques no `botao1`
- Converter timestamps para outro fuso
- Enviar dados para **Elasticsearch + Kibana** para visualização
- Usar **ksqlDB** para processamento SQL-like em tempo real

Se quiser, posso te mostrar como fazer qualquer um desses!

Deseja avançar com alguma dessas ideias?