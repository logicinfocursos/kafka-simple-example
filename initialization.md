# Tutorial: Executando o Projeto de Aprendizado Kafka

## 1. Subindo o ambiente com Docker Compose

1.1. Na raiz do projeto, execute:
```bash
docker compose up -d
```
Isso irá subir o Zookeeper, Kafka e outros serviços necessários.

---

## 2. Consumidor Python

2.1. Entre na pasta do consumidor:
```bash
cd kafka-consumer
```
2.2. Crie e ative o ambiente virtual (no Git Bash):
```bash
python -m venv venv
source venv/Scripts/activate
```
2.3. Instale a biblioteca kafka-python:
```bash
pip install kafka-python
```
2.4. Execute o consumidor:
```bash
python consumer.py
```

---

## 3. Produtor Python

3.1. Entre na pasta do produtor:
```bash
cd kafka-producer
```
3.2. Crie e ative o ambiente virtual (no Git Bash):
```bash
python -m venv venv
source venv/Scripts/activate
```
3.3. Instale a biblioteca kafka-python:
```bash
pip install kafka-python
```
3.4. Execute o produtor:
```bash
python producer.py
```

---

## 4. Acessando o Kafka Manager

4.1. Abra o navegador e acesse: [http://localhost:9000](http://localhost:9000)

4.2. No Kafka Manager, adicione um novo cluster com as seguintes informações:
- Cluster Name: `Kafka_Cluster`
- Zookeeper Hosts: `localhost:2181`
- Kafka Broker Hosts: `localhost:9092`

4.3. Clique em "Add Cluster" para finalizar a configuração.

---

## 5. Monitorando Tópicos e Consumidores

5.1. No Kafka Manager, clique no cluster que você acabou de adicionar.

5.2. Você verá uma visão geral dos tópicos, consumidores e outras métricas do Kafka.

5.3. Para criar um novo tópico, clique em "Topics" e depois em "Create Topic".

5.4. Para adicionar um novo consumidor, clique em "Consumers" e depois em "Add Consumer".

---

## 6. Parando o ambiente

6.1. Para parar os serviços do Docker, execute:
```bash
docker compose down
```
Isso irá parar e remover os containers, redes e volumes criados pelo Docker Compose.