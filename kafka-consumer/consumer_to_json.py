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