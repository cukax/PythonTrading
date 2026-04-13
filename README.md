# Kafka Avro Consumer

Consumidor asíncrono de Kafka en Python que decodifica mensajes Avro usando esquemas locales y almacena resultados en un buffer circular en memoria (ring buffer).

Requisitos
- Python 3.11+ (se usó 3.14 en el entorno de desarrollo)
- Poetry (recomendado) o pip como alternativa
- Dependencias: aiokafka, fastavro, pytest, pytest-asyncio

Instalación (Poetry - recomendado)
1. Instalar Poetry (https://python-poetry.org/docs/)
2. Desde la raíz del proyecto:
   poetry install

Instalación (sin Poetry)
1. Usar el lanzador py: py -3 -m pip install --user aiokafka fastavro pytest pytest-asyncio

Estructura y uso
- app/main.py: punto de entrada (editar topic, bootstrap_servers y schema_path según su entorno).
- app/avro_loader.py: carga y parseo de esquemas Avro (.avsc)
- app/kafka_consumer.py: consumidor asíncrono (usa aiokafka) y soporte para inyección de iterador para pruebas
- app/ring_buffer.py: ring buffer en memoria con API sincrona y asíncrona

Ejecutar el consumidor (ejemplo)
- Editar app/main.py para ajustar 'my-topic', 'localhost:9092' y la ruta del esquema (por ejemplo 'schemas/my_schema.avsc').
- Ejecutar: py -3 -m app.main

Pruebas
- Ejecutar la suite de pruebas con:
  py -3 -m pytest

Notas
- El proyecto soporta esquemas Avro cargados localmente (.avsc). Si usa Schema Registry o autenticación (SASL/SSL), añadirá pasos de configuración adicionales.
- El código incluye hooks para facilitar pruebas (p. ej. consumir desde un iterador simulado).
- Actualmente se instaló dependencias con pip en el entorno del usuario cuando Poetry no estaba disponible; instalar Poetry más tarde es opcional.

Contribuir
- Abrir PRs, añadir tests y documentar cambios en README.
