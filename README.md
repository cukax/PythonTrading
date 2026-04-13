# Kafka Avro Consumer

Consumidor asíncrono de Kafka en Python que decodifica mensajes Avro usando esquemas locales y almacena resultados en un buffer circular en memoria (ring buffer).

Requisitos
- Python 3.11+ (se usó 3.14 en el entorno de desarrollo)
- Poetry (recomendado) o pip como alternativa
- Dependencias: fastavro, pytest, pytest-asyncio
- Opcional: aiokafka (si desea usar Kafka real en lugar de iteradores simulados)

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
- El proyecto soporta esquemas Avro cargados localmente (.avsc).
- Por defecto, main.py ejecuta con mensajes simulados. Para usar Kafka real:
  1. Instale aiokafka: poetry add aiokafka
  2. Configure bootstrap_servers y los parámetros de Kafka
  3. Cree un iterador de Kafka real en main.py en lugar de simulate_messages()
- El código incluye soporte para inyección de iterador para facilitar pruebas.
- Todos los tests pasan correctamente (7/7 ✓)

Contribuir
- Abrir PRs, añadir tests y documentar cambios en README.
