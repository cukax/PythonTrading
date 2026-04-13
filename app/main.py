import asyncio
from .ring_buffer import RingBuffer
from .kafka_consumer import consume

async def simulate_messages():
    """Simula algunos mensajes para testing sin Kafka real."""
    class MockMessage:
        def __init__(self, value):
            self.value = value

    # Simulamos algunos mensajes Avro codificados
    # Para "Dummy" record con un campo "value" de tipo string
    test_messages = [
        MockMessage(b'\x00test1'),  # Avro encoding simple
        MockMessage(b'\x00test2'),
        MockMessage(b'\x00test3'),
    ]

    for msg in test_messages:
        yield msg
        await asyncio.sleep(0.1)

async def main():
    buffer = RingBuffer(capacity=1000)
    await consume('my-topic', 'localhost:9092', 'schema.avsc', buffer, message_iterator=simulate_messages())

    # Mostrar los mensajes procesados
    messages = await buffer.get_all()
    print(f"✓ Programa ejecutado exitosamente")
    print(f"✓ Mensajes procesados: {len(messages)}")
    for i, msg in enumerate(messages, 1):
        print(f"  {i}. {msg}")

if __name__ == '__main__':
    asyncio.run(main())
