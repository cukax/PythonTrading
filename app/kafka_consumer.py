import asyncio
from typing import Any, AsyncIterator, Callable, Optional

try:
    from aiokafka import AIOKafkaConsumer  # type: ignore
except Exception:
    AIOKafkaConsumer = None  # type: ignore

from .avro_loader import load_avro_schema
from .ring_buffer import RingBuffer
from .processor import process_message

MessageProcessor = Callable[[bytes, Any], Any]


async def _consume_from_iterator(message_iter: AsyncIterator[Any], schema: Any, buffer: RingBuffer, processor: MessageProcessor):
    async for msg in message_iter:
        try:
            data = await processor(msg.value, schema) if asyncio.iscoroutinefunction(processor) else await asyncio.to_thread(processor, msg.value, schema)
            await buffer.append(data)
        except Exception:
            # TODO: add logging, metrics, and error handling
            continue


async def consume(topic: str,
                  bootstrap_servers: Optional[str],
                  schema_path: str,
                  buffer: RingBuffer,
                  processor: MessageProcessor = process_message,
                  message_iterator: Optional[AsyncIterator[Any]] = None):
    """Consume messages either from a provided async iterator (for testing) or from a live Kafka topic.

    If message_iterator is provided, it's used directly. Otherwise, an aiokafka AIOKafkaConsumer is created.
    """
    schema = load_avro_schema(schema_path)

    if message_iterator is not None:
        # Use provided iterator (useful for tests/integration)
        await _consume_from_iterator(message_iterator, schema, buffer, processor)
        return

    if AIOKafkaConsumer is None:
        raise RuntimeError('aiokafka is not available in this environment')

    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        enable_auto_commit=True,
        auto_offset_reset='earliest'
    )

    await consumer.start()
    try:
        async for msg in consumer:
            try:
                data = await processor(msg.value, schema) if asyncio.iscoroutinefunction(processor) else await asyncio.to_thread(processor, msg.value, schema)
                await buffer.append(data)
            except Exception:
                # TODO: add logging, metrics, and error handling
                continue
    finally:
        await consumer.stop()
