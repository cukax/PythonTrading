import asyncio
import pytest

class DummyMsg:
    def __init__(self, value: bytes):
        self.value = value

async def message_generator(values):
    for v in values:
        yield DummyMsg(v)
        await asyncio.sleep(0)

async def fake_processor(raw: bytes, schema):
    # Fake processor: convert bytes to string
    if isinstance(raw, bytes):
        return raw.decode('utf-8')
    return raw

@pytest.mark.asyncio
async def test_consumer_with_iterator():
    from app.kafka_consumer import consume
    from app.ring_buffer import RingBuffer

    values = [b'one', b'two', b'three']
    it = message_generator(values)
    buf = RingBuffer[str](capacity=10)

    # Run consume which should process all messages from the iterator
    await asyncio.wait_for(consume(topic='unused', bootstrap_servers=None, schema_path='tests/dummy.avsc', buffer=buf, processor=fake_processor, message_iterator=it), timeout=5)

    items = await buf.get_all()
    assert items == ['one', 'two', 'three']
