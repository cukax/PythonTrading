import asyncio
from .ring_buffer import RingBuffer
from .kafka_consumer import consume

def main():
    buffer = RingBuffer(capacity=1000)
    asyncio.run(consume('my-topic', 'localhost:9092', 'schema.avsc', buffer))

if __name__ == '__main__':
    main()
