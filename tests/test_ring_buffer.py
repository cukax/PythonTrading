import pytest
import asyncio
from app.ring_buffer import RingBuffer

@pytest.mark.asyncio
async def test_ringbuffer_append_and_get_all():
    rb = RingBuffer[int](capacity=3)
    await rb.append(1)
    await rb.append(2)
    await rb.append(3)
    await rb.append(4)
    vals = await rb.get_all()
    assert vals == [2,3,4]
