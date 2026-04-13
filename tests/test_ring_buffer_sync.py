from app.ring_buffer import RingBuffer


def test_sync_append_and_get_all():
    rb = RingBuffer[int](capacity=3)
    rb.append_sync(1)
    rb.append_sync(2)
    rb.append_sync(3)
    rb.append_sync(4)
    assert rb.get_all_sync() == [2, 3, 4]
    assert len(rb) == 3


def test_get_latest_sync():
    rb = RingBuffer[int](capacity=5)
    for i in range(1, 6):
        rb.append_sync(i)
    assert rb.get_latest_sync(2) == [4, 5]
    assert rb.get_latest_sync(0) == []
