import threading
import time
import segment

b = segment.RdtBuffer(4)

print("empty:", b.freeSlots(), b.outstanding())

for i in range(3):
    b.putNext(
        segment.RDTSegment(
            seqNum=i,
            length=1,
            payload=bytes([i])
        )
    )

print("after 3 puts:", b.freeSlots(), b.outstanding())
print("firstEmpty:", b.firstEmpty())

print("getNext seqNum:", b.getNext().seqNum)

print("drained:", [b.getNext().seqNum for _ in range(2)])
print("now empty:", b.freeSlots(), b.outstanding())


def later():
    time.sleep(1)
    b.putNext(
        segment.RDTSegment(
            seqNum=9,
            length=1,
            payload=b"z"
        )
    )


threading.Thread(target=later).start()

start = time.monotonic()
seg = b.getNext()

print("blocked for %.1fs, got seq %d" %
      (time.monotonic() - start, seg.seqNum))

b.close()

print("after close:", b.getNext())