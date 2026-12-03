import socket
import sys
import time
import threading
from pathlib import Path

sys.path.insert(
    0, str(Path(__file__).resolve().parents[2])
)

import config
import segment
from rdtSender import Sender

# Temporary settings for this isolated test.
config.WINDOW = 4
config.RTO_INIT = 2.0

channel = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
channel.bind(("127.0.0.1", 0))
channel.settimeout(3)

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.bind(("127.0.0.1", 0))

sender = Sender(sock, channel.getsockname(), "gbn")
sender.start()

started = threading.Event()
finished = threading.Event()


def send_extra():
    started.set()

    if sender.send(b"extra"):
        finished.set()


def receive_sequence():
    data, _ = channel.recvfrom(65535)
    return segment.RDTSegment.unpack(data).seqNum


def acknowledge(number):
    ack = segment.RDTSegment(
        ackNum=number,
        flags=segment.FLAG_ACK,
        rcvWin=config.RCV_BUF
    )

    channel.sendto(ack.pack(), sock.getsockname())


try:
    print("--- Test 1: Fill the sender window ---")

    for i in range(4):
        assert sender.send(bytes([i]))

    original = [
        receive_sequence() for _ in range(4)
    ]

    print("Original sequences:", original)
    print("Outstanding:", sender.buf.outstanding())

    assert original == [0, 1, 2, 3]
    assert sender.buf.outstanding() == 4

    print("\n--- Test 2: Attempt a fifth transmission ---")

    worker = threading.Thread(
        target=send_extra,
        daemon=True
    )

    worker.start()
    assert started.wait(timeout=1)

    blocked = not finished.wait(timeout=0.1)

    print("Application blocked:", blocked)
    print("Outstanding:", sender.buf.outstanding())

    assert blocked
    assert sender.buf.outstanding() == 4

    print("\n--- Test 3: Free space using ACK 0 ---")

    acknowledge(0)

    resumed = finished.wait(timeout=1)

    print("Application resumed:", resumed)

    assert resumed

    seq = receive_sequence()

    print("New sequence transmitted:", seq)
    print("Outstanding:", sender.buf.outstanding())

    assert seq == 4
    assert sender.buf.outstanding() == 4

    print("\n--- Test 4: Acknowledge all remaining data ---")

    acknowledge(4)

    end = time.monotonic() + 1

    while time.monotonic() < end:
        if sender.buf.outstanding() == 0:
            break

        time.sleep(0.005)

    with sender.lock:
        print("Outstanding:", sender.buf.outstanding())
        print("Deadline:", sender.deadline)

        assert sender.buf.outstanding() == 0
        assert sender.deadline is None

    print("\nSynchronization test: PASS")

finally:
    sender.running = False
    sender.buf.close()
    sender.thread.join(timeout=1)

    sock.close()
    channel.close()