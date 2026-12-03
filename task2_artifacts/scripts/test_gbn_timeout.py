import socket
import sys
import time
from pathlib import Path

sys.path.insert(
    0, str(Path(__file__).resolve().parents[2])
)

import config
import segment
from rdtSender import Sender

# Temporary configuration for this test only.
config.WINDOW = 4
config.RTO_INIT = 0.5

channel = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
channel.bind(("127.0.0.1", 0))
channel.settimeout(2)

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.bind(("127.0.0.1", 0))

sender = Sender(sock, channel.getsockname(), "gbn")
sender.start()


def receive_sequence():
    data, _ = channel.recvfrom(65535)
    assert segment.RDTSegment.validate(data) is None
    return segment.RDTSegment.unpack(data).seqNum


def acknowledge(number):
    ack = segment.RDTSegment(
        ackNum=number,
        flags=segment.FLAG_ACK,
        rcvWin=config.RCV_BUF
    )

    channel.sendto(ack.pack(), sock.getsockname())


def wait_for_base(expected):
    end = time.monotonic() + 2

    while time.monotonic() < end:
        with sender.lock:
            with sender.buf.cv:
                if sender.buf.base == expected:
                    return

        time.sleep(0.005)

    raise RuntimeError("Sender base did not advance")


try:
    print("--- Test 1: Initial transmission ---")

    for i in range(4):
        assert sender.send(bytes([i]))

    original = [
        receive_sequence() for _ in range(4)
    ]

    print("Original sequences:", original)

    assert original == [0, 1, 2, 3]

    print("\n--- Test 2: Withhold all ACKs ---")

    retransmitted = [
        receive_sequence() for _ in range(4)
    ]

    print("Retransmitted sequences:", retransmitted)

    assert retransmitted == [0, 1, 2, 3]

    print("\n--- Test 3: Acknowledge first two segments ---")

    acknowledge(1)
    wait_for_base(2)

    print("Base:", sender.buf.base)
    print("Outstanding:", sender.buf.outstanding())

    print("\n--- Test 4: Wait for another timeout ---")

    remaining = [
        receive_sequence() for _ in range(2)
    ]

    print("Retransmitted sequences:", remaining)

    assert remaining == [2, 3]

    print("\n--- Test 5: Acknowledge remaining segments ---")

    acknowledge(3)
    wait_for_base(4)

    with sender.lock:
        print("Outstanding:", sender.buf.outstanding())
        print("Deadline:", sender.deadline)

        assert sender.buf.outstanding() == 0
        assert sender.deadline is None

    print("\nGo-Back-N retransmission test: PASS")

finally:
    sender.running = False
    sender.thread.join(timeout=1)

    sock.close()
    channel.close()