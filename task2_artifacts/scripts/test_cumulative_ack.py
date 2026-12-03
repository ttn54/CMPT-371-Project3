import socket
import sys
import time
from pathlib import Path

# Allow imports from the main Rdt directory.
sys.path.insert(
    0, str(Path(__file__).resolve().parents[2])
)

import config
import segment
from rdtSender import Sender

# Temporary setting for this test only.
config.WINDOW = 4

channel = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
channel.bind(("127.0.0.1", 0))
channel.settimeout(2)

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.bind(("127.0.0.1", 0))

sender = Sender(sock, channel.getsockname(), "gbn")
sender.start()


def acknowledge(number):
    ack = segment.RDTSegment(
        ackNum=number,
        flags=segment.FLAG_ACK,
        rcvWin=config.RCV_BUF
    )

    channel.sendto(ack.pack(), sock.getsockname())


def check_state(expected_base):
    end = time.monotonic() + 1

    while time.monotonic() < end:
        with sender.lock:
            with sender.buf.cv:
                if sender.buf.base == expected_base:
                    print("Base:", sender.buf.base)
                    print("Outstanding:",
                          sender.buf.outstanding())
                    print("Timer active:",
                          sender.deadline is not None)
                    return

        time.sleep(0.005)

    raise RuntimeError("Window did not advance")


try:
    print("--- Sending four segments ---")

    for i in range(4):
        sender.send(bytes([i]))

        data, _ = channel.recvfrom(65535)
        seg = segment.RDTSegment.unpack(data)

        print("Received sequence:", seg.seqNum)

    print("Outstanding:", sender.buf.outstanding())

    print("\n--- Sending only ACK 2 ---")
    acknowledge(2)
    check_state(3)

    print("\n--- Sending ACK 3 ---")
    acknowledge(3)
    check_state(4)

    print("\nCumulative ACK test: PASS")

finally:
    sender.running = False
    sender.thread.join(timeout=1)
    sock.close()
    channel.close()