import socket
import segment
from rdtReceiver import Receiver

channel = socket.socket(
    socket.AF_INET, socket.SOCK_DGRAM
)
channel.bind(("127.0.0.1", 0))
channel.settimeout(2)

sock = socket.socket(
    socket.AF_INET, socket.SOCK_DGRAM
)
sock.bind(("127.0.0.1", 0))

receiver = Receiver(
    sock, channel.getsockname(), "gbn"
)
receiver.start()


def send_segment(seq, payload):
    seg = segment.RDTSegment(
        seqNum=seq,
        flags=0,
        payload=payload
    )

    channel.sendto(seg.pack(), sock.getsockname())

    data, _ = channel.recvfrom(65535)
    ack = segment.RDTSegment.unpack(data)

    print("ACK received:", ack.ackNum)


try:
    print("\n--- Test 1: Normal delivery ---")

    send_segment(0, b"abc")
    print("Delivered:", receiver.receive())

    print("\n--- Test 2: Duplicate segment ---")

    send_segment(0, b"abc")
    print("Outstanding:", receiver.buf.outstanding())

    print("\n--- Test 3: Out-of-order segment ---")

    send_segment(2, b"xyz")
    print("Outstanding:", receiver.buf.outstanding())

    print("\n--- Test 4: Next expected segment ---")

    send_segment(1, b"def")
    print("Delivered:", receiver.receive())

    print("\nNext expected:", receiver.buf.firstEmpty())

finally:
    receiver.running = False
    receiver.buf.close()
    receiver.thread.join(timeout=1)

    sock.close()
    channel.close()