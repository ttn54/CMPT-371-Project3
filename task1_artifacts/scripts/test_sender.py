import socket
import segment
from rdtSender import Sender

channel = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
channel.bind(("127.0.0.1", 0))
channel.settimeout(2)

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.bind(("127.0.0.1", 0))

sender = Sender(sock, channel.getsockname(), "gbn")
sender.start()

try:
    # Send the original segment.
    print("Send accepted:", sender.send(b"abc"))

    data, addr = channel.recvfrom(65535)
    first = segment.RDTSegment.unpack(data)

    print("Original sequence:", first.seqNum)
    print("Original payload:", first.payload)

    # Deliberately withhold the ACK to trigger a timeout.
    data, addr = channel.recvfrom(65535)
    retry = segment.RDTSegment.unpack(data)

    print("Retransmitted sequence:", retry.seqNum)
    print("Same payload:", retry.payload == first.payload)

    # Acknowledge the retransmitted segment.
    ack = segment.RDTSegment(
        ackNum=retry.seqNum,
        flags=segment.FLAG_ACK,
        rcvWin=8
    )

    channel.sendto(ack.pack(), addr)

    import time

    end = time.monotonic() + 1

    while time.monotonic() < end:
        if sender.buf.outstanding() == 0:
            break
        time.sleep(0.005)

    with sender.lock:
        print("Outstanding:", sender.buf.outstanding())
        print("Deadline:", sender.deadline)

finally:
    sender.running = False
    sender.thread.join(timeout=1)
    sock.close()
    channel.close()