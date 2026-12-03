import subprocess
import sys
import time
import re
from pathlib import Path

python = sys.executable

folder = Path("task1_stress_tests")
folder.mkdir(exist_ok=True)

original = Path("fileSent").read_bytes()
passed = 0


def wait_for_log(process, path, message):
    deadline = time.monotonic() + 3

    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError("Process exited unexpectedly")

        if message in path.read_text(errors="replace"):
            return

        time.sleep(0.02)

    raise RuntimeError("Process startup timed out")


for run in range(1, 11):

    print(f"\n--- Run {run}/10 ---", flush=True)

    channel_log = folder / f"channel_{run}.log"
    send_log = folder / f"send_{run}.log"
    recv_log = folder / f"recv_{run}.log"
    output = folder / f"received_{run}"

    output.unlink(missing_ok=True)

    processes = []

    with channel_log.open("w") as log:

        try:
            channel = subprocess.Popen(
                [python, "channel.py", "--profile", "hostile"],
                stdout=log,
                stderr=subprocess.STDOUT
            )
            processes.append(channel)

            wait_for_log(channel, channel_log, "side receiver")

            receiver = subprocess.Popen([
                python, "rdtReceiver.py",
                "--channel", "51002",
                "--out", str(output),
                "--protocol", "gbn",
                "--trace", str(recv_log)
            ])
            processes.append(receiver)

            wait_for_log(
                channel, channel_log, "receiver registered"
            )

            sender = subprocess.Popen([
                python, "rdtSender.py",
                "--channel", "51001",
                "--in", "fileSent",
                "--protocol", "gbn",
                "--trace", str(send_log)
            ])
            processes.append(sender)

            sender.wait(timeout=20)
            receiver.wait(timeout=12)

            identical = output.read_bytes() == original

            sent = send_log.read_text()
            received = recv_log.read_text()

            transmissions = sent.count("ev=SEND")
            timeouts = sent.count("ev=TIMEOUT")

            delivered = re.findall(
                r"ev=DELIVER\s+seq=(\d+)", received
            )

            correct_order = delivered == [
                str(i) for i in range(20)
            ]

            success = (
                identical
                and correct_order
                and sender.returncode == 0
                and receiver.returncode == 0
            )

            print("Identical:", identical)
            print("Transmissions:", transmissions)
            print("Timeouts:", timeouts)
            print("Delivered:", len(delivered))
            print("Correct delivery order:", correct_order)

            if success:
                passed += 1
                print("Result: PASS")
            else:
                print("Result: FAIL")

        except Exception as error:
            print("Result: FAIL")
            print("Error:", error)

        finally:
            for process in reversed(processes):
                if process.poll() is None:
                    process.terminate()

                process.wait()

print(f"\nFINAL RESULT: {passed}/10 tests passed")