import subprocess
import sys
import time
import re
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT))

import config
import segment

assert config.WINDOW == 4
assert config.MSS == 100
assert segment.SEED == 32

python = sys.executable

artifacts = ROOT / "task2_artifacts"

stress = artifacts / "stress_tests"
stress.mkdir(exist_ok=True)

# Preserve previous results if the script is rerun.
folder = Path(tempfile.mkdtemp(
    prefix="gbn_", dir=stress
))

# Use the first 2000 bytes of our existing test input.
original = (artifacts / "inputs/fileSent").read_bytes()[:2000]

input_file = folder / "fileSent"
input_file.write_bytes(original)

expected = list(range(20))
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

    run_folder = folder / f"run_{run}"
    run_folder.mkdir()

    channel_log = run_folder / "channel.log"
    send_log = run_folder / "send.log"
    recv_log = run_folder / "recv.log"
    output = run_folder / "fileRcvd"

    processes = []

    with channel_log.open("w") as log:

        try:
            channel = subprocess.Popen(
                [python, "-u", "channel.py",
                 "--profile", "hostile"],
                stdout=log,
                stderr=subprocess.STDOUT,
                cwd=ROOT
            )

            processes.append(channel)

            wait_for_log(
                channel, channel_log, "side receiver"
            )

            receiver = subprocess.Popen([
                python, "rdtReceiver.py",
                "--channel", "51002",
                "--out", str(output),
                "--protocol", "gbn",
                "--trace", str(recv_log)
            ], cwd=ROOT)

            processes.append(receiver)

            wait_for_log(
                channel, channel_log, "receiver registered"
            )

            sender = subprocess.Popen([
                python, "rdtSender.py",
                "--channel", "51001",
                "--in", str(input_file),
                "--protocol", "gbn",
                "--trace", str(send_log)
            ], cwd=ROOT)

            processes.append(sender)

            sender.wait(timeout=30)
            receiver.wait(timeout=12)

            identical = output.read_bytes() == original

            sent = send_log.read_text()
            received = recv_log.read_text()

            transmissions = sent.count("ev=SEND")
            timeouts = sent.count("ev=TIMEOUT")

            delivered = [
                int(x) for x in re.findall(
                    r"ev=DELIVER\s+seq=(\d+)",
                    received
                )
            ]

            correct_order = delivered == expected

            duplicates = (
                len(delivered) - len(set(delivered))
            )

            rows = re.findall(
                r"ev=SEND\s+seq=(\d+).*?"
                r"base=(\d+) next=(\d+) win=(\d+)",
                sent
            )

            maximum = max(
                (int(n) - int(b) for s, b, n, w in rows),
                default=0
            )

            violations = sum(
                not (
                    int(b) <= int(s) < int(n)
                    and int(n) - int(b) <= int(w)
                    and int(w) == config.WINDOW
                )
                for s, b, n, w in rows
            )

            success = (
                identical
                and correct_order
                and duplicates == 0
                and len(rows) == transmissions
                and maximum == config.WINDOW
                and violations == 0
                and sender.returncode == 0
                and receiver.returncode == 0
            )

            print("Identical:", identical)
            print("Transmissions:", transmissions)
            print("Timeouts:", timeouts)
            print("Delivered:", len(delivered))
            print("Correct delivery order:", correct_order)
            print("Duplicate deliveries:", duplicates)
            print("Maximum outstanding:", maximum)
            print("Window violations:", violations)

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

                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


print(f"\nFINAL RESULT: {passed}/10 tests passed")
print("Logs saved in:", folder)