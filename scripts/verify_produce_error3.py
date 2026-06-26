#!/usr/bin/env python3
import socket
import subprocess
import time
import sys

REQUEST = bytes.fromhex(
    "000000780000000b47b36978000c6b61666b612d7465737465720000ffff0000753002076f72616e676502000002d04a"
    "000000000000000000003d00000000000272bc4ab00000000000000000191e05b6d8b00000191e05b6d8b000000000000"
    "00000000000000000000000116000000010a6d616e676f000000000"
)

EXPECTED_RESPONSE_SUFFIX = bytes.fromhex(
    "02076f72616e676502000002d00003"
    "ffffffffffffffffffffffffffffffffffffffffffffffff"
    "010000000000000000"
)


def main() -> int:
    server = subprocess.Popen(
        ["/home/fdondi/Documents/GitHub/codecrafters-kafka-csharp/bin/Debug/net9.0/codecrafters-kafka"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    time.sleep(0.5)

    try:
        with socket.create_connection(("127.0.0.1", 9092), timeout=2) as sock:
            sock.sendall(REQUEST)
            size = int.from_bytes(sock.recv(4), "big")
            response = sock.recv(size)
    finally:
        server.terminate()
        server.wait(timeout=5)

    correlation_id = REQUEST[8:12]
    if not response.startswith(correlation_id):
        print("unexpected correlation id", response[:8].hex())
        return 1

    body = response[5:]
    if body != EXPECTED_RESPONSE_SUFFIX:
        print("unexpected body")
        print("expected:", EXPECTED_RESPONSE_SUFFIX.hex())
        print("actual:  ", body.hex())
        return 1

    print("produce error 3 response matches fixture")
    return 0


if __name__ == "__main__":
    sys.exit(main())
