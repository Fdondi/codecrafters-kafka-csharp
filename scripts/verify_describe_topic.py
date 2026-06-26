#!/usr/bin/env python3
"""Send DescribeTopicPartitions for 'saz' and check the response parses."""
import socket
import struct
import subprocess
import time
import sys

ROOT = "/home/fdondi/Documents/GitHub/codecrafters-kafka-csharp"

proc = subprocess.Popen(["dotnet", "bin/Debug/net9.0/codecrafters-kafka.dll"], cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
time.sleep(2)

try:
    topic = b"saz"
    body = bytearray()
    body += bytes([2])
    body += bytes([len(topic) + 1]) + topic
    body += bytes([0])
    body += struct.pack(">i", 1)
    body += bytes([0xFF])
    body += bytes([0])

    header = struct.pack(">hhi", 75, 0, 42) + struct.pack(">h", -1) + bytes([0])
    message = header + body
    frame = struct.pack(">i", len(message)) + message

    sock = socket.create_connection(("127.0.0.1", 9092), timeout=2)
    sock.sendall(frame)
    size = struct.unpack(">i", sock.recv(4))[0]
    resp = sock.recv(size)
    sock.close()

    offset = 4 + 1
    throttle = struct.unpack(">i", resp[offset:offset+4])[0]
    offset += 4
    topic_count_plus, sz = 0, 0
    val = 0
    shift = 0
    while True:
        b = resp[offset]
        offset += 1
        val |= (b & 0x7F) << shift
        if (b & 0x80) == 0:
            topic_count_plus = val
            break
        shift += 7
    topic_count = topic_count_plus - 1
    print("topic_count", topic_count)
    err = struct.unpack(">h", resp[offset:offset+2])[0]
    offset += 2
    name_len_plus = resp[offset]
    offset += 1
    name = resp[offset:offset+name_len_plus-1].decode()
    offset += name_len_plus - 1
    print("error", err, "name", name)
    if err != 0 or name != "saz" or topic_count != 1:
        sys.exit(1)
    print("ok")
finally:
    proc.terminate()
    proc.wait(timeout=3)
