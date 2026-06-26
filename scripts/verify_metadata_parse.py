#!/usr/bin/env python3
import struct

def read_uvarint(data, offset):
    value = 0
    shift = 0
    start = offset
    while True:
        b = data[offset]
        offset += 1
        value |= (b & 0x7F) << shift
        if (b & 0x80) == 0:
            return value, offset - start
        shift += 7

def read_svarint(data, offset):
    raw, size = read_uvarint(data, offset)
    value = (raw >> 1) ^ (-(raw & 1))
    return value, size

def read_compact_string(data, offset):
    length_plus_one, size = read_uvarint(data, offset)
    offset += size
    length = length_plus_one - 1
    return data[offset:offset+length].decode(), offset + length

def read_uuid(data, offset):
    return data[offset:offset+16], offset + 16

def read_compact_i32_array(data, offset):
    count_plus_one, size = read_uvarint(data, offset)
    offset += size
    count = count_plus_one - 1
    items = []
    for _ in range(count):
        items.append(struct.unpack('>i', data[offset:offset+4])[0])
        offset += 4
    return items, offset

topics = {}
partitions_by_topic = {}

data = open('/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log', 'rb').read()
offset = 0
while offset + 61 <= len(data):
    offset += 8
    batch_len = struct.unpack('>i', data[offset:offset+4])[0]
    offset += 4
    batch_end = offset + batch_len
    offset += 4
    magic = data[offset]
    offset += 1 + 4 + 2 + 4 + 8 + 8 + 8 + 2 + 4 + 4
    while offset < batch_end:
        rec_len, sz = read_svarint(data, offset)
        offset += sz
        rec_end = offset + rec_len
        offset += 1
        _, sz = read_svarint(data, offset); offset += sz
        _, sz = read_svarint(data, offset); offset += sz
        key_len, sz = read_svarint(data, offset); offset += sz
        if key_len > 0:
            offset += key_len
        val_len, sz = read_svarint(data, offset); offset += sz
        if val_len >= 0:
            val_start = offset
            val_end = val_start + val_len
            if data[val_start] == 1:
                p = val_start + 1
                rtype, sz = read_uvarint(data, p); p += sz
                rver, sz = read_uvarint(data, p); p += sz
                if rtype == 2:
                    name, p = read_compact_string(data, p)
                    uid, p = read_uuid(data, p)
                    topics[name] = uid
                    partitions_by_topic.setdefault(bytes(uid), [])
                    print('topic', name, uid.hex())
                elif rtype == 3:
                    pid = struct.unpack('>i', data[p:p+4])[0]; p += 4
                    uid, p = read_uuid(data, p)
                    replicas, p = read_compact_i32_array(data, p)
                    isr, p = read_compact_i32_array(data, p)
                    _, p = read_compact_i32_array(data, p)
                    _, p = read_compact_i32_array(data, p)
                    leader = struct.unpack('>i', data[p:p+4])[0]; p += 4
                    leader_epoch = struct.unpack('>i', data[p:p+4])[0]; p += 4
                    p += 4
                    if rver >= 1:
                        count_plus_one, sz = read_uvarint(data, p); p += sz
                        p += (count_plus_one - 1) * 16
                    partitions_by_topic.setdefault(bytes(uid), []).append((pid, leader, replicas, isr, leader_epoch))
                    print('partition', pid, 'leader', leader, 'replicas', replicas)
        offset = rec_end
    offset = batch_end

print('topics', list(topics.keys()))
print('partition counts', {k: len(v) for k,v in partitions_by_topic.items()})
