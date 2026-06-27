using System.Buffers.Binary;
using System.Text;

interface IKafkaEncodable
{
    void Encode(List<byte> destination);
}

static class KafkaBinary
{
    public static byte ReadByte(byte[] buffer, ref int offset) => buffer[offset++];

    public static short ReadInt16BigEndian(byte[] buffer, int offset) =>
        BinaryPrimitives.ReadInt16BigEndian(buffer.AsSpan(start: offset, length: 2));

    public static short ReadInt16BigEndian(byte[] buffer, ref int offset)
    {
        short value = ReadInt16BigEndian(buffer, offset);
        offset += 2;
        return value;
    }

    public static int ReadInt32BigEndian(byte[] buffer, int offset) =>
        BinaryPrimitives.ReadInt32BigEndian(buffer.AsSpan(start: offset, length: 4));

    public static int ReadInt32BigEndian(byte[] buffer, ref int offset)
    {
        int value = ReadInt32BigEndian(buffer, offset);
        offset += 4;
        return value;
    }

    public static long ReadInt64BigEndian(byte[] buffer, int offset) =>
        BinaryPrimitives.ReadInt64BigEndian(buffer.AsSpan(start: offset, length: 8));

    public static long ReadInt64BigEndian(byte[] buffer, ref int offset)
    {
        long value = ReadInt64BigEndian(buffer, offset);
        offset += 8;
        return value;
    }

    public static void Skip(byte[] buffer, ref int offset, int count) => offset += count;

    public static int ReadSignedVarint(byte[] buffer, ref int offset)
    {
        (uint raw, int size) = ReadUnsignedVarint(buffer, offset);
        offset += size;
        return (int)((raw >> 1) ^ (~(raw & 1) + 1));
    }

    public static int ReadUnsignedVarint(byte[] buffer, ref int offset)
    {
        (uint value, int size) = ReadUnsignedVarint(buffer, offset);
        offset += size;
        return (int)value;
    }

    public static (uint Value, int Size) ReadUnsignedVarint(byte[] buffer, int offset)
    {
        uint value = 0;
        int shift = 0;
        int position = offset;

        while (true)
        {
            byte current = buffer[position++];
            value |= (uint)(current & 0x7F) << shift;
            if ((current & 0x80) == 0)
                return (value, position - offset);

            shift += 7;
        }
    }

    public static Guid ReadUuid(byte[] buffer, ref int offset)
    {
        Guid value = new(buffer.AsSpan(offset, 16));
        offset += 16;
        return value;
    }

    public static int ReadCompactArrayLength(byte[] buffer, ref int offset) =>
        ReadUnsignedVarint(buffer, ref offset) - 1;

    public static string ReadCompactString(byte[] buffer, ref int offset)
    {
        int length = ReadUnsignedVarint(buffer, ref offset) - 1;
        string value = Encoding.UTF8.GetString(buffer, offset, length);
        offset += length;
        return value;
    }

    public static IReadOnlyList<int> ReadCompactInt32Array(byte[] buffer, ref int offset)
    {
        int count = ReadCompactArrayLength(buffer, ref offset);
        int[] items = new int[count];
        for (int i = 0; i < count; i++)
            items[i] = ReadInt32BigEndian(buffer, ref offset);

        return items;
    }

    public static IReadOnlyList<Guid> ReadCompactUuidArray(byte[] buffer, ref int offset)
    {
        int count = ReadCompactArrayLength(buffer, ref offset);
        Guid[] items = new Guid[count];
        for (int i = 0; i < count; i++)
            items[i] = ReadUuid(buffer, ref offset);

        return items;
    }

    public static void SkipTagBuffer(byte[] buffer, ref int offset) => ReadUnsignedVarint(buffer, ref offset);

    public static void SkipCompactNullableString(byte[] buffer, ref int offset)
    {
        int length = ReadUnsignedVarint(buffer, ref offset);
        if (length > 0)
            offset += length - 1;
    }

    public static byte[] ReadCompactBytes(byte[] buffer, ref int offset)
    {
        int length = ReadUnsignedVarint(buffer, ref offset);
        if (length <= 0)
            return [];

        int dataLength = length - 1;
        byte[] value = buffer.AsSpan(offset, dataLength).ToArray();
        offset += dataLength;
        return value;
    }

    public static void SkipCompactBytes(byte[] buffer, ref int offset) =>
        _ = ReadCompactBytes(buffer, ref offset);

    public static void SkipNullableCursor(byte[] buffer, ref int offset)
    {
        if (buffer[offset] == 0xFF)
        {
            offset += 1;
            return;
        }

        ReadCompactString(buffer, ref offset);
        ReadInt32BigEndian(buffer, ref offset);
        SkipTagBuffer(buffer, ref offset);
    }

    public static void WriteInt16BigEndian(List<byte> destination, short value)
    {
        Span<byte> bytes = stackalloc byte[2];
        BinaryPrimitives.WriteInt16BigEndian(bytes, value);
        destination.AddRange(bytes);
    }

    public static void WriteInt32BigEndian(List<byte> destination, int value)
    {
        Span<byte> bytes = stackalloc byte[4];
        BinaryPrimitives.WriteInt32BigEndian(bytes, value);
        destination.AddRange(bytes);
    }

    public static void WriteInt64BigEndian(List<byte> destination, long value)
    {
        Span<byte> bytes = stackalloc byte[8];
        BinaryPrimitives.WriteInt64BigEndian(bytes, value);
        destination.AddRange(bytes);
    }

    public static void WriteUnsignedVarint(List<byte> destination, uint value)
    {
        while ((value & 0xFFFFFF80) != 0)
        {
            destination.Add((byte)((value & 0x7F) | 0x80));
            value >>= 7;
        }

        destination.Add((byte)value);
    }

    public static void WriteTagBuffer(List<byte> destination) => WriteUnsignedVarint(destination, 0);

    public static void WriteString(List<byte> destination, string value)
    {
        WriteInt16BigEndian(destination, (short)value.Length);
        destination.AddRange(Encoding.UTF8.GetBytes(value));
    }

    public static void WriteCompactString(List<byte> destination, string value)
    {
        WriteUnsignedVarint(destination, (uint)(value.Length + 1));
        destination.AddRange(Encoding.UTF8.GetBytes(value));
    }

    public static void WriteRecords(List<byte> destination, ReadOnlySpan<byte> value)
    {
        WriteInt32BigEndian(destination, value.Length);
        destination.AddRange(value);
    }

    public static void WriteInt32Array(List<byte> destination, IReadOnlyList<int> items)
    {
        WriteInt32BigEndian(destination, items.Count);
        foreach (int item in items)
            WriteInt32BigEndian(destination, item);
    }

    public static void WriteNullLegacyArray(List<byte> destination) =>
        WriteInt32BigEndian(destination, -1);

    public static void WriteCompactBytes(List<byte> destination, ReadOnlySpan<byte> value)
    {
        WriteUnsignedVarint(destination, (uint)(value.Length + 1));
        destination.AddRange(value);
    }

    public static void WriteEmptyCompactBytes(List<byte> destination) =>
        WriteUnsignedVarint(destination, 1);

    public static void WriteUuid(List<byte> destination, Guid value) =>
        destination.AddRange(value.ToByteArray());

    public static void WriteCompactArray<T>(List<byte> destination, IReadOnlyList<T> items)
        where T : IKafkaEncodable
    {
        WriteUnsignedVarint(destination, (uint)(items.Count + 1));
        foreach (T item in items)
            item.Encode(destination);
    }

    public static void WriteCompactInt32Array(List<byte> destination, IReadOnlyList<int> items)
    {
        WriteUnsignedVarint(destination, (uint)(items.Count + 1));
        foreach (int item in items)
            WriteInt32BigEndian(destination, item);
    }

    public static void WriteNullCompactInt32Array(List<byte> destination) =>
        WriteUnsignedVarint(destination, 0);

    public static void WriteNullNextCursor(List<byte> destination) => destination.Add(0xFF);

    public static byte[] WrapResponse(int correlationId, List<byte> body, short responseHeaderVersion)
    {
        List<byte> payload = [];
        WriteInt32BigEndian(payload, correlationId);
        if (responseHeaderVersion >= 1)
            WriteTagBuffer(payload);
        payload.AddRange(body);

        List<byte> response = [];
        WriteInt32BigEndian(response, payload.Count);
        response.AddRange(payload);

        return response.ToArray();
    }
}
