using System.Buffers.Binary;
using System.Text;

interface IKafkaEncodable
{
    void Encode(List<byte> destination);
}

static class KafkaBinary
{
    public static short ReadInt16BigEndian(byte[] buffer, int offset) =>
        BinaryPrimitives.ReadInt16BigEndian(buffer.AsSpan(start: offset, length: 2));

    public static int ReadInt32BigEndian(byte[] buffer, int offset) =>
        BinaryPrimitives.ReadInt32BigEndian(buffer.AsSpan(start: offset, length: 4));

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

    public static int ReadCompactArrayLength(byte[] buffer, ref int offset)
    {
        (uint lengthPlusOne, int size) = ReadUnsignedVarint(buffer, offset);
        offset += size;
        return (int)lengthPlusOne - 1;
    }

    public static string ReadCompactString(byte[] buffer, ref int offset)
    {
        (uint lengthPlusOne, int varintSize) = ReadUnsignedVarint(buffer, offset);
        offset += varintSize;

        int length = (int)lengthPlusOne - 1;
        string value = Encoding.UTF8.GetString(buffer, offset, length);
        offset += length;
        return value;
    }

    public static void SkipTagBuffer(byte[] buffer, ref int offset)
    {
        (_, int size) = ReadUnsignedVarint(buffer, offset);
        offset += size;
    }

    public static void SkipNullableCursor(byte[] buffer, ref int offset)
    {
        if (buffer[offset] == 0xFF)
        {
            offset += 1;
            return;
        }

        ReadCompactString(buffer, ref offset);
        offset += 4;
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

    public static void WriteCompactString(List<byte> destination, string value)
    {
        WriteUnsignedVarint(destination, (uint)(value.Length + 1));
        destination.AddRange(Encoding.UTF8.GetBytes(value));
    }

    public static void WriteUuid(List<byte> destination, Guid value) =>
        destination.AddRange(value.ToByteArray());

    public static void WriteCompactArray<T>(List<byte> destination, IReadOnlyList<T> items)
        where T : IKafkaEncodable
    {
        WriteUnsignedVarint(destination, (uint)(items.Count + 1));
        foreach (T item in items)
            item.Encode(destination);
    }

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
