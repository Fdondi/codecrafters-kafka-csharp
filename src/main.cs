using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Text;

byte[] ReadExactly(Socket socket, int count)
{
    byte[] buffer = new byte[count];
    int totalRead = 0;
    while (totalRead < count)
    {
        int read = socket.Receive(buffer, totalRead, count - totalRead, SocketFlags.None);
        if (read == 0)
            throw new IOException("Connection closed before all bytes were received.");
        totalRead += read;
    }
    return buffer;
}

(RequestHeader Header, int BodyOffset) ParseRequestHeader(byte[] message)
{
    int offset = 0;

    short requestApiKey = KafkaBinary.ReadInt16BigEndian(message, offset);
    offset += 2;

    short requestApiVersion = KafkaBinary.ReadInt16BigEndian(message, offset);
    offset += 2;

    int correlationId = KafkaBinary.ReadInt32BigEndian(message, offset);
    offset += 4;

    short clientIdLength = KafkaBinary.ReadInt16BigEndian(message, offset);
    offset += 2;

    if (clientIdLength != -1)
        offset += clientIdLength;

    KafkaBinary.SkipTagBuffer(message, ref offset);

    return (
        new RequestHeader(
            RequestApiKey: requestApiKey,
            RequestApiVersion: requestApiVersion,
            CorrelationId: correlationId),
        offset);
}

void HandleClient(Socket client)
{
    using (client)
    {
        try
        {
            while (true)
            {
                int messageSize = KafkaBinary.ReadInt32BigEndian(
                    ReadExactly(client, 4),
                    0);
                byte[] message = ReadExactly(client, messageSize);
                (RequestHeader header, int bodyOffset) = ParseRequestHeader(message);

                byte[] response = KafkaApiRegistry.Handle(header, message, bodyOffset);
                client.Send(response);
            }
        }
        catch (IOException)
        {
        }
    }
}

TcpListener server = new TcpListener(IPAddress.Any, 9092);
server.Start();

while (true)
{
    Socket client = server.AcceptSocket();
    Thread thread = new Thread(() => HandleClient(client));
    thread.IsBackground = true;
    thread.Start();
}

interface IKafkaApiHandler
{
    short ApiKey { get; }

    byte[] Handle(RequestHeader header, byte[] message, int bodyOffset);
}

abstract class KafkaApiHandler<TRequest> : IKafkaApiHandler
{
    public abstract short ApiKey { get; }

    protected abstract short MinVersion { get; }

    protected abstract short MaxVersion { get; }

    public byte[] Handle(RequestHeader header, byte[] message, int bodyOffset)
    {
        if (!IsVersionSupported(header.RequestApiVersion))
            return BuildUnsupportedVersionResponse(header);

        return BuildResponse(header, Parse(message, bodyOffset));
    }

    protected bool IsVersionSupported(short version) =>
        version >= MinVersion && version <= MaxVersion;

    protected abstract TRequest Parse(byte[] message, int bodyOffset);

    protected abstract byte[] BuildResponse(RequestHeader header, TRequest request);

    protected abstract byte[] BuildUnsupportedVersionResponse(RequestHeader header);
}

static class KafkaApiRegistry
{
    static readonly Dictionary<short, IKafkaApiHandler> Handlers = new()
    {
        [ApiVersionsApi.ApiKeyValue] = new ApiVersionsApi(),
        [DescribeTopicPartitionsApi.ApiKeyValue] = new DescribeTopicPartitionsApi(),
    };

    public static byte[] Handle(RequestHeader header, byte[] message, int bodyOffset) =>
        Handlers.TryGetValue(header.RequestApiKey, out IKafkaApiHandler? handler)
            ? handler.Handle(header, message, bodyOffset)
            : ApiVersionsApi.BuildUnsupportedVersionResponse(header.CorrelationId);
}

sealed class ApiVersionsApi : KafkaApiHandler<ApiVersionsRequest>
{
    public const short ApiKeyValue = 18;
    public const short MinVersionValue = 0;
    public const short MaxVersionValue = 4;
    public const short ErrorUnsupportedVersion = 35;

    public override short ApiKey => ApiKeyValue;

    protected override short MinVersion => MinVersionValue;

    protected override short MaxVersion => MaxVersionValue;

    protected override ApiVersionsRequest Parse(byte[] message, int bodyOffset) =>
        ApiVersionsRequest.Instance;

    protected override byte[] BuildResponse(RequestHeader header, ApiVersionsRequest request) =>
        BuildResponse(header.CorrelationId, header.RequestApiVersion, errorCode: 0);

    protected override byte[] BuildUnsupportedVersionResponse(RequestHeader header) =>
        BuildResponse(header.CorrelationId, header.RequestApiVersion, ErrorUnsupportedVersion);

    public static byte[] BuildResponse(int correlationId, short responseVersion, short errorCode)
    {
        List<byte> body = [];
        new ApiVersionsResponseBody(
            ErrorCode: errorCode,
            ApiKeys: [
                ApiVersionsApi.VersionEntry,
                DescribeTopicPartitionsApi.VersionEntry,
            ],
            ResponseVersion: responseVersion).Encode(body);

        return KafkaBinary.WrapResponse(correlationId, body, responseHeaderVersion: 0);
    }

    public static ApiVersionEntry VersionEntry { get; } =
        new(ApiKey: ApiKeyValue, MinVersion: MinVersionValue, MaxVersion: MaxVersionValue);

    public static byte[] BuildUnsupportedVersionResponse(int correlationId) =>
        BuildResponse(correlationId, responseVersion: MaxVersionValue, ErrorUnsupportedVersion);
}

sealed class DescribeTopicPartitionsApi : KafkaApiHandler<DescribeTopicPartitionsRequest>
{
    public const short ApiKeyValue = 75;
    public const short MinVersionValue = 0;
    public const short MaxVersionValue = 0;
    public const short ErrorUnknownTopicOrPartition = 3;

    public override short ApiKey => ApiKeyValue;

    protected override short MinVersion => MinVersionValue;

    protected override short MaxVersion => MaxVersionValue;

    protected override DescribeTopicPartitionsRequest Parse(byte[] message, int bodyOffset)
    {
        int offset = bodyOffset;
        int topicCount = KafkaBinary.ReadCompactArrayLength(message, ref offset);
        List<string> topicNames = [];

        for (int i = 0; i < topicCount; i++)
        {
            topicNames.Add(KafkaBinary.ReadCompactString(message, ref offset));
            KafkaBinary.SkipTagBuffer(message, ref offset);
        }

        offset += 4;
        KafkaBinary.SkipNullableCursor(message, ref offset);
        KafkaBinary.SkipTagBuffer(message, ref offset);

        return new DescribeTopicPartitionsRequest(TopicNames: topicNames);
    }

    protected override byte[] BuildResponse(RequestHeader header, DescribeTopicPartitionsRequest request) =>
        BuildResponse(header.CorrelationId, request.TopicNames);

    protected override byte[] BuildUnsupportedVersionResponse(RequestHeader header) =>
        BuildResponse(header.CorrelationId, topicNames: []);

    public static byte[] BuildResponse(int correlationId, IReadOnlyList<string> topicNames)
    {
        List<byte> body = [];
        new DescribeTopicPartitionsResponseBody(
            Topics: topicNames.Select(TopicMetadata.Unknown).ToArray()).Encode(body);

        return KafkaBinary.WrapResponse(correlationId, body, responseHeaderVersion: 1);
    }

    public static ApiVersionEntry VersionEntry { get; } =
        new(ApiKey: ApiKeyValue, MinVersion: MinVersionValue, MaxVersion: MaxVersionValue);
}

record ApiVersionsRequest
{
    public static ApiVersionsRequest Instance { get; } = new();
}

record DescribeTopicPartitionsRequest(IReadOnlyList<string> TopicNames);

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

record RequestHeader(
    short RequestApiKey,
    short RequestApiVersion,
    int CorrelationId);

record ApiVersionEntry(short ApiKey, short MinVersion, short MaxVersion)
{
    public void Encode(List<byte> destination, short responseVersion)
    {
        KafkaBinary.WriteInt16BigEndian(destination, ApiKey);
        KafkaBinary.WriteInt16BigEndian(destination, MinVersion);
        KafkaBinary.WriteInt16BigEndian(destination, MaxVersion);
        if (responseVersion >= 3)
            KafkaBinary.WriteTagBuffer(destination);
    }
}

record ApiVersionsResponseBody(
    short ErrorCode,
    IReadOnlyList<ApiVersionEntry> ApiKeys,
    short ResponseVersion) : IKafkaEncodable
{
    public void Encode(List<byte> destination)
    {
        KafkaBinary.WriteInt16BigEndian(destination, ErrorCode);

        if (ResponseVersion >= 3)
        {
            KafkaBinary.WriteUnsignedVarint(destination, (uint)(ApiKeys.Count + 1));
            foreach (ApiVersionEntry entry in ApiKeys)
                entry.Encode(destination, ResponseVersion);
        }
        else
        {
            KafkaBinary.WriteInt32BigEndian(destination, ApiKeys.Count);
            foreach (ApiVersionEntry entry in ApiKeys)
                entry.Encode(destination, ResponseVersion);
        }

        if (ResponseVersion >= 1)
            KafkaBinary.WriteInt32BigEndian(destination, 0);

        if (ResponseVersion >= 3)
            KafkaBinary.WriteTagBuffer(destination);
    }
}

record DescribeTopicPartitionsResponseBody(IReadOnlyList<TopicMetadata> Topics) : IKafkaEncodable
{
    public void Encode(List<byte> destination)
    {
        KafkaBinary.WriteInt32BigEndian(destination, 0);
        KafkaBinary.WriteCompactArray(destination, Topics);
        KafkaBinary.WriteNullNextCursor(destination);
        KafkaBinary.WriteTagBuffer(destination);
    }
}

record TopicMetadata(
    short ErrorCode,
    string TopicName,
    Guid TopicId,
    bool IsInternal,
    IReadOnlyList<PartitionMetadata> Partitions) : IKafkaEncodable
{
    public static TopicMetadata Unknown(string topicName) =>
        new(
            ErrorCode: DescribeTopicPartitionsApi.ErrorUnknownTopicOrPartition,
            TopicName: topicName,
            TopicId: Guid.Empty,
            IsInternal: false,
            Partitions: []);

    public void Encode(List<byte> destination)
    {
        KafkaBinary.WriteInt16BigEndian(destination, ErrorCode);
        KafkaBinary.WriteCompactString(destination, TopicName);
        KafkaBinary.WriteUuid(destination, TopicId);
        destination.Add(IsInternal ? (byte)1 : (byte)0);
        KafkaBinary.WriteCompactArray(destination, Partitions);
        KafkaBinary.WriteInt32BigEndian(destination, 0);
        KafkaBinary.WriteTagBuffer(destination);
    }
}

record PartitionMetadata : IKafkaEncodable
{
    public void Encode(List<byte> destination)
    {
        throw new NotSupportedException("Partition metadata is not implemented yet.");
    }
}
