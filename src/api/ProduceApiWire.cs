static class ProduceApiWire
{
    static readonly WireReadBlock<ProduceRequestBuilder> TransactionalId =
        WireRead.Custom<ProduceRequestBuilder>(ReadTransactionalId);

    static readonly WireReadBlock<ProduceRequestBuilder> Acks =
        WireRead.Custom<ProduceRequestBuilder>(SkipAcks);

    static readonly WireReadBlock<ProduceRequestBuilder> TimeoutMs =
        WireRead.SkipInt32<ProduceRequestBuilder>();

    static readonly WireReadBlock<ProduceRequestBuilder> Topics =
        WireRead.Custom<ProduceRequestBuilder>(ReadTopics);

    static readonly WireReadBlock<ProduceRequestBuilder> RequestTagBuffer =
        WireRead.TagBuffer<ProduceRequestBuilder>();

    static readonly WireWriteBlock<ProduceResponse> TopicResponses =
        WireWrite.Custom<ProduceResponse>(WriteTopics);

    static readonly WireWriteBlock<ProduceResponse> ThrottleTimeMs =
        WireWrite.Int32<ProduceResponse>((_, _) => 0);

    static readonly WireWriteBlock<ProduceResponse> ResponseTagBuffer =
        WireWrite.Constant<ProduceResponse>((dest, _, _) => KafkaBinary.WriteTagBuffer(dest));

    static readonly WireSchema<ProduceRequestBuilder> ProduceRequestV10 = new(
    [
        TransactionalId, Acks, TimeoutMs, Topics, RequestTagBuffer,
    ]);

    static readonly WireWriteSchema<ProduceResponse> ProduceResponseV10 = new(
    [
        TopicResponses, ThrottleTimeMs, ResponseTagBuffer,
    ]);

    static readonly WireSchema<ProduceRequestBuilder> ProduceRequestV11 = ProduceRequestV10;
    static readonly WireWriteSchema<ProduceResponse> ProduceResponseV11 = ProduceResponseV10;

    public static ProduceRequest ParseRequest(byte[] message, ref int offset, short apiVersion)
    {
        ProduceRequestBuilder builder = new();
        ProduceRequestSchema(apiVersion).Read(message, ref offset, new WireContext(apiVersion), builder);
        return builder.ToRequest();
    }

    public static byte[] WriteResponse(int correlationId, short apiVersion, ProduceResponse response)
    {
        List<byte> body = [];
        ProduceResponseSchema(apiVersion).Write(body, new WireContext(apiVersion), response);
        return KafkaBinary.WrapResponse(correlationId, body, responseHeaderVersion: 1);
    }

    static WireSchema<ProduceRequestBuilder> ProduceRequestSchema(short version) => version switch
    {
        10 => ProduceRequestV10,
        11 => ProduceRequestV11,
        _ => throw new ArgumentOutOfRangeException(nameof(version), version, "Unsupported Produce request version."),
    };

    static WireWriteSchema<ProduceResponse> ProduceResponseSchema(short version) => version switch
    {
        10 => ProduceResponseV10,
        11 => ProduceResponseV11,
        _ => throw new ArgumentOutOfRangeException(nameof(version), version, "Unsupported Produce response version."),
    };

    static void ReadTransactionalId(byte[] buffer, ref int offset, WireContext ctx, ProduceRequestBuilder builder) =>
        KafkaBinary.SkipCompactNullableString(buffer, ref offset);

    static void SkipAcks(byte[] buffer, ref int offset, WireContext ctx, ProduceRequestBuilder builder) =>
        KafkaBinary.Skip(buffer, ref offset, 2);

    static void ReadTopics(byte[] buffer, ref int offset, WireContext ctx, ProduceRequestBuilder builder)
    {
        int topicCount = KafkaBinary.ReadCompactArrayLength(buffer, ref offset);
        for (int topicIndex = 0; topicIndex < topicCount; topicIndex++)
        {
            string topicName = KafkaBinary.ReadCompactString(buffer, ref offset);
            List<ProducePartitionRequest> partitions = [];

            int partitionCount = KafkaBinary.ReadCompactArrayLength(buffer, ref offset);
            for (int partitionIndex = 0; partitionIndex < partitionCount; partitionIndex++)
            {
                int index = KafkaBinary.ReadInt32BigEndian(buffer, ref offset);
                byte[] records = KafkaBinary.ReadCompactBytes(buffer, ref offset);
                KafkaBinary.SkipTagBuffer(buffer, ref offset);
                partitions.Add(new ProducePartitionRequest(index, records));
            }

            KafkaBinary.SkipTagBuffer(buffer, ref offset);
            builder.Topics.Add(new ProduceTopicRequest(topicName, partitions));
        }
    }

    static void WriteTopics(List<byte> destination, WireContext ctx, ProduceResponse response) =>
        KafkaBinary.WriteCompactArray(destination, response.Topics);
}

sealed class ProduceRequestBuilder
{
    public List<ProduceTopicRequest> Topics { get; } = [];

    public ProduceRequest ToRequest() => new(Topics);
}

record ProduceTopicRequest(string TopicName, IReadOnlyList<ProducePartitionRequest> Partitions);

record ProducePartitionRequest(int PartitionIndex, byte[] Records);

record ProduceTopicResponse(string TopicName, IReadOnlyList<ProducePartitionResponse> Partitions) : IKafkaEncodable
{
    public void Encode(List<byte> destination)
    {
        KafkaBinary.WriteCompactString(destination, TopicName);
        KafkaBinary.WriteCompactArray(destination, Partitions);
        KafkaBinary.WriteTagBuffer(destination);
    }
}

record ProducePartitionResponse(
    int PartitionIndex,
    short ErrorCode,
    long BaseOffset,
    long LogAppendTimeMs,
    long LogStartOffset) : IKafkaEncodable
{
    public static ProducePartitionResponse Success(int partitionIndex, long baseOffset = 0) =>
        new(partitionIndex, ErrorCode: 0, BaseOffset: baseOffset, LogAppendTimeMs: -1, LogStartOffset: 0);

    public static ProducePartitionResponse Error(int partitionIndex, short errorCode) =>
        new(partitionIndex, errorCode, BaseOffset: -1, LogAppendTimeMs: -1, LogStartOffset: -1);

    public void Encode(List<byte> destination)
    {
        KafkaBinary.WriteInt32BigEndian(destination, PartitionIndex);
        KafkaBinary.WriteInt16BigEndian(destination, ErrorCode);
        KafkaBinary.WriteInt64BigEndian(destination, BaseOffset);
        KafkaBinary.WriteInt64BigEndian(destination, LogAppendTimeMs);
        KafkaBinary.WriteInt64BigEndian(destination, LogStartOffset);
        KafkaBinary.WriteUnsignedVarint(destination, 1);
        KafkaBinary.WriteUnsignedVarint(destination, 0);
        KafkaBinary.WriteTagBuffer(destination);
    }
}
