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

    static readonly WireWriteBlock<ProduceResponseWriteContext> TopicResponses =
        WireWrite.Custom<ProduceResponseWriteContext>(WriteTopics);

    static readonly WireWriteBlock<ProduceResponseWriteContext> ThrottleTimeMs =
        WireWrite.Int32<ProduceResponseWriteContext>((_, _) => 0);

    static readonly WireWriteBlock<ProduceResponseWriteContext> ResponseTagBuffer =
        WireWrite.Constant<ProduceResponseWriteContext>((dest, _, _) => KafkaBinary.WriteTagBuffer(dest));

    static readonly WireSchema<ProduceRequestBuilder> ProduceRequestV10 = new(
    [
        TransactionalId, Acks, TimeoutMs, Topics, RequestTagBuffer,
    ]);

    static readonly WireWriteSchema<ProduceResponseWriteContext> ProduceResponseV10 = new(
    [
        TopicResponses, ThrottleTimeMs, ResponseTagBuffer,
    ]);

    static readonly WireSchema<ProduceRequestBuilder> ProduceRequestV11 = ProduceRequestV10;
    static readonly WireWriteSchema<ProduceResponseWriteContext> ProduceResponseV11 = ProduceResponseV10;

    public static ProduceRequest ParseRequest(byte[] message, ref int offset, short apiVersion)
    {
        ProduceRequestBuilder builder = new();
        ProduceRequestSchema(apiVersion).Read(message, ref offset, new WireContext(apiVersion), builder);
        return builder.ToRequest();
    }

    public static byte[] WriteResponse(int correlationId, short apiVersion, ProduceRequest request)
    {
        List<byte> body = [];
        ProduceResponseSchema(apiVersion).Write(
            body,
            new WireContext(apiVersion),
            new ProduceResponseWriteContext(request));
        return KafkaBinary.WrapResponse(correlationId, body, responseHeaderVersion: 1);
    }

    static WireSchema<ProduceRequestBuilder> ProduceRequestSchema(short version) => version switch
    {
        10 => ProduceRequestV10,
        11 => ProduceRequestV11,
        _ => throw new ArgumentOutOfRangeException(nameof(version), version, "Unsupported Produce request version."),
    };

    static WireWriteSchema<ProduceResponseWriteContext> ProduceResponseSchema(short version) => version switch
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

    static void WriteTopics(List<byte> destination, WireContext ctx, ProduceResponseWriteContext context) =>
        KafkaBinary.WriteCompactArray(destination, context.Topics);
}

sealed class ProduceRequestBuilder
{
    public List<ProduceTopicRequest> Topics { get; } = [];

    public ProduceRequest ToRequest() => new(Topics);
}

record ProduceResponseWriteContext(ProduceRequest Request)
{
    public IReadOnlyList<ProduceTopicResponse> Topics =>
        Request.Topics.Select(ResolveTopic).ToArray();

    static ProduceTopicResponse ResolveTopic(ProduceTopicRequest topicRequest)
    {
        bool topicExists = KafkaClusterMetadata.Instance.TryGetTopic(topicRequest.TopicName, out StoredTopic? topic)
            && topic is not null;

        ProducePartitionResponse[] partitions = topicRequest.Partitions
            .Select(partitionRequest => ResolvePartition(topicRequest.TopicName, topic, topicExists, partitionRequest))
            .ToArray();

        return new ProduceTopicResponse(topicRequest.TopicName, partitions);
    }

    static ProducePartitionResponse ResolvePartition(
        string topicName,
        StoredTopic? topic,
        bool topicExists,
        ProducePartitionRequest partitionRequest)
    {
        if (!topicExists || topic is null || !topic.HasPartition(partitionRequest.PartitionIndex))
            return ProducePartitionResponse.Error(partitionRequest.PartitionIndex, ProduceApi.ErrorUnknownTopicOrPartition);

        if (partitionRequest.Records.Length > 0 && !KafkaRecordBatch.TryValidate(partitionRequest.Records))
            return ProducePartitionResponse.Error(partitionRequest.PartitionIndex, ProduceApi.ErrorCorruptMessage);

        long baseOffset = PartitionLogStore.Instance.AppendRecordBatch(
            topicName,
            partitionRequest.PartitionIndex,
            partitionRequest.Records);

        return ProducePartitionResponse.Success(partitionRequest.PartitionIndex, baseOffset);
    }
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
