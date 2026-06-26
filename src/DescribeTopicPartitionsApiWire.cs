static class DescribeTopicPartitionsApiWire
{
    static readonly WireReadBlock<DescribeTopicPartitionsRequestBuilder> Topics =
        WireRead.Custom<DescribeTopicPartitionsRequestBuilder>(ReadTopics);

    static readonly WireReadBlock<DescribeTopicPartitionsRequestBuilder> ResponseLimit =
        WireRead.SkipInt32<DescribeTopicPartitionsRequestBuilder>();

    static readonly WireReadBlock<DescribeTopicPartitionsRequestBuilder> Cursor =
        WireRead.Custom<DescribeTopicPartitionsRequestBuilder>(ReadCursor);

    static readonly WireReadBlock<DescribeTopicPartitionsRequestBuilder> RequestTagBuffer =
        WireRead.TagBuffer<DescribeTopicPartitionsRequestBuilder>();

    static readonly WireWriteBlock<DescribeTopicPartitionsResponseWriteContext> ThrottleTimeMs =
        WireWrite.Int32<DescribeTopicPartitionsResponseWriteContext>((_, _) => 0);

    static readonly WireWriteBlock<DescribeTopicPartitionsResponseWriteContext> TopicsResponse =
        WireWrite.Custom<DescribeTopicPartitionsResponseWriteContext>(WriteTopics);

    static readonly WireWriteBlock<DescribeTopicPartitionsResponseWriteContext> NextCursor =
        WireWrite.Constant<DescribeTopicPartitionsResponseWriteContext>((dest, _, _) => KafkaBinary.WriteNullNextCursor(dest));

    static readonly WireWriteBlock<DescribeTopicPartitionsResponseWriteContext> ResponseTagBuffer =
        WireWrite.Constant<DescribeTopicPartitionsResponseWriteContext>((dest, _, _) => KafkaBinary.WriteTagBuffer(dest));

    // --- DescribeTopicPartitions request body (v0 only) ---

    static readonly WireSchema<DescribeTopicPartitionsRequestBuilder> DescribeTopicPartitionsRequestV0 = new(
    [
        Topics, ResponseLimit, Cursor, RequestTagBuffer,
    ]);

    // --- DescribeTopicPartitions response body (v0 only) ---

    static readonly WireWriteSchema<DescribeTopicPartitionsResponseWriteContext> DescribeTopicPartitionsResponseV0 = new(
    [
        ThrottleTimeMs, TopicsResponse, NextCursor, ResponseTagBuffer,
    ]);

    public static DescribeTopicPartitionsRequest ParseRequest(byte[] message, ref int offset, short apiVersion)
    {
        DescribeTopicPartitionsRequestBuilder builder = new();
        DescribeTopicPartitionsRequestSchema(apiVersion).Read(message, ref offset, new WireContext(apiVersion), builder);
        return builder.ToRequest();
    }

    public static byte[] WriteResponse(int correlationId, short apiVersion, IReadOnlyList<string> topicNames)
    {
        List<byte> body = [];
        DescribeTopicPartitionsResponseSchema(apiVersion).Write(
            body,
            new WireContext(apiVersion),
            new DescribeTopicPartitionsResponseWriteContext(topicNames));
        return KafkaBinary.WrapResponse(correlationId, body, responseHeaderVersion: 1);
    }

    static WireSchema<DescribeTopicPartitionsRequestBuilder> DescribeTopicPartitionsRequestSchema(short version) => version switch
    {
        0 => DescribeTopicPartitionsRequestV0,
        _ => throw new ArgumentOutOfRangeException(nameof(version), version, "Unsupported DescribeTopicPartitions request version."),
    };

    static WireWriteSchema<DescribeTopicPartitionsResponseWriteContext> DescribeTopicPartitionsResponseSchema(short version) => version switch
    {
        0 => DescribeTopicPartitionsResponseV0,
        _ => throw new ArgumentOutOfRangeException(nameof(version), version, "Unsupported DescribeTopicPartitions response version."),
    };

    static void ReadTopics(byte[] buffer, ref int offset, WireContext ctx, DescribeTopicPartitionsRequestBuilder builder)
    {
        int count = KafkaBinary.ReadCompactArrayLength(buffer, ref offset);
        for (int i = 0; i < count; i++)
        {
            builder.TopicNames.Add(KafkaBinary.ReadCompactString(buffer, ref offset));
            KafkaBinary.SkipTagBuffer(buffer, ref offset);
        }
    }

    static void ReadCursor(byte[] buffer, ref int offset, WireContext ctx, DescribeTopicPartitionsRequestBuilder builder) =>
        KafkaBinary.SkipNullableCursor(buffer, ref offset);

    static void WriteTopics(List<byte> destination, WireContext ctx, DescribeTopicPartitionsResponseWriteContext context)
    {
        IReadOnlyList<TopicMetadata> topics = context.TopicNames
            .Select(ResolveTopic)
            .OrderBy(topic => topic.TopicName, StringComparer.Ordinal)
            .ToArray();
        KafkaBinary.WriteCompactArray(destination, topics);
    }

    static TopicMetadata ResolveTopic(string topicName)
    {
        if (KafkaClusterMetadata.Instance.TryGetTopic(topicName, out StoredTopic? topic) && topic is not null)
            return TopicMetadata.FromStored(topic);

        return TopicMetadata.Unknown(topicName);
    }
}

sealed class DescribeTopicPartitionsRequestBuilder
{
    public List<string> TopicNames { get; } = [];

    public DescribeTopicPartitionsRequest ToRequest() => new(TopicNames);
}

record DescribeTopicPartitionsResponseWriteContext(IReadOnlyList<string> TopicNames);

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

    public static TopicMetadata FromStored(StoredTopic topic) =>
        new(
            ErrorCode: 0,
            TopicName: topic.Name,
            TopicId: topic.TopicId,
            IsInternal: false,
            Partitions: topic.Partitions
                .OrderBy(partition => partition.PartitionIndex)
                .Select(PartitionMetadata.FromStored)
                .ToArray());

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

record PartitionMetadata(
    short ErrorCode,
    int PartitionIndex,
    int LeaderId,
    int LeaderEpoch,
    IReadOnlyList<int> ReplicaNodes,
    IReadOnlyList<int> IsrNodes) : IKafkaEncodable
{
    public static PartitionMetadata FromStored(StoredPartition partition) =>
        new(
            ErrorCode: 0,
            PartitionIndex: partition.PartitionIndex,
            LeaderId: partition.LeaderId,
            LeaderEpoch: partition.LeaderEpoch,
            ReplicaNodes: partition.ReplicaNodes,
            IsrNodes: partition.IsrNodes);

    public void Encode(List<byte> destination)
    {
        KafkaBinary.WriteInt16BigEndian(destination, ErrorCode);
        KafkaBinary.WriteInt32BigEndian(destination, PartitionIndex);
        KafkaBinary.WriteInt32BigEndian(destination, LeaderId);
        KafkaBinary.WriteInt32BigEndian(destination, LeaderEpoch);
        KafkaBinary.WriteCompactInt32Array(destination, ReplicaNodes);
        KafkaBinary.WriteCompactInt32Array(destination, IsrNodes);
        KafkaBinary.WriteNullCompactInt32Array(destination);
        KafkaBinary.WriteNullCompactInt32Array(destination);
        KafkaBinary.WriteCompactInt32Array(destination, []);
        KafkaBinary.WriteTagBuffer(destination);
    }
}
