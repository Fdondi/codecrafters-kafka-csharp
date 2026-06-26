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

        _ = KafkaBinary.ReadInt32BigEndian(message, ref offset);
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
        IReadOnlyList<TopicMetadata> topics = topicNames
            .Select(ResolveTopic)
            .OrderBy(topic => topic.TopicName, StringComparer.Ordinal)
            .ToArray();
        KafkaBinary.WriteInt32BigEndian(body, 0);
        KafkaBinary.WriteCompactArray(body, topics);
        KafkaBinary.WriteNullNextCursor(body);
        KafkaBinary.WriteTagBuffer(body);

        return KafkaBinary.WrapResponse(correlationId, body, responseHeaderVersion: 1);
    }

    static TopicMetadata ResolveTopic(string topicName)
    {
        if (KafkaClusterMetadata.Instance.TryGetTopic(topicName, out StoredTopic? topic) && topic is not null)
            return TopicMetadata.FromStored(topic);

        return TopicMetadata.Unknown(topicName);
    }

    public static ApiVersionEntry VersionEntry { get; } =
        new(ApiKey: ApiKeyValue, MinVersion: MinVersionValue, MaxVersion: MaxVersionValue);
}

record DescribeTopicPartitionsRequest(IReadOnlyList<string> TopicNames);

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
