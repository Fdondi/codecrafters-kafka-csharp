class FetchApi : KafkaApiHandler<FetchRequest>
{
    public static readonly ApiVersionEntry ApiVersion = new(ApiKey: 1, MinVersion: 0, MaxVersion: 16);
    public const short ErrorUnknownTopicId = 100;

    public FetchApi() : base(ApiVersion) {}

    protected override FetchRequest Parse(RequestHeader header, byte[] message, int bodyOffset)
    {
        int offset = bodyOffset;
        return FetchApiWire.ParseRequest(message, ref offset, header.RequestApiVersion);
    }

    protected override byte[] BuildResponse(RequestHeader header, FetchRequest request) =>
        FetchApiWire.WriteResponse(
            header.CorrelationId,
            header.RequestApiVersion,
            Handle(request));

    protected override byte[] BuildUnsupportedVersionResponse(RequestHeader header) =>
        FetchApiWire.WriteResponse(
            header.CorrelationId,
            header.RequestApiVersion,
            new FetchResponse(
                ErrorCode: ApiVersionsApi.ErrorUnsupportedVersion,
                SessionId: 0,
                Topics: []));

    static FetchResponse Handle(FetchRequest request) =>
        new(
            ErrorCode: 0,
            SessionId: request.SessionId,
            Topics: request.Topics.Select(topic => HandleTopic(topic, request.ApiVersion)).ToArray());

    static FetchTopicResult HandleTopic(FetchableTopicRequest topic, short apiVersion)
    {
        if (!TryResolveTopic(topic, apiVersion, out StoredTopic? storedTopic) || storedTopic is null)
            return FetchTopicResult.Unknown(topic, apiVersion);

        FetchPartitionResult[] partitions = topic.Partitions
            .Select(partition => HandlePartition(storedTopic, partition))
            .ToArray();

        return new FetchTopicResult(topic.TopicId, topic.TopicName, partitions);
    }

    static FetchPartitionResult HandlePartition(StoredTopic topic, FetchPartitionRequest partition) =>
        new(
            partition.PartitionIndex,
            ErrorCode: 0,
            PartitionLogStore.Instance.ReadLog(
                topic.Name,
                partition.PartitionIndex,
                partition.FetchOffset,
                partition.PartitionMaxBytes));

    static bool TryResolveTopic(FetchableTopicRequest topic, short apiVersion, out StoredTopic? storedTopic)
    {
        if (apiVersion >= 13)
            return KafkaClusterMetadata.Instance.TryGetTopicById(topic.TopicId, out storedTopic);

        return KafkaClusterMetadata.Instance.TryGetTopic(topic.TopicName, out storedTopic);
    }
}

record FetchRequest(
    short ApiVersion,
    int MaxWaitMs,
    int MinBytes,
    int MaxBytes,
    byte IsolationLevel,
    int SessionId,
    int SessionEpoch,
    IReadOnlyList<FetchableTopicRequest> Topics,
    IReadOnlyList<FetchForgottenTopicData> ForgottenTopics,
    string RackId);

record FetchableTopicRequest(Guid TopicId, string TopicName, IReadOnlyList<FetchPartitionRequest> Partitions);

record FetchPartitionRequest(
    int PartitionIndex,
    int CurrentLeaderEpoch,
    long FetchOffset,
    int LastFetchedEpoch,
    long LogStartOffset,
    int PartitionMaxBytes);

record FetchForgottenTopicData(Guid TopicId, string TopicName, IReadOnlyList<int> Partitions);

record FetchResponse(short ErrorCode, int SessionId, IReadOnlyList<FetchTopicResult> Topics);

record FetchTopicResult(Guid TopicId, string TopicName, IReadOnlyList<FetchPartitionResult> Partitions)
{
    public static FetchTopicResult Unknown(FetchableTopicRequest topic, short apiVersion)
    {
        short errorCode = apiVersion >= 13
            ? FetchApi.ErrorUnknownTopicId
            : DescribeTopicPartitionsApi.ErrorUnknownTopicOrPartition;

        if (apiVersion >= 13)
            return new FetchTopicResult(topic.TopicId, topic.TopicName, [new FetchPartitionResult(0, errorCode, [])]);

        IEnumerable<FetchPartitionRequest> partitions = topic.Partitions.Count > 0
            ? topic.Partitions
            : [new FetchPartitionRequest(0, -1, 0, -1, -1, 0)];

        return new FetchTopicResult(
            topic.TopicId,
            topic.TopicName,
            partitions.Select(partition => new FetchPartitionResult(partition.PartitionIndex, errorCode, [])).ToArray());
    }
}

record FetchPartitionResult(int PartitionIndex, short ErrorCode, byte[] Records);
