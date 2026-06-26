class FetchApi : KafkaApiHandler<FetchRequest>
{
    public static readonly ApiVersionEntry ApiVersion = new(ApiKey: 1, MinVersion: 0, MaxVersion: 16);
    public const short ErrorUnknownTopicId = 100;
    public const string LogDirectory = "/tmp/kraft-combined-logs";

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
            new FetchResponseWriteContext(
                ErrorCode: 0,
                SessionId: request.SessionId,
                Topics: request.Topics));

    protected override byte[] BuildUnsupportedVersionResponse(RequestHeader header) =>
        FetchApiWire.WriteResponse(
            header.CorrelationId,
            header.RequestApiVersion,
            new FetchResponseWriteContext(
                ErrorCode: ApiVersionsApi.ErrorUnsupportedVersion,
                SessionId: 0,
                Topics: []));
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
