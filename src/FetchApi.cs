class FetchApi : KafkaApiHandler<FetchRequest>
{
    public static readonly ApiVersionEntry ApiVersion = new(ApiKey: 1, MinVersion: 0, MaxVersion: 16);

    public FetchApi() : base(ApiVersion) {}

    protected override FetchRequest Parse(byte[] message, int bodyOffset) =>
        new FetchRequest();

    protected override byte[] BuildResponse(RequestHeader header, FetchRequest request) =>
        BuildResponse(header.CorrelationId, errorCode: 0, sessionId: request.SessionId, responses: []);

    protected override byte[] BuildUnsupportedVersionResponse(RequestHeader header) =>
        BuildResponse(header.CorrelationId, errorCode: ApiVersionsApi.ErrorUnsupportedVersion, sessionId: 0, responses: []);

    public static byte[] BuildResponse(int correlationId, short errorCode, int sessionId, IReadOnlyList<FetchableTopicResponse> responses)
    {
        List<byte> body = [];
        KafkaBinary.WriteInt32BigEndian(body, 0);
        KafkaBinary.WriteInt16BigEndian(body, errorCode);
        KafkaBinary.WriteInt32BigEndian(body, sessionId);
        KafkaBinary.WriteCompactArray(body, responses);
        KafkaBinary.WriteTagBuffer(body);

        return KafkaBinary.WrapResponse(correlationId, body, responseHeaderVersion: 1);
    }
}

record FetchRequest(int SessionId = 0);

record FetchableTopicResponse(Guid TopicId, IReadOnlyList<FetchPartitionData> Partitions) : IKafkaEncodable
{
    public void Encode(List<byte> destination)
    {
        KafkaBinary.WriteUuid(destination, TopicId);
        KafkaBinary.WriteCompactArray(destination, Partitions);
        KafkaBinary.WriteTagBuffer(destination);
    }
}

record FetchPartitionData(
    int PartitionIndex,
    short ErrorCode,
    long HighWatermark,
    long LastStableOffset,
    long LogStartOffset,
    IReadOnlyList<FetchAbortedTransaction> AbortedTransactions,
    int PreferredReadReplica,
    byte[] Records) : IKafkaEncodable
{
    public void Encode(List<byte> destination)
    {
        KafkaBinary.WriteInt32BigEndian(destination, PartitionIndex);
        KafkaBinary.WriteInt16BigEndian(destination, ErrorCode);
        KafkaBinary.WriteInt64BigEndian(destination, HighWatermark);
        KafkaBinary.WriteInt64BigEndian(destination, LastStableOffset);
        KafkaBinary.WriteInt64BigEndian(destination, LogStartOffset);
        KafkaBinary.WriteCompactArray(destination, AbortedTransactions);
        KafkaBinary.WriteInt32BigEndian(destination, PreferredReadReplica);
        KafkaBinary.WriteCompactBytes(destination, Records);
        KafkaBinary.WriteTagBuffer(destination);
    }
}

record FetchAbortedTransaction(long ProducerId, long FirstOffset) : IKafkaEncodable
{
    public void Encode(List<byte> destination)
    {
        KafkaBinary.WriteInt64BigEndian(destination, ProducerId);
        KafkaBinary.WriteInt64BigEndian(destination, FirstOffset);
        KafkaBinary.WriteTagBuffer(destination);
    }
}