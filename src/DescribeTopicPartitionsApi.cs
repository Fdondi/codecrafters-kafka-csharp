sealed class DescribeTopicPartitionsApi : KafkaApiHandler<DescribeTopicPartitionsRequest>
{
    public static readonly ApiVersionEntry ApiVersion = new(ApiKey: 75, MinVersion: 0, MaxVersion: 0);
    public const short ErrorUnknownTopicOrPartition = 3;

    public DescribeTopicPartitionsApi() : base(ApiVersion) {}

    protected override DescribeTopicPartitionsRequest Parse(RequestHeader header, byte[] message, int bodyOffset)
    {
        int offset = bodyOffset;
        return DescribeTopicPartitionsApiWire.ParseRequest(message, ref offset, header.RequestApiVersion);
    }

    protected override byte[] BuildResponse(RequestHeader header, DescribeTopicPartitionsRequest request) =>
        DescribeTopicPartitionsApiWire.WriteResponse(
            header.CorrelationId,
            header.RequestApiVersion,
            request.TopicNames);

    protected override byte[] BuildUnsupportedVersionResponse(RequestHeader header) =>
        DescribeTopicPartitionsApiWire.WriteResponse(
            header.CorrelationId,
            header.RequestApiVersion,
            topicNames: []);
}

record DescribeTopicPartitionsRequest(IReadOnlyList<string> TopicNames);
