class ProduceApi : KafkaApiHandler<ProduceRequest>
{
    public static readonly ApiVersionEntry ApiVersion = new(ApiKey: 0, MinVersion: 10, MaxVersion: 11);
    public const short ErrorCorruptMessage = 2;
    public const short ErrorUnknownTopicOrPartition = 3;

    public ProduceApi() : base(ApiVersion) {}

    protected override ProduceRequest Parse(RequestHeader header, byte[] message, int offset) =>
        ProduceApiWire.ParseRequest(message, ref offset, header.RequestApiVersion);

    protected override byte[] BuildResponse(RequestHeader header, ProduceRequest request) =>
        ProduceApiWire.WriteResponse(
            header.CorrelationId,
            header.RequestApiVersion,
            Handle(request));

    protected override byte[] BuildUnsupportedVersionResponse(RequestHeader header) =>
        ProduceApiWire.WriteResponse(
            header.CorrelationId,
            header.RequestApiVersion,
            new ProduceResponse([]));

    static ProduceResponse Handle(ProduceRequest request) =>
        new(request.Topics.Select(HandleTopic).ToArray());

    static ProduceTopicResponse HandleTopic(ProduceTopicRequest topicRequest)
    {
        bool topicExists = KafkaClusterMetadata.Instance.TryGetTopic(topicRequest.TopicName, out StoredTopic? topic)
            && topic is not null;

        ProducePartitionResponse[] partitions = topicRequest.Partitions
            .Select(partition => HandlePartition(topicRequest.TopicName, topic, topicExists, partition))
            .ToArray();

        return new ProduceTopicResponse(topicRequest.TopicName, partitions);
    }

    static ProducePartitionResponse HandlePartition(
        string topicName,
        StoredTopic? topic,
        bool topicExists,
        ProducePartitionRequest partitionRequest)
    {
        if (!topicExists || topic is null || !topic.HasPartition(partitionRequest.PartitionIndex))
            return ProducePartitionResponse.Error(partitionRequest.PartitionIndex, ErrorUnknownTopicOrPartition);

        if (!KafkaRecordBatch.TryValidate(partitionRequest.Records))
            return ProducePartitionResponse.Error(partitionRequest.PartitionIndex, ErrorCorruptMessage);

        long baseOffset = PartitionLogStore.Instance.AppendRecordBatch(
            topicName,
            partitionRequest.PartitionIndex,
            partitionRequest.Records);

        return ProducePartitionResponse.Success(partitionRequest.PartitionIndex, baseOffset);
    }
}

record ProduceRequest(IReadOnlyList<ProduceTopicRequest> Topics);

record ProduceResponse(IReadOnlyList<ProduceTopicResponse> Topics);
