class ProduceApi : KafkaApiHandler<ProduceRequest>
{
    public static readonly ApiVersionEntry ApiVersion = new(ApiKey: 0, MinVersion: 10, MaxVersion: 11);
    public const short ErrorUnknownTopicOrPartition = 3;

    public ProduceApi() : base(ApiVersion) {}

    protected override ProduceRequest Parse(RequestHeader header, byte[] message, int bodyOffset)
    {
        int offset = bodyOffset;
        return ProduceApiWire.ParseRequest(message, ref offset, header.RequestApiVersion);
    }

    protected override byte[] BuildResponse(RequestHeader header, ProduceRequest request) =>
        ProduceApiWire.WriteResponse(
            header.CorrelationId,
            header.RequestApiVersion,
            request,
            ErrorUnknownTopicOrPartition);

    protected override byte[] BuildUnsupportedVersionResponse(RequestHeader header) =>
        ProduceApiWire.WriteResponse(
            header.CorrelationId,
            header.RequestApiVersion,
            new ProduceRequest([]),
            ErrorUnknownTopicOrPartition);
}

record ProduceRequest(IReadOnlyList<ProduceTopicRequest> Topics);
