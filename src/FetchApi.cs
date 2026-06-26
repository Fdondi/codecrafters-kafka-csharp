class FetchApi : KafkaApiHandler<FetchRequest>
{
    public static readonly ApiVersionEntry ApiVersion = new(ApiKey: 1, MinVersion: 0, MaxVersion: 16);

    public FetchApi() : base(ApiVersion) {}

    protected override FetchRequest Parse(byte[] message, int bodyOffset) =>
        new FetchRequest();

    protected override byte[] BuildResponse(RequestHeader header, FetchRequest _) =>
        BuildResponse(header.CorrelationId);

    protected override byte[] BuildUnsupportedVersionResponse(RequestHeader header) =>
        BuildResponse(header.CorrelationId);

    public static byte[] BuildResponse(int correlationId)
    {
        List<byte> body = [];
        KafkaBinary.WriteInt32BigEndian(body, 0);
        KafkaBinary.WriteNullNextCursor(body);
        KafkaBinary.WriteTagBuffer(body);

        return KafkaBinary.WrapResponse(correlationId, body, responseHeaderVersion: 1);
    }
}

record FetchRequest;