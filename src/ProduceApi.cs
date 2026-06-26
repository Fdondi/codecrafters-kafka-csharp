class ProduceApi : KafkaApiHandler<ProduceRequest>
{
    public static readonly ApiVersionEntry ApiVersion = new(ApiKey: 0, MinVersion: 10, MaxVersion: 11);

    public ProduceApi() : base(ApiVersion) {}

    protected override ProduceRequest Parse(RequestHeader header, byte[] message, int bodyOffset) =>
        throw new NotImplementedException();    

    protected override byte[] BuildResponse(RequestHeader header, ProduceRequest request) =>
        throw new NotImplementedException();

    protected override byte[] BuildUnsupportedVersionResponse(RequestHeader header) =>
        throw new NotImplementedException();
}

record ProduceRequest;