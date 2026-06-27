sealed class ApiVersionsApi : KafkaApiHandler<ApiVersionsRequest>
{
    public static readonly ApiVersionEntry ApiVersion = new(ApiKey: 18, MinVersion: 0, MaxVersion: 4);
    public const short ErrorUnsupportedVersion = 35;

    public ApiVersionsApi() : base(ApiVersion) {}

    protected override ApiVersionsRequest Parse(RequestHeader header, byte[] message, int bodyOffset) =>
        ApiVersionsRequest.Instance;

    protected override byte[] BuildResponse(RequestHeader header, ApiVersionsRequest request) =>
        ApiVersionsApiWire.WriteResponse(header.CorrelationId, header.RequestApiVersion, errorCode: 0);

    protected override byte[] BuildUnsupportedVersionResponse(RequestHeader header) =>
        ApiVersionsApiWire.WriteResponse(header.CorrelationId, header.RequestApiVersion, ErrorUnsupportedVersion);

    public static byte[] BuildUnsupportedVersionResponse(int correlationId) =>
        ApiVersionsApiWire.WriteResponse(correlationId, ApiVersion.MaxVersion, ErrorUnsupportedVersion);
}

record ApiVersionsRequest
{
    public static ApiVersionsRequest Instance { get; } = new();
}
