sealed class ApiVersionsApi : KafkaApiHandler<ApiVersionsRequest>
{
    public static readonly ApiVersionEntry ApiVersion = new(ApiKey: 18, MinVersion: 0, MaxVersion: 4);
    public const short ErrorUnsupportedVersion = 35;

    public ApiVersionsApi() : base(ApiVersion) {}

    protected override ApiVersionsRequest Parse(RequestHeader header, byte[] message, int bodyOffset) =>
        ApiVersionsRequest.Instance;

    protected override byte[] BuildResponse(RequestHeader header, ApiVersionsRequest request) =>
        BuildResponse(header.CorrelationId, header.RequestApiVersion, errorCode: 0);

    protected override byte[] BuildUnsupportedVersionResponse(RequestHeader header) =>
        BuildResponse(header.CorrelationId, header.RequestApiVersion, ErrorUnsupportedVersion);

    public static byte[] BuildResponse(int correlationId, short responseVersion, short errorCode)
    {
        List<byte> body = [];
        IReadOnlyList<ApiVersionEntry> apiKeys = KafkaApiRegistry.ApiKeys;

        KafkaBinary.WriteInt16BigEndian(body, errorCode);

        if (responseVersion >= 3)
        {
            KafkaBinary.WriteUnsignedVarint(body, (uint)(apiKeys.Count + 1));
            foreach (ApiVersionEntry entry in apiKeys)
                entry.Encode(body, responseVersion);
        }
        else
        {
            KafkaBinary.WriteInt32BigEndian(body, apiKeys.Count);
            foreach (ApiVersionEntry entry in apiKeys)
                entry.Encode(body, responseVersion);
        }

        if (responseVersion >= 1)
            KafkaBinary.WriteInt32BigEndian(body, 0);

        if (responseVersion >= 3)
            KafkaBinary.WriteTagBuffer(body);

        return KafkaBinary.WrapResponse(correlationId, body, responseHeaderVersion: 0);
    }

    public static byte[] BuildUnsupportedVersionResponse(int correlationId) =>
        BuildResponse(correlationId, responseVersion: ApiVersion.MaxVersion, ErrorUnsupportedVersion);
}

record ApiVersionsRequest
{
    public static ApiVersionsRequest Instance { get; } = new();
}
