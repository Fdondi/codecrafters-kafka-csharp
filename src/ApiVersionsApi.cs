sealed class ApiVersionsApi : KafkaApiHandler<ApiVersionsRequest>
{
    public const short ApiKeyValue = 18;
    public const short MinVersionValue = 0;
    public const short MaxVersionValue = 4;
    public const short ErrorUnsupportedVersion = 35;

    public override short ApiKey => ApiKeyValue;

    protected override short MinVersion => MinVersionValue;

    protected override short MaxVersion => MaxVersionValue;

    protected override ApiVersionsRequest Parse(byte[] message, int bodyOffset) =>
        ApiVersionsRequest.Instance;

    protected override byte[] BuildResponse(RequestHeader header, ApiVersionsRequest request) =>
        BuildResponse(header.CorrelationId, header.RequestApiVersion, errorCode: 0);

    protected override byte[] BuildUnsupportedVersionResponse(RequestHeader header) =>
        BuildResponse(header.CorrelationId, header.RequestApiVersion, ErrorUnsupportedVersion);

    public static byte[] BuildResponse(int correlationId, short responseVersion, short errorCode)
    {
        List<byte> body = [];
        IReadOnlyList<ApiVersionEntry> apiKeys = [
                ApiVersionsApi.VersionEntry,
                DescribeTopicPartitionsApi.VersionEntry,
            ];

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

    public static ApiVersionEntry VersionEntry { get; } =
        new(ApiKey: ApiKeyValue, MinVersion: MinVersionValue, MaxVersion: MaxVersionValue);

    public static byte[] BuildUnsupportedVersionResponse(int correlationId) =>
        BuildResponse(correlationId, responseVersion: MaxVersionValue, ErrorUnsupportedVersion);
}

record ApiVersionsRequest
{
    public static ApiVersionsRequest Instance { get; } = new();
}
