interface IKafkaApiHandler
{
    ApiVersionEntry Version { get; }

    byte[] Handle(RequestHeader header, byte[] message, int bodyOffset);
}

abstract class KafkaApiHandler<TRequest> : IKafkaApiHandler
{
    protected KafkaApiHandler(ApiVersionEntry version) => Version = version;

    public ApiVersionEntry Version { get; }

    public byte[] Handle(RequestHeader header, byte[] message, int bodyOffset)
    {
        if (!IsVersionSupported(header.RequestApiVersion))
            return BuildUnsupportedVersionResponse(header);

        return BuildResponse(header, Parse(header, message, bodyOffset));
    }

    protected bool IsVersionSupported(short version) =>
        version >= Version.MinVersion && version <= Version.MaxVersion;

    protected abstract TRequest Parse(RequestHeader header, byte[] message, int bodyOffset);

    protected abstract byte[] BuildResponse(RequestHeader header, TRequest request);

    protected abstract byte[] BuildUnsupportedVersionResponse(RequestHeader header);
}

static class KafkaApiRegistry
{
    static readonly Dictionary<short, IKafkaApiHandler> Handlers = new()
    {
        [ApiVersionsApi.ApiVersion.ApiKey] = new ApiVersionsApi(),
        [DescribeTopicPartitionsApi.ApiVersion.ApiKey] = new DescribeTopicPartitionsApi(),
        [FetchApi.ApiVersion.ApiKey] = new FetchApi(),
        [ProduceApi.ApiVersion.ApiKey] = new ProduceApi(),
    };

    public static IReadOnlyList<ApiVersionEntry> ApiKeys => Handlers.Values
        .Select(handler => handler.Version)
        .ToList();

    public static byte[] Handle(RequestHeader header, byte[] message, int bodyOffset) =>
        Handlers.TryGetValue(header.RequestApiKey, out IKafkaApiHandler? handler)
            ? handler.Handle(header, message, bodyOffset)
            : ApiVersionsApi.BuildUnsupportedVersionResponse(header.CorrelationId);
}
