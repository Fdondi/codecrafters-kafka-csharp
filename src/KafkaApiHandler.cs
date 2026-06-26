interface IKafkaApiHandler
{
    short ApiKey { get; }

    byte[] Handle(RequestHeader header, byte[] message, int bodyOffset);
}

abstract class KafkaApiHandler<TRequest> : IKafkaApiHandler
{
    public abstract short ApiKey { get; }

    protected abstract short MinVersion { get; }

    protected abstract short MaxVersion { get; }

    public byte[] Handle(RequestHeader header, byte[] message, int bodyOffset)
    {
        if (!IsVersionSupported(header.RequestApiVersion))
            return BuildUnsupportedVersionResponse(header);

        return BuildResponse(header, Parse(message, bodyOffset));
    }

    protected bool IsVersionSupported(short version) =>
        version >= MinVersion && version <= MaxVersion;

    protected abstract TRequest Parse(byte[] message, int bodyOffset);

    protected abstract byte[] BuildResponse(RequestHeader header, TRequest request);

    protected abstract byte[] BuildUnsupportedVersionResponse(RequestHeader header);
}

static class KafkaApiRegistry
{
    static readonly Dictionary<short, IKafkaApiHandler> Handlers = new()
    {
        [ApiVersionsApi.ApiKeyValue] = new ApiVersionsApi(),
        [DescribeTopicPartitionsApi.ApiKeyValue] = new DescribeTopicPartitionsApi(),
    };

    public static byte[] Handle(RequestHeader header, byte[] message, int bodyOffset) =>
        Handlers.TryGetValue(header.RequestApiKey, out IKafkaApiHandler? handler)
            ? handler.Handle(header, message, bodyOffset)
            : ApiVersionsApi.BuildUnsupportedVersionResponse(header.CorrelationId);
}
