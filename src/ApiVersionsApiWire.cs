static class ApiVersionsApiWire
{
    static readonly WireWriteBlock<ApiVersionsResponseWriteContext> ErrorCode =
        WireWrite.Int16<ApiVersionsResponseWriteContext>((ctx, _) => ctx.ErrorCode);

    static readonly WireWriteBlock<ApiVersionsResponseWriteContext> ApiKeysLegacy =
        WireWrite.Custom<ApiVersionsResponseWriteContext>(WriteApiKeysLegacy);

    static readonly WireWriteBlock<ApiVersionsResponseWriteContext> ApiKeysCompact =
        WireWrite.Custom<ApiVersionsResponseWriteContext>(WriteApiKeysCompact);

    static readonly WireWriteBlock<ApiVersionsResponseWriteContext> ThrottleTimeMs =
        WireWrite.Int32<ApiVersionsResponseWriteContext>((_, _) => 0);

    static readonly WireWriteBlock<ApiVersionsResponseWriteContext> ResponseTagBuffer =
        WireWrite.Constant<ApiVersionsResponseWriteContext>((dest, _, _) => KafkaBinary.WriteTagBuffer(dest));

    // --- ApiVersions response body ---

    static readonly WireWriteSchema<ApiVersionsResponseWriteContext> ApiVersionsResponseV0 = new(
    [
        ErrorCode, ApiKeysLegacy,
    ]);

    static readonly WireWriteSchema<ApiVersionsResponseWriteContext> ApiVersionsResponseV1 = new(
    [
        ErrorCode, ApiKeysLegacy,
        ThrottleTimeMs, // added in v1
    ]);

    static readonly WireWriteSchema<ApiVersionsResponseWriteContext> ApiVersionsResponseV2 = ApiVersionsResponseV1; // unchanged from v1

    static readonly WireWriteSchema<ApiVersionsResponseWriteContext> ApiVersionsResponseV3 = new(
    [
        ErrorCode,
        ApiKeysCompact, // compact array in v3
        ThrottleTimeMs, ResponseTagBuffer, // tag buffer added in v3
    ]);

    static readonly WireWriteSchema<ApiVersionsResponseWriteContext> ApiVersionsResponseV4 = ApiVersionsResponseV3; // unchanged from v3

    public static byte[] WriteResponse(int correlationId, short responseVersion, short errorCode)
    {
        List<byte> body = [];
        ApiVersionsResponseSchema(responseVersion).Write(
            body,
            new WireContext(responseVersion),
            new ApiVersionsResponseWriteContext(errorCode));
        return KafkaBinary.WrapResponse(correlationId, body, responseHeaderVersion: 0);
    }

    static WireWriteSchema<ApiVersionsResponseWriteContext> ApiVersionsResponseSchema(short version) => version switch
    {
        0 => ApiVersionsResponseV0,
        1 => ApiVersionsResponseV1,
        2 => ApiVersionsResponseV2,
        3 => ApiVersionsResponseV3,
        4 => ApiVersionsResponseV4,
        _ => throw new ArgumentOutOfRangeException(nameof(version), version, "Unsupported ApiVersions response version."),
    };

    static void WriteApiKeysLegacy(List<byte> destination, WireContext ctx, ApiVersionsResponseWriteContext context)
    {
        IReadOnlyList<ApiVersionEntry> apiKeys = KafkaApiRegistry.ApiKeys;
        KafkaBinary.WriteInt32BigEndian(destination, apiKeys.Count);
        foreach (ApiVersionEntry entry in apiKeys)
            entry.Encode(destination, ctx.ApiVersion);
    }

    static void WriteApiKeysCompact(List<byte> destination, WireContext ctx, ApiVersionsResponseWriteContext context)
    {
        IReadOnlyList<ApiVersionEntry> apiKeys = KafkaApiRegistry.ApiKeys;
        KafkaBinary.WriteUnsignedVarint(destination, (uint)(apiKeys.Count + 1));
        foreach (ApiVersionEntry entry in apiKeys)
            entry.Encode(destination, ctx.ApiVersion);
    }
}

record ApiVersionsResponseWriteContext(short ErrorCode);
