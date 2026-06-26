static class FetchApiWire
{

    static readonly WireReadBlock<FetchRequestBuilder> ReplicaId = WireRead.SkipInt32<FetchRequestBuilder>();
    static readonly WireReadBlock<FetchRequestBuilder> MaxWaitMs = WireRead.Int32<FetchRequestBuilder>((b, v) => b.MaxWaitMs = v);
    static readonly WireReadBlock<FetchRequestBuilder> MinBytes = WireRead.Int32<FetchRequestBuilder>((b, v) => b.MinBytes = v);
    static readonly WireReadBlock<FetchRequestBuilder> MaxBytes = WireRead.Int32<FetchRequestBuilder>((b, v) => b.MaxBytes = v);
    static readonly WireReadBlock<FetchRequestBuilder> IsolationLevel = WireRead.Int8<FetchRequestBuilder>((b, v) => b.IsolationLevel = v);
    static readonly WireReadBlock<FetchRequestBuilder> SessionId = WireRead.Int32<FetchRequestBuilder>((b, v) => b.SessionId = v);
    static readonly WireReadBlock<FetchRequestBuilder> SessionEpoch = WireRead.Int32<FetchRequestBuilder>((b, v) => b.SessionEpoch = v);
    static readonly WireReadBlock<FetchRequestBuilder> Topics = WireRead.Custom<FetchRequestBuilder>(ReadTopics);
    static readonly WireReadBlock<FetchRequestBuilder> ForgottenTopics = WireRead.Custom<FetchRequestBuilder>(ReadForgottenTopics);
    static readonly WireReadBlock<FetchRequestBuilder> RackId = WireRead.String<FetchRequestBuilder>((b, v) => b.RackId = v);
    static readonly WireReadBlock<FetchRequestBuilder> RequestTagBuffer = WireRead.TagBuffer<FetchRequestBuilder>();

    static readonly WireReadBlock<FetchPartitionBuilder> PartitionIndex =
        WireRead.Int32<FetchPartitionBuilder>((b, v) => b.PartitionIndex = v);
    static readonly WireReadBlock<FetchPartitionBuilder> CurrentLeaderEpoch =
        WireRead.Int32<FetchPartitionBuilder>((b, v) => b.CurrentLeaderEpoch = v);
    static readonly WireReadBlock<FetchPartitionBuilder> FetchOffset =
        WireRead.Int64<FetchPartitionBuilder>((b, v) => b.FetchOffset = v);
    static readonly WireReadBlock<FetchPartitionBuilder> LastFetchedEpoch =
        WireRead.Int32<FetchPartitionBuilder>((b, v) => b.LastFetchedEpoch = v);
    static readonly WireReadBlock<FetchPartitionBuilder> LogStartOffset =
        WireRead.Int64<FetchPartitionBuilder>((b, v) => b.LogStartOffset = v);
    static readonly WireReadBlock<FetchPartitionBuilder> PartitionMaxBytes =
        WireRead.Int32<FetchPartitionBuilder>((b, v) => b.PartitionMaxBytes = v);
    static readonly WireReadBlock<FetchPartitionBuilder> PartitionTagBuffer =
        WireRead.TagBuffer<FetchPartitionBuilder>();

    static readonly WireReadBlock<FetchTopicBuilder> TopicName =
        WireRead.String<FetchTopicBuilder>((b, v) => b.TopicName = v);
    static readonly WireReadBlock<FetchTopicBuilder> TopicId =
        WireRead.Uuid<FetchTopicBuilder>((b, v) => b.TopicId = v);
    static readonly WireReadBlock<FetchTopicBuilder> TopicPartitions =
        WireRead.Custom<FetchTopicBuilder>(ReadTopicPartitions);
    static readonly WireReadBlock<FetchTopicBuilder> TopicTagBuffer =
        WireRead.TagBuffer<FetchTopicBuilder>();

    static readonly WireReadBlock<FetchForgottenTopicBuilder> ForgottenTopicName =
        WireRead.String<FetchForgottenTopicBuilder>((b, v) => b.TopicName = v);
    static readonly WireReadBlock<FetchForgottenTopicBuilder> ForgottenTopicId =
        WireRead.Uuid<FetchForgottenTopicBuilder>((b, v) => b.TopicId = v);
    static readonly WireReadBlock<FetchForgottenTopicBuilder> ForgottenTopicPartitions =
        WireRead.Custom<FetchForgottenTopicBuilder>(ReadForgottenTopicPartitions);
    static readonly WireReadBlock<FetchForgottenTopicBuilder> ForgottenTopicTagBuffer =
        WireRead.TagBuffer<FetchForgottenTopicBuilder>();

    static readonly WireWriteBlock<FetchResponseWriteContext> ThrottleTimeMs =
        WireWrite.Int32<FetchResponseWriteContext>((_, _) => 0);
    static readonly WireWriteBlock<FetchResponseWriteContext> ErrorCode =
        WireWrite.Int16<FetchResponseWriteContext>((ctx, _) => ctx.ErrorCode);
    static readonly WireWriteBlock<FetchResponseWriteContext> ResponseSessionId =
        WireWrite.Int32<FetchResponseWriteContext>((ctx, _) => ctx.SessionId);
    static readonly WireWriteBlock<FetchResponseWriteContext> TopicResponses =
        WireWrite.Custom<FetchResponseWriteContext>(WriteTopicResponses);
    static readonly WireWriteBlock<FetchResponseWriteContext> ResponseTagBuffer =
        WireWrite.Constant<FetchResponseWriteContext>((dest, _, _) => KafkaBinary.WriteTagBuffer(dest));

    static readonly WireWriteBlock<FetchPartitionWriteContext> PartitionIndexWrite =
        WireWrite.Int32<FetchPartitionWriteContext>((ctx, _) => ctx.PartitionIndex);
    static readonly WireWriteBlock<FetchPartitionWriteContext> PartitionErrorCodeWrite =
        WireWrite.Int16<FetchPartitionWriteContext>((ctx, _) => ctx.ErrorCode);
    static readonly WireWriteBlock<FetchPartitionWriteContext> HighWatermarkWrite =
        WireWrite.Int64<FetchPartitionWriteContext>((_, _) => 0);
    static readonly WireWriteBlock<FetchPartitionWriteContext> LastStableOffsetWrite =
        WireWrite.Int64<FetchPartitionWriteContext>((_, _) => -1);
    static readonly WireWriteBlock<FetchPartitionWriteContext> LogStartOffsetWrite =
        WireWrite.Int64<FetchPartitionWriteContext>((_, _) => -1);
    static readonly WireWriteBlock<FetchPartitionWriteContext> AbortedTransactionsWrite =
        WireWrite.Custom<FetchPartitionWriteContext>(WriteAbortedTransactions);
    static readonly WireWriteBlock<FetchPartitionWriteContext> PreferredReadReplicaWrite =
        WireWrite.Int32<FetchPartitionWriteContext>((_, _) => -1);
    static readonly WireWriteBlock<FetchPartitionWriteContext> RecordsWrite =
        WireWrite.Custom<FetchPartitionWriteContext>(WriteRecords);
    static readonly WireWriteBlock<FetchPartitionWriteContext> PartitionTagBufferWrite =
        WireWrite.Constant<FetchPartitionWriteContext>((dest, _, _) => KafkaBinary.WriteTagBuffer(dest));

    // --- Fetch request body ---
    // Each version lists every block on the wire, in order. Aliases mean "same as previous".

    static readonly WireSchema<FetchRequestBuilder> FetchRequestV0 = new(
    [
        ReplicaId, MaxWaitMs, MinBytes, Topics,
    ]);

    static readonly WireSchema<FetchRequestBuilder> FetchRequestV1 = FetchRequestV0; // unchanged from v0
    static readonly WireSchema<FetchRequestBuilder> FetchRequestV2 = FetchRequestV0; // unchanged from v0

    static readonly WireSchema<FetchRequestBuilder> FetchRequestV3 = new(
    [
        ReplicaId, MaxWaitMs, MinBytes,
        MaxBytes, // added in v3
        Topics,
    ]);

    static readonly WireSchema<FetchRequestBuilder> FetchRequestV4 = new(
    [
        ReplicaId, MaxWaitMs, MinBytes, MaxBytes,
        IsolationLevel, // added in v4
        Topics,
    ]);

    static readonly WireSchema<FetchRequestBuilder> FetchRequestV5 = FetchRequestV4; // unchanged from v4
    static readonly WireSchema<FetchRequestBuilder> FetchRequestV6 = FetchRequestV4; // unchanged from v4

    static readonly WireSchema<FetchRequestBuilder> FetchRequestV7 = new(
    [
        ReplicaId, MaxWaitMs, MinBytes, MaxBytes, IsolationLevel,
        SessionId, SessionEpoch, // added in v7
        Topics, ForgottenTopics, // ForgottenTopics added in v7
    ]);

    static readonly WireSchema<FetchRequestBuilder> FetchRequestV8 = FetchRequestV7; // unchanged from v7
    static readonly WireSchema<FetchRequestBuilder> FetchRequestV9 = FetchRequestV7; // unchanged from v7
    static readonly WireSchema<FetchRequestBuilder> FetchRequestV10 = FetchRequestV7; // unchanged from v7

    static readonly WireSchema<FetchRequestBuilder> FetchRequestV11 = new(
    [
        ReplicaId, MaxWaitMs, MinBytes, MaxBytes, IsolationLevel,
        SessionId, SessionEpoch, Topics, ForgottenTopics,
        RackId, // added in v11
    ]);

    static readonly WireSchema<FetchRequestBuilder> FetchRequestV12 = new(
    [
        ReplicaId, MaxWaitMs, MinBytes, MaxBytes, IsolationLevel,
        SessionId, SessionEpoch, Topics, ForgottenTopics, RackId,
        RequestTagBuffer, // added in v12; also switches strings/arrays to compact encoding
    ]);

    static readonly WireSchema<FetchRequestBuilder> FetchRequestV13 = FetchRequestV12; // unchanged from v12
    static readonly WireSchema<FetchRequestBuilder> FetchRequestV14 = FetchRequestV12; // unchanged from v12

    static readonly WireSchema<FetchRequestBuilder> FetchRequestV15 = new(
    [
        // ReplicaId removed in v15 (moved to request header tagged fields)
        MaxWaitMs, MinBytes, MaxBytes, IsolationLevel,
        SessionId, SessionEpoch, Topics, ForgottenTopics, RackId, RequestTagBuffer,
    ]);

    static readonly WireSchema<FetchRequestBuilder> FetchRequestV16 = FetchRequestV15; // unchanged from v15

    // --- Fetch request: partition inside each topic ---

    static readonly WireSchema<FetchPartitionBuilder> FetchPartitionV0 = new(
    [
        PartitionIndex, FetchOffset, PartitionMaxBytes,
    ]);

    static readonly WireSchema<FetchPartitionBuilder> FetchPartitionV1 = FetchPartitionV0; // unchanged from v0
    static readonly WireSchema<FetchPartitionBuilder> FetchPartitionV2 = FetchPartitionV0; // unchanged from v0
    static readonly WireSchema<FetchPartitionBuilder> FetchPartitionV3 = FetchPartitionV0; // unchanged from v0
    static readonly WireSchema<FetchPartitionBuilder> FetchPartitionV4 = FetchPartitionV0; // unchanged from v0

    static readonly WireSchema<FetchPartitionBuilder> FetchPartitionV5 = new(
    [
        PartitionIndex, FetchOffset,
        LogStartOffset, // added in v5
        PartitionMaxBytes,
    ]);

    static readonly WireSchema<FetchPartitionBuilder> FetchPartitionV6 = FetchPartitionV5; // unchanged from v5
    static readonly WireSchema<FetchPartitionBuilder> FetchPartitionV7 = FetchPartitionV5; // unchanged from v5
    static readonly WireSchema<FetchPartitionBuilder> FetchPartitionV8 = FetchPartitionV5; // unchanged from v5

    static readonly WireSchema<FetchPartitionBuilder> FetchPartitionV9 = new(
    [
        PartitionIndex,
        CurrentLeaderEpoch, // added in v9
        FetchOffset, LogStartOffset, PartitionMaxBytes,
    ]);

    static readonly WireSchema<FetchPartitionBuilder> FetchPartitionV10 = FetchPartitionV9; // unchanged from v9
    static readonly WireSchema<FetchPartitionBuilder> FetchPartitionV11 = FetchPartitionV9; // unchanged from v9

    static readonly WireSchema<FetchPartitionBuilder> FetchPartitionV12 = new(
    [
        PartitionIndex, CurrentLeaderEpoch, FetchOffset,
        LastFetchedEpoch, // added in v12
        LogStartOffset, PartitionMaxBytes,
        PartitionTagBuffer, // added in v12
    ]);

    static readonly WireSchema<FetchPartitionBuilder> FetchPartitionV13 = FetchPartitionV12; // unchanged from v12
    static readonly WireSchema<FetchPartitionBuilder> FetchPartitionV14 = FetchPartitionV12; // unchanged from v12
    static readonly WireSchema<FetchPartitionBuilder> FetchPartitionV15 = FetchPartitionV12; // unchanged from v12
    static readonly WireSchema<FetchPartitionBuilder> FetchPartitionV16 = FetchPartitionV12; // unchanged from v12

    // --- Fetch request: each topic entry ---

    static readonly WireSchema<FetchTopicBuilder> FetchTopicV0 = new([TopicName, TopicPartitions]);
    static readonly WireSchema<FetchTopicBuilder> FetchTopicV1 = FetchTopicV0; // unchanged from v0
    static readonly WireSchema<FetchTopicBuilder> FetchTopicV2 = FetchTopicV0; // unchanged from v0
    static readonly WireSchema<FetchTopicBuilder> FetchTopicV3 = FetchTopicV0; // unchanged from v0
    static readonly WireSchema<FetchTopicBuilder> FetchTopicV4 = FetchTopicV0; // unchanged from v0
    static readonly WireSchema<FetchTopicBuilder> FetchTopicV5 = FetchTopicV0; // unchanged from v0
    static readonly WireSchema<FetchTopicBuilder> FetchTopicV6 = FetchTopicV0; // unchanged from v0
    static readonly WireSchema<FetchTopicBuilder> FetchTopicV7 = FetchTopicV0; // unchanged from v0
    static readonly WireSchema<FetchTopicBuilder> FetchTopicV8 = FetchTopicV0; // unchanged from v0
    static readonly WireSchema<FetchTopicBuilder> FetchTopicV9 = FetchTopicV0; // unchanged from v0
    static readonly WireSchema<FetchTopicBuilder> FetchTopicV10 = FetchTopicV0; // unchanged from v0
    static readonly WireSchema<FetchTopicBuilder> FetchTopicV11 = FetchTopicV0; // unchanged from v0

    static readonly WireSchema<FetchTopicBuilder> FetchTopicV12 = new(
    [
        TopicName, TopicPartitions,
        TopicTagBuffer, // added in v12
    ]);

    static readonly WireSchema<FetchTopicBuilder> FetchTopicV13 = new(
    [
        TopicId, // replaces TopicName in v13
        TopicPartitions, TopicTagBuffer,
    ]);

    static readonly WireSchema<FetchTopicBuilder> FetchTopicV14 = FetchTopicV13; // unchanged from v13
    static readonly WireSchema<FetchTopicBuilder> FetchTopicV15 = FetchTopicV13; // unchanged from v13
    static readonly WireSchema<FetchTopicBuilder> FetchTopicV16 = FetchTopicV13; // unchanged from v13

    // --- Fetch request: each forgotten-topic entry (only reached when v7+) ---

    static readonly WireSchema<FetchForgottenTopicBuilder> FetchForgottenTopicV7 = new(
    [
        ForgottenTopicName, ForgottenTopicPartitions,
    ]);

    static readonly WireSchema<FetchForgottenTopicBuilder> FetchForgottenTopicV8 = FetchForgottenTopicV7; // unchanged from v7
    static readonly WireSchema<FetchForgottenTopicBuilder> FetchForgottenTopicV9 = FetchForgottenTopicV7; // unchanged from v7
    static readonly WireSchema<FetchForgottenTopicBuilder> FetchForgottenTopicV10 = FetchForgottenTopicV7; // unchanged from v7
    static readonly WireSchema<FetchForgottenTopicBuilder> FetchForgottenTopicV11 = FetchForgottenTopicV7; // unchanged from v7

    static readonly WireSchema<FetchForgottenTopicBuilder> FetchForgottenTopicV12 = new(
    [
        ForgottenTopicName, ForgottenTopicPartitions,
        ForgottenTopicTagBuffer, // added in v12
    ]);

    static readonly WireSchema<FetchForgottenTopicBuilder> FetchForgottenTopicV13 = new(
    [
        ForgottenTopicId, // replaces ForgottenTopicName in v13
        ForgottenTopicPartitions, ForgottenTopicTagBuffer,
    ]);

    static readonly WireSchema<FetchForgottenTopicBuilder> FetchForgottenTopicV14 = FetchForgottenTopicV13; // unchanged from v13
    static readonly WireSchema<FetchForgottenTopicBuilder> FetchForgottenTopicV15 = FetchForgottenTopicV13; // unchanged from v13
    static readonly WireSchema<FetchForgottenTopicBuilder> FetchForgottenTopicV16 = FetchForgottenTopicV13; // unchanged from v13

    // --- Fetch response body ---

    static readonly WireWriteSchema<FetchResponseWriteContext> FetchResponseV0 = new([TopicResponses]);

    static readonly WireWriteSchema<FetchResponseWriteContext> FetchResponseV1 = new(
    [
        ThrottleTimeMs, // added in v1
        TopicResponses,
    ]);

    static readonly WireWriteSchema<FetchResponseWriteContext> FetchResponseV2 = FetchResponseV1; // unchanged from v1
    static readonly WireWriteSchema<FetchResponseWriteContext> FetchResponseV3 = FetchResponseV1; // unchanged from v1
    static readonly WireWriteSchema<FetchResponseWriteContext> FetchResponseV4 = FetchResponseV1; // unchanged from v1
    static readonly WireWriteSchema<FetchResponseWriteContext> FetchResponseV5 = FetchResponseV1; // unchanged from v1
    static readonly WireWriteSchema<FetchResponseWriteContext> FetchResponseV6 = FetchResponseV1; // unchanged from v1

    static readonly WireWriteSchema<FetchResponseWriteContext> FetchResponseV7 = new(
    [
        ThrottleTimeMs,
        ErrorCode, ResponseSessionId, // added in v7
        TopicResponses,
    ]);

    static readonly WireWriteSchema<FetchResponseWriteContext> FetchResponseV8 = FetchResponseV7; // unchanged from v7
    static readonly WireWriteSchema<FetchResponseWriteContext> FetchResponseV9 = FetchResponseV7; // unchanged from v7
    static readonly WireWriteSchema<FetchResponseWriteContext> FetchResponseV10 = FetchResponseV7; // unchanged from v7
    static readonly WireWriteSchema<FetchResponseWriteContext> FetchResponseV11 = FetchResponseV7; // unchanged from v7

    static readonly WireWriteSchema<FetchResponseWriteContext> FetchResponseV12 = new(
    [
        ThrottleTimeMs, ErrorCode, ResponseSessionId, TopicResponses,
        ResponseTagBuffer, // added in v12; also switches records to compact encoding
    ]);

    static readonly WireWriteSchema<FetchResponseWriteContext> FetchResponseV13 = FetchResponseV12; // unchanged from v12
    static readonly WireWriteSchema<FetchResponseWriteContext> FetchResponseV14 = FetchResponseV12; // unchanged from v12
    static readonly WireWriteSchema<FetchResponseWriteContext> FetchResponseV15 = FetchResponseV12; // unchanged from v12
    static readonly WireWriteSchema<FetchResponseWriteContext> FetchResponseV16 = FetchResponseV12; // unchanged from v12

    // --- Fetch response: each partition entry ---

    static readonly WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseV0 = new(
    [
        PartitionIndexWrite, PartitionErrorCodeWrite, HighWatermarkWrite, RecordsWrite,
    ]);

    static readonly WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseV1 = FetchPartitionResponseV0; // unchanged from v0
    static readonly WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseV2 = FetchPartitionResponseV0; // unchanged from v0
    static readonly WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseV3 = FetchPartitionResponseV0; // unchanged from v0

    static readonly WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseV4 = new(
    [
        PartitionIndexWrite, PartitionErrorCodeWrite, HighWatermarkWrite,
        LastStableOffsetWrite, AbortedTransactionsWrite, // added in v4
        RecordsWrite,
    ]);

    static readonly WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseV5 = new(
    [
        PartitionIndexWrite, PartitionErrorCodeWrite, HighWatermarkWrite,
        LastStableOffsetWrite,
        LogStartOffsetWrite, // added in v5
        AbortedTransactionsWrite,
        RecordsWrite,
    ]);

    static readonly WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseV6 = FetchPartitionResponseV5; // unchanged from v5
    static readonly WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseV7 = FetchPartitionResponseV5; // unchanged from v5
    static readonly WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseV8 = FetchPartitionResponseV5; // unchanged from v5
    static readonly WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseV9 = FetchPartitionResponseV5; // unchanged from v5
    static readonly WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseV10 = FetchPartitionResponseV5; // unchanged from v5

    static readonly WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseV11 = new(
    [
        PartitionIndexWrite, PartitionErrorCodeWrite, HighWatermarkWrite,
        LastStableOffsetWrite, LogStartOffsetWrite, AbortedTransactionsWrite,
        PreferredReadReplicaWrite, // added in v11
        RecordsWrite,
    ]);

    static readonly WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseV12 = new(
    [
        PartitionIndexWrite, PartitionErrorCodeWrite, HighWatermarkWrite,
        LastStableOffsetWrite, LogStartOffsetWrite, AbortedTransactionsWrite,
        PreferredReadReplicaWrite, RecordsWrite,
        PartitionTagBufferWrite, // added in v12; records switch to COMPACT_RECORDS
    ]);

    static readonly WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseV13 = FetchPartitionResponseV12; // unchanged from v12
    static readonly WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseV14 = FetchPartitionResponseV12; // unchanged from v12
    static readonly WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseV15 = FetchPartitionResponseV12; // unchanged from v12
    static readonly WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseV16 = FetchPartitionResponseV12; // unchanged from v12

    public static FetchRequest ParseRequest(byte[] message, ref int offset, short apiVersion)
    {
        FetchRequestBuilder builder = new() { ApiVersion = apiVersion };
        FetchRequestSchema(apiVersion).Read(message, ref offset, new WireContext(apiVersion), builder);
        return builder.ToRequest();
    }

    public static byte[] WriteResponse(int correlationId, short apiVersion, FetchResponseWriteContext context)
    {
        List<byte> body = [];
        FetchResponseSchema(apiVersion).Write(body, new WireContext(apiVersion), context);
        return KafkaBinary.WrapResponse(
            correlationId,
            body,
            responseHeaderVersion: apiVersion >= 12 ? (short)1 : (short)0);
    }

    static WireSchema<FetchRequestBuilder> FetchRequestSchema(short version) => version switch
    {
        0 => FetchRequestV0,
        1 => FetchRequestV1,
        2 => FetchRequestV2,
        3 => FetchRequestV3,
        4 => FetchRequestV4,
        5 => FetchRequestV5,
        6 => FetchRequestV6,
        7 => FetchRequestV7,
        8 => FetchRequestV8,
        9 => FetchRequestV9,
        10 => FetchRequestV10,
        11 => FetchRequestV11,
        12 => FetchRequestV12,
        13 => FetchRequestV13,
        14 => FetchRequestV14,
        15 => FetchRequestV15,
        16 => FetchRequestV16,
        _ => throw new ArgumentOutOfRangeException(nameof(version), version, "Unsupported Fetch request version."),
    };

    static WireSchema<FetchPartitionBuilder> FetchPartitionSchema(short version) => version switch
    {
        0 => FetchPartitionV0,
        1 => FetchPartitionV1,
        2 => FetchPartitionV2,
        3 => FetchPartitionV3,
        4 => FetchPartitionV4,
        5 => FetchPartitionV5,
        6 => FetchPartitionV6,
        7 => FetchPartitionV7,
        8 => FetchPartitionV8,
        9 => FetchPartitionV9,
        10 => FetchPartitionV10,
        11 => FetchPartitionV11,
        12 => FetchPartitionV12,
        13 => FetchPartitionV13,
        14 => FetchPartitionV14,
        15 => FetchPartitionV15,
        16 => FetchPartitionV16,
        _ => throw new ArgumentOutOfRangeException(nameof(version), version, "Unsupported Fetch partition version."),
    };

    static WireSchema<FetchTopicBuilder> FetchTopicSchema(short version) => version switch
    {
        0 => FetchTopicV0,
        1 => FetchTopicV1,
        2 => FetchTopicV2,
        3 => FetchTopicV3,
        4 => FetchTopicV4,
        5 => FetchTopicV5,
        6 => FetchTopicV6,
        7 => FetchTopicV7,
        8 => FetchTopicV8,
        9 => FetchTopicV9,
        10 => FetchTopicV10,
        11 => FetchTopicV11,
        12 => FetchTopicV12,
        13 => FetchTopicV13,
        14 => FetchTopicV14,
        15 => FetchTopicV15,
        16 => FetchTopicV16,
        _ => throw new ArgumentOutOfRangeException(nameof(version), version, "Unsupported Fetch topic version."),
    };

    static WireSchema<FetchForgottenTopicBuilder> FetchForgottenTopicSchema(short version) => version switch
    {
        7 => FetchForgottenTopicV7,
        8 => FetchForgottenTopicV8,
        9 => FetchForgottenTopicV9,
        10 => FetchForgottenTopicV10,
        11 => FetchForgottenTopicV11,
        12 => FetchForgottenTopicV12,
        13 => FetchForgottenTopicV13,
        14 => FetchForgottenTopicV14,
        15 => FetchForgottenTopicV15,
        16 => FetchForgottenTopicV16,
        _ => throw new ArgumentOutOfRangeException(nameof(version), version, "Unsupported Fetch forgotten-topic version."),
    };

    static WireWriteSchema<FetchResponseWriteContext> FetchResponseSchema(short version) => version switch
    {
        0 => FetchResponseV0,
        1 => FetchResponseV1,
        2 => FetchResponseV2,
        3 => FetchResponseV3,
        4 => FetchResponseV4,
        5 => FetchResponseV5,
        6 => FetchResponseV6,
        7 => FetchResponseV7,
        8 => FetchResponseV8,
        9 => FetchResponseV9,
        10 => FetchResponseV10,
        11 => FetchResponseV11,
        12 => FetchResponseV12,
        13 => FetchResponseV13,
        14 => FetchResponseV14,
        15 => FetchResponseV15,
        16 => FetchResponseV16,
        _ => throw new ArgumentOutOfRangeException(nameof(version), version, "Unsupported Fetch response version."),
    };

    static WireWriteSchema<FetchPartitionWriteContext> FetchPartitionResponseSchema(short version) => version switch
    {
        0 => FetchPartitionResponseV0,
        1 => FetchPartitionResponseV1,
        2 => FetchPartitionResponseV2,
        3 => FetchPartitionResponseV3,
        4 => FetchPartitionResponseV4,
        5 => FetchPartitionResponseV5,
        6 => FetchPartitionResponseV6,
        7 => FetchPartitionResponseV7,
        8 => FetchPartitionResponseV8,
        9 => FetchPartitionResponseV9,
        10 => FetchPartitionResponseV10,
        11 => FetchPartitionResponseV11,
        12 => FetchPartitionResponseV12,
        13 => FetchPartitionResponseV13,
        14 => FetchPartitionResponseV14,
        15 => FetchPartitionResponseV15,
        16 => FetchPartitionResponseV16,
        _ => throw new ArgumentOutOfRangeException(nameof(version), version, "Unsupported Fetch partition response version."),
    };

    static void ReadTopics(byte[] buffer, ref int offset, WireContext ctx, FetchRequestBuilder builder)
    {
        int count = WireArray.ReadLength(buffer, ref offset, ctx);
        for (int i = 0; i < count; i++)
        {
            FetchTopicBuilder topicBuilder = new();
            FetchTopicSchema(ctx.ApiVersion).Read(buffer, ref offset, ctx, topicBuilder);
            builder.Topics.Add(topicBuilder.ToTopic());
        }
    }

    static void ReadTopicPartitions(byte[] buffer, ref int offset, WireContext ctx, FetchTopicBuilder builder)
    {
        int count = WireArray.ReadLength(buffer, ref offset, ctx);
        for (int i = 0; i < count; i++)
        {
            FetchPartitionBuilder partitionBuilder = new();
            FetchPartitionSchema(ctx.ApiVersion).Read(buffer, ref offset, ctx, partitionBuilder);
            builder.Partitions.Add(partitionBuilder.ToPartition());
        }
    }

    static void ReadForgottenTopics(byte[] buffer, ref int offset, WireContext ctx, FetchRequestBuilder builder)
    {
        int count = WireArray.ReadLength(buffer, ref offset, ctx);
        for (int i = 0; i < count; i++)
        {
            FetchForgottenTopicBuilder forgottenBuilder = new();
            FetchForgottenTopicSchema(ctx.ApiVersion).Read(buffer, ref offset, ctx, forgottenBuilder);
            builder.ForgottenTopics.Add(forgottenBuilder.ToForgottenTopic());
        }
    }

    static void ReadForgottenTopicPartitions(byte[] buffer, ref int offset, WireContext ctx, FetchForgottenTopicBuilder builder) =>
        builder.Partitions = WireArray.ReadInt32Array(buffer, ref offset, ctx);

    static void WriteTopicResponses(List<byte> destination, WireContext ctx, FetchResponseWriteContext context)
    {
        WireArray.WriteLength(destination, ctx, context.Topics.Count);
        foreach (FetchableTopicRequest topic in context.Topics)
            WriteTopicResponse(destination, ctx, context, topic);
    }

    static void WriteTopicResponse(
        List<byte> destination,
        WireContext ctx,
        FetchResponseWriteContext context,
        FetchableTopicRequest topic)
    {
        if (ctx.ApiVersion >= 13)
            KafkaBinary.WriteUuid(destination, topic.TopicId);
        else
            WriteString(destination, ctx, topic.TopicName);

        if (!TryResolveTopic(topic, ctx.ApiVersion, out StoredTopic? storedTopic) || storedTopic is null)
        {
            WriteUnknownTopicPartitions(destination, ctx, topic);
            if (ctx.Compact)
                KafkaBinary.WriteTagBuffer(destination);
            return;
        }

        WritePartitionResponses(destination, ctx, storedTopic, topic.Partitions);
        if (ctx.Compact)
            KafkaBinary.WriteTagBuffer(destination);
    }

    static void WriteUnknownTopicPartitions(List<byte> destination, WireContext ctx, FetchableTopicRequest topic)
    {
        short errorCode = ctx.ApiVersion >= 13
            ? FetchApi.ErrorUnknownTopicId
            : DescribeTopicPartitionsApi.ErrorUnknownTopicOrPartition;

        if (ctx.ApiVersion >= 13)
        {
            WireArray.WriteLength(destination, ctx, 1);
            WritePartitionData(destination, ctx, new FetchPartitionWriteContext(0, errorCode, []));
            return;
        }

        IEnumerable<FetchPartitionRequest> partitions = topic.Partitions.Count > 0
            ? topic.Partitions
            : [new FetchPartitionRequest(0, -1, 0, -1, -1, 0)];

        WireArray.WriteLength(destination, ctx, partitions.Count());
        foreach (FetchPartitionRequest partition in partitions)
            WritePartitionData(destination, ctx, new FetchPartitionWriteContext(partition.PartitionIndex, errorCode, []));
    }

    static void WritePartitionResponses(
        List<byte> destination,
        WireContext ctx,
        StoredTopic topic,
        IReadOnlyList<FetchPartitionRequest> partitions)
    {
        WireArray.WriteLength(destination, ctx, partitions.Count);
        foreach (FetchPartitionRequest partition in partitions)
        {
            string logPath =
                $"{FetchApi.LogDirectory}/{topic.Name}-{partition.PartitionIndex}/00000000000000000000.log";
            byte[] records = File.Exists(logPath) ? File.ReadAllBytes(logPath) : [];
            WritePartitionData(
                destination,
                ctx,
                new FetchPartitionWriteContext(partition.PartitionIndex, ErrorCode: 0, records));
        }
    }

    static void WritePartitionData(List<byte> destination, WireContext ctx, FetchPartitionWriteContext partition) =>
        FetchPartitionResponseSchema(ctx.ApiVersion).Write(destination, ctx, partition);

    static void WriteAbortedTransactions(List<byte> destination, WireContext ctx, FetchPartitionWriteContext partition)
    {
        if (ctx.Compact)
            KafkaBinary.WriteNullCompactInt32Array(destination);
        else
            KafkaBinary.WriteNullLegacyArray(destination);
    }

    static void WriteRecords(List<byte> destination, WireContext ctx, FetchPartitionWriteContext partition)
    {
        if (ctx.Compact)
            KafkaBinary.WriteCompactBytes(destination, partition.Records);
        else
            KafkaBinary.WriteRecords(destination, partition.Records);
    }

    static void WriteString(List<byte> destination, WireContext ctx, string value)
    {
        if (ctx.Compact)
            KafkaBinary.WriteCompactString(destination, value);
        else
            KafkaBinary.WriteString(destination, value);
    }

    static bool TryResolveTopic(FetchableTopicRequest topic, short apiVersion, out StoredTopic? storedTopic)
    {
        if (apiVersion >= 13)
            return KafkaClusterMetadata.Instance.TryGetTopicById(topic.TopicId, out storedTopic);

        return KafkaClusterMetadata.Instance.TryGetTopic(topic.TopicName, out storedTopic);
    }
}

sealed class FetchRequestBuilder
{
    public short ApiVersion { get; init; }
    public int MaxWaitMs { get; set; }
    public int MinBytes { get; set; }
    public int MaxBytes { get; set; }
    public byte IsolationLevel { get; set; }
    public int SessionId { get; set; }
    public int SessionEpoch { get; set; } = -1;
    public List<FetchableTopicRequest> Topics { get; } = [];
    public List<FetchForgottenTopicData> ForgottenTopics { get; } = [];
    public string RackId { get; set; } = "";

    public FetchRequest ToRequest() =>
        new(
            ApiVersion,
            MaxWaitMs,
            MinBytes,
            MaxBytes,
            IsolationLevel,
            SessionId,
            SessionEpoch,
            Topics,
            ForgottenTopics,
            RackId);
}

sealed class FetchTopicBuilder
{
    public Guid TopicId { get; set; }
    public string TopicName { get; set; } = "";
    public List<FetchPartitionRequest> Partitions { get; } = [];

    public FetchableTopicRequest ToTopic() => new(TopicId, TopicName, Partitions);
}

sealed class FetchPartitionBuilder
{
    public int PartitionIndex { get; set; }
    public int CurrentLeaderEpoch { get; set; } = -1;
    public long FetchOffset { get; set; }
    public int LastFetchedEpoch { get; set; } = -1;
    public long LogStartOffset { get; set; } = -1;
    public int PartitionMaxBytes { get; set; }

    public FetchPartitionRequest ToPartition() =>
        new(PartitionIndex, CurrentLeaderEpoch, FetchOffset, LastFetchedEpoch, LogStartOffset, PartitionMaxBytes);
}

sealed class FetchForgottenTopicBuilder
{
    public Guid TopicId { get; set; }
    public string TopicName { get; set; } = "";
    public IReadOnlyList<int> Partitions { get; set; } = [];

    public FetchForgottenTopicData ToForgottenTopic() => new(TopicId, TopicName, Partitions);
}

record FetchResponseWriteContext(short ErrorCode, int SessionId, IReadOnlyList<FetchableTopicRequest> Topics);

record FetchPartitionWriteContext(int PartitionIndex, short ErrorCode, byte[] Records);
