readonly struct WireContext(short apiVersion)
{
    public short ApiVersion { get; } = apiVersion;
    public bool Compact => ApiVersion >= 12;
}

sealed class WireSchema<TBuilder>
{
    public WireSchema(IReadOnlyList<WireReadBlock<TBuilder>> blocks) => Blocks = blocks;

    public IReadOnlyList<WireReadBlock<TBuilder>> Blocks { get; }

    public void Read(byte[] buffer, ref int offset, WireContext ctx, TBuilder builder)
    {
        foreach (WireReadBlock<TBuilder> block in Blocks)
            block.Read(buffer, ref offset, ctx, builder);
    }
}

sealed class WireWriteSchema<TContext>
{
    public WireWriteSchema(IReadOnlyList<WireWriteBlock<TContext>> blocks) => Blocks = blocks;

    public IReadOnlyList<WireWriteBlock<TContext>> Blocks { get; }

    public void Write(List<byte> destination, WireContext ctx, TContext context)
    {
        foreach (WireWriteBlock<TContext> block in Blocks)
            block.Write(destination, ctx, context);
    }
}

abstract class WireReadBlock<TBuilder>
{
    public abstract void Read(byte[] buffer, ref int offset, WireContext ctx, TBuilder builder);
}

abstract class WireWriteBlock<TContext>
{
    public abstract void Write(List<byte> destination, WireContext ctx, TContext context);
}

delegate void WireReadAction<TBuilder>(byte[] buffer, ref int offset, WireContext ctx, TBuilder builder);

static class WireRead
{
    public static WireReadBlock<TBuilder> Int32<TBuilder>(Action<TBuilder, int> assign) =>
        new Int32Block<TBuilder>(assign);

    public static WireReadBlock<TBuilder> Int64<TBuilder>(Action<TBuilder, long> assign) =>
        new Int64Block<TBuilder>(assign);

    public static WireReadBlock<TBuilder> Int8<TBuilder>(Action<TBuilder, byte> assign) =>
        new Int8Block<TBuilder>(assign);

    public static WireReadBlock<TBuilder> SkipInt32<TBuilder>() =>
        new Int32Block<TBuilder>((_, _) => { });

    public static WireReadBlock<TBuilder> Default<TBuilder, TValue>(Action<TBuilder, TValue> assign, TValue value) =>
        new DefaultBlock<TBuilder, TValue>(assign, value);

    public static WireReadBlock<TBuilder> String<TBuilder>(Action<TBuilder, string> assign) =>
        new StringBlock<TBuilder>(assign);

    public static WireReadBlock<TBuilder> Uuid<TBuilder>(Action<TBuilder, Guid> assign) =>
        new UuidBlock<TBuilder>(assign);

    public static WireReadBlock<TBuilder> TagBuffer<TBuilder>() =>
        new TagBufferBlock<TBuilder>();

    public static WireReadBlock<TBuilder> Custom<TBuilder>(WireReadAction<TBuilder> read) =>
        new CustomReadBlock<TBuilder>(read);
}

static class WireWrite
{
    public static WireWriteBlock<TContext> Int32<TContext>(Func<TContext, WireContext, int> value) =>
        new Int32WriteBlock<TContext>(value);

    public static WireWriteBlock<TContext> Int16<TContext>(Func<TContext, WireContext, short> value) =>
        new Int16WriteBlock<TContext>(value);

    public static WireWriteBlock<TContext> Int64<TContext>(Func<TContext, WireContext, long> value) =>
        new Int64WriteBlock<TContext>(value);

    public static WireWriteBlock<TContext> Constant<TContext>(Action<List<byte>, WireContext, TContext> write) =>
        new ConstantWriteBlock<TContext>(write);

    public static WireWriteBlock<TContext> Custom<TContext>(Action<List<byte>, WireContext, TContext> write) =>
        new CustomWriteBlock<TContext>(write);
}

sealed class Int32Block<TBuilder>(Action<TBuilder, int> assign) : WireReadBlock<TBuilder>
{
    public override void Read(byte[] buffer, ref int offset, WireContext ctx, TBuilder builder) =>
        assign(builder, KafkaBinary.ReadInt32BigEndian(buffer, ref offset));
}

sealed class Int64Block<TBuilder>(Action<TBuilder, long> assign) : WireReadBlock<TBuilder>
{
    public override void Read(byte[] buffer, ref int offset, WireContext ctx, TBuilder builder) =>
        assign(builder, KafkaBinary.ReadInt64BigEndian(buffer, ref offset));
}

sealed class Int8Block<TBuilder>(Action<TBuilder, byte> assign) : WireReadBlock<TBuilder>
{
    public override void Read(byte[] buffer, ref int offset, WireContext ctx, TBuilder builder) =>
        assign(builder, KafkaBinary.ReadByte(buffer, ref offset));
}

sealed class DefaultBlock<TBuilder, TValue>(Action<TBuilder, TValue> assign, TValue value) : WireReadBlock<TBuilder>
{
    public override void Read(byte[] buffer, ref int offset, WireContext ctx, TBuilder builder) =>
        assign(builder, value);
}

sealed class StringBlock<TBuilder>(Action<TBuilder, string> assign) : WireReadBlock<TBuilder>
{
    public override void Read(byte[] buffer, ref int offset, WireContext ctx, TBuilder builder)
    {
        if (ctx.Compact)
        {
            assign(builder, KafkaBinary.ReadCompactString(buffer, ref offset));
            return;
        }

        short length = KafkaBinary.ReadInt16BigEndian(buffer, ref offset);
        if (length < 0)
        {
            assign(builder, "");
            return;
        }

        string value = System.Text.Encoding.UTF8.GetString(buffer, offset, length);
        offset += length;
        assign(builder, value);
    }
}

sealed class UuidBlock<TBuilder>(Action<TBuilder, Guid> assign) : WireReadBlock<TBuilder>
{
    public override void Read(byte[] buffer, ref int offset, WireContext ctx, TBuilder builder) =>
        assign(builder, KafkaBinary.ReadUuid(buffer, ref offset));
}

sealed class TagBufferBlock<TBuilder> : WireReadBlock<TBuilder>
{
    public override void Read(byte[] buffer, ref int offset, WireContext ctx, TBuilder builder) =>
        KafkaBinary.SkipTagBuffer(buffer, ref offset);
}

sealed class CustomReadBlock<TBuilder>(WireReadAction<TBuilder> read) : WireReadBlock<TBuilder>
{
    public override void Read(byte[] buffer, ref int offset, WireContext ctx, TBuilder builder) =>
        read(buffer, ref offset, ctx, builder);
}

sealed class Int32WriteBlock<TContext>(Func<TContext, WireContext, int> value) : WireWriteBlock<TContext>
{
    public override void Write(List<byte> destination, WireContext ctx, TContext context) =>
        KafkaBinary.WriteInt32BigEndian(destination, value(context, ctx));
}

sealed class Int16WriteBlock<TContext>(Func<TContext, WireContext, short> value) : WireWriteBlock<TContext>
{
    public override void Write(List<byte> destination, WireContext ctx, TContext context) =>
        KafkaBinary.WriteInt16BigEndian(destination, value(context, ctx));
}

sealed class Int64WriteBlock<TContext>(Func<TContext, WireContext, long> value) : WireWriteBlock<TContext>
{
    public override void Write(List<byte> destination, WireContext ctx, TContext context) =>
        KafkaBinary.WriteInt64BigEndian(destination, value(context, ctx));
}

sealed class ConstantWriteBlock<TContext>(Action<List<byte>, WireContext, TContext> write) : WireWriteBlock<TContext>
{
    public override void Write(List<byte> destination, WireContext ctx, TContext context) =>
        write(destination, ctx, context);
}

sealed class CustomWriteBlock<TContext>(Action<List<byte>, WireContext, TContext> write) : WireWriteBlock<TContext>
{
    public override void Write(List<byte> destination, WireContext ctx, TContext context) =>
        write(destination, ctx, context);
}

static class WireArray
{
    public static int ReadLength(byte[] buffer, ref int offset, WireContext ctx)
    {
        if (ctx.Compact)
            return KafkaBinary.ReadCompactArrayLength(buffer, ref offset);

        int count = KafkaBinary.ReadInt32BigEndian(buffer, ref offset);
        return count < 0 ? 0 : count;
    }

    public static void WriteLength(List<byte> destination, WireContext ctx, int count)
    {
        if (ctx.Compact)
            KafkaBinary.WriteUnsignedVarint(destination, (uint)(count + 1));
        else
            KafkaBinary.WriteInt32BigEndian(destination, count);
    }

    public static IReadOnlyList<int> ReadInt32Elements(byte[] buffer, ref int offset, WireContext ctx, int count)
    {
        int[] items = new int[count];
        for (int i = 0; i < count; i++)
            items[i] = KafkaBinary.ReadInt32BigEndian(buffer, ref offset);

        return items;
    }

    public static IReadOnlyList<int> ReadInt32Array(byte[] buffer, ref int offset, WireContext ctx)
    {
        if (ctx.Compact)
            return KafkaBinary.ReadCompactInt32Array(buffer, ref offset);

        int count = KafkaBinary.ReadInt32BigEndian(buffer, ref offset);
        if (count < 0)
            return [];

        return ReadInt32Elements(buffer, ref offset, ctx, count);
    }
}
