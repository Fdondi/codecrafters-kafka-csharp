using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Text;

const short ApiVersionsApiKey = 18;
const short ApiVersionsMinSupportedVersion = 0;
const short ApiVersionsMaxSupportedVersion = 4;
const short DescribeTopicPartitionsApiKey = 75;
const short DescribeTopicPartitionsMinSupportedVersion = 0;
const short DescribeTopicPartitionsMaxSupportedVersion = 0;
const short ErrorUnsupportedVersion = 35;

short ReadInt16BigEndian(byte[] buffer, int offset) =>
    BinaryPrimitives.ReadInt16BigEndian(buffer.AsSpan(start: offset, length: 2));

int ReadInt32BigEndian(byte[] buffer, int offset) =>
    BinaryPrimitives.ReadInt32BigEndian(buffer.AsSpan(start: offset, length: 4));

void WriteInt16BigEndian(List<byte> destination, short value)
{
    Span<byte> bytes = stackalloc byte[2];
    BinaryPrimitives.WriteInt16BigEndian(bytes, value);
    destination.AddRange(bytes);
}

void WriteInt32BigEndian(List<byte> destination, int value)
{
    Span<byte> bytes = stackalloc byte[4];
    BinaryPrimitives.WriteInt32BigEndian(bytes, value);
    destination.AddRange(bytes);
}

void WriteUnsignedVarint(List<byte> destination, uint value)
{
    while ((value & 0xFFFFFF80) != 0)
    {
        destination.Add((byte)((value & 0x7F) | 0x80));
        value >>= 7;
    }

    destination.Add((byte)value);
}

void WriteTagBuffer(List<byte> destination) => WriteUnsignedVarint(destination, 0);

byte[] ReadExactly(Socket socket, int count)
{
    byte[] buffer = new byte[count];
    int totalRead = 0;
    while (totalRead < count)
    {
        int read = socket.Receive(buffer, totalRead, count - totalRead, SocketFlags.None);
        if (read == 0)
            throw new IOException("Connection closed before all bytes were received.");
        totalRead += read;
    }
    return buffer;
}

RequestHeader ParseRequestHeader(byte[] message)
{
    int offset = 0;

    short requestApiKey = ReadInt16BigEndian(buffer: message, offset: offset);
    offset += 2;

    short requestApiVersion = ReadInt16BigEndian(buffer: message, offset: offset);
    offset += 2;

    int correlationId = ReadInt32BigEndian(buffer: message, offset: offset);
    offset += 4;

    short clientIdLength = ReadInt16BigEndian(buffer: message, offset: offset);
    offset += 2;

    string? clientId = clientIdLength switch
    {
        -1 => null,
        _ => Encoding.UTF8.GetString(message, offset, clientIdLength),
    };

    return new RequestHeader(
        RequestApiKey: requestApiKey,
        RequestApiVersion: requestApiVersion,
        CorrelationId: correlationId,
        ClientId: clientId);
}

byte[] BuildApiVersionsV4Response(int correlationId, short errorCode)
{
    List<byte> body = [];
    WriteInt16BigEndian(body, errorCode);

    WriteUnsignedVarint(body, 3);  // compact array length is N+1 for 2 keys
    WriteInt16BigEndian(body, ApiVersionsApiKey);
    WriteInt16BigEndian(body, ApiVersionsMinSupportedVersion);
    WriteInt16BigEndian(body, ApiVersionsMaxSupportedVersion);
    WriteTagBuffer(body);

    WriteInt16BigEndian(body, DescribeTopicPartitionsApiKey);
    WriteInt16BigEndian(body, DescribeTopicPartitionsMinSupportedVersion);
    WriteInt16BigEndian(body, DescribeTopicPartitionsMaxSupportedVersion);
    WriteTagBuffer(body);

    WriteInt32BigEndian(body, 0);  // Throttle time ms
    WriteTagBuffer(body);

    List<byte> payload = [];
    WriteInt32BigEndian(payload, correlationId);
    payload.AddRange(body);

    List<byte> response = [];
    WriteInt32BigEndian(response, payload.Count);
    response.AddRange(payload);

    return response.ToArray();
}

void HandleClient(Socket client)
{
    using (client)
    {
        try
        {
            while (true)
            {
                int messageSize = ReadInt32BigEndian(
                    buffer: ReadExactly(socket: client, count: 4),
                    offset: 0);
                RequestHeader header = ParseRequestHeader(
                    message: ReadExactly(socket: client, count: messageSize));

                short errorCode = header.RequestApiKey == ApiVersionsApiKey
                    && header.RequestApiVersion >= ApiVersionsMinSupportedVersion
                    && header.RequestApiVersion <= ApiVersionsMaxSupportedVersion
                    ? (short)0
                    : ErrorUnsupportedVersion;

                byte[] response = BuildApiVersionsV4Response(header.CorrelationId, errorCode);
                client.Send(response);
            }
        }
        catch (IOException)
        {
        }
    }
}

TcpListener server = new TcpListener(IPAddress.Any, 9092);
server.Start();

while (true)
{
    Socket client = server.AcceptSocket();
    Thread thread = new Thread(() => HandleClient(client));
    thread.IsBackground = true;
    thread.Start();
}

record RequestHeader(
    short RequestApiKey,
    short RequestApiVersion,
    int CorrelationId,
    string? ClientId);
