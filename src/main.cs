using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Text;

short ReadInt16BigEndian(byte[] buffer, int offset) =>
    BinaryPrimitives.ReadInt16BigEndian(buffer.AsSpan(start: offset, length: 2));

int ReadInt32BigEndian(byte[] buffer, int offset) =>
    BinaryPrimitives.ReadInt32BigEndian(buffer.AsSpan(start: offset, length: 4));

void WriteInt32BigEndian(byte[] destination, int offset, int value) =>
    BinaryPrimitives.WriteInt32BigEndian(destination.AsSpan(start: offset, length: 4), value);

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

TcpListener server = new TcpListener(IPAddress.Any, 9092);
server.Start();

using Socket client = server.AcceptSocket();

int messageSize = ReadInt32BigEndian(
    buffer: ReadExactly(socket: client, count: 4),
    offset: 0);
RequestHeader header = ParseRequestHeader(message: ReadExactly(socket: client, count: messageSize));

byte[] response = new byte[8];
WriteInt32BigEndian(destination: response, offset: 0, value: 4); // message size
WriteInt32BigEndian(destination: response, offset: 4, value: header.CorrelationId);

client.Send(response);

record RequestHeader(
    short RequestApiKey,
    short RequestApiVersion,
    int CorrelationId,
    string? ClientId);
