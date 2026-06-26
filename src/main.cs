using System.Net;
using System.Net.Sockets;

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

(RequestHeader Header, int BodyOffset) ParseRequestHeader(byte[] message)
{
    int offset = 0;

    short requestApiKey = KafkaBinary.ReadInt16BigEndian(message, offset);
    offset += 2;

    short requestApiVersion = KafkaBinary.ReadInt16BigEndian(message, offset);
    offset += 2;

    int correlationId = KafkaBinary.ReadInt32BigEndian(message, offset);
    offset += 4;

    short clientIdLength = KafkaBinary.ReadInt16BigEndian(message, offset);
    offset += 2;

    if (clientIdLength != -1)
        offset += clientIdLength;

    KafkaBinary.SkipTagBuffer(message, ref offset);

    return (
        new RequestHeader(
            RequestApiKey: requestApiKey,
            RequestApiVersion: requestApiVersion,
            CorrelationId: correlationId),
        offset);
}

void HandleClient(Socket client)
{
    using (client)
    {
        try
        {
            while (true)
            {
                int messageSize = KafkaBinary.ReadInt32BigEndian(
                    ReadExactly(client, 4),
                    0);
                byte[] message = ReadExactly(client, messageSize);
                (RequestHeader header, int bodyOffset) = ParseRequestHeader(message);

                byte[] response = KafkaApiRegistry.Handle(header, message, bodyOffset);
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
