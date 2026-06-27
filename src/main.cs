using System.Net;
using System.Net.Sockets;

const int MaxMessageSize = 1_048_576;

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

void SendAll(Socket socket, byte[] data)
{
    int sent = 0;
    while (sent < data.Length)
    {
        int written = socket.Send(data, sent, data.Length - sent, SocketFlags.None);
        if (written == 0)
            throw new IOException("Connection closed before all bytes were sent.");
        sent += written;
    }
}

(RequestHeader Header, int BodyOffset) ParseRequestHeader(byte[] message)
{
    int offset = 0;

    short requestApiKey = KafkaBinary.ReadInt16BigEndian(message, ref offset);
    short requestApiVersion = KafkaBinary.ReadInt16BigEndian(message, ref offset);
    int correlationId = KafkaBinary.ReadInt32BigEndian(message, ref offset);
    short clientIdLength = KafkaBinary.ReadInt16BigEndian(message, ref offset);

    if (clientIdLength != -1)
        KafkaBinary.Skip(message, ref offset, clientIdLength);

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

                if (messageSize <= 0 || messageSize > MaxMessageSize)
                    break;

                byte[] message = ReadExactly(client, messageSize);
                (RequestHeader header, int bodyOffset) = ParseRequestHeader(message);

                byte[] response = KafkaApiRegistry.Handle(header, message, bodyOffset);
                SendAll(client, response);
            }
        }
        catch (IOException)
        {
        }
        catch (Exception)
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
