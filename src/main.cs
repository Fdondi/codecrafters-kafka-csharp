using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;

void WriteInt32BigEndian(byte[] destination, int startingAt, int value)
{
    BinaryPrimitives.WriteInt32BigEndian(destination.AsSpan(start: startingAt, length: 4), value);
}

TcpListener server = new TcpListener(IPAddress.Any, 9092);
server.Start();

using Socket client = server.AcceptSocket();

byte[] response = new byte[8];
WriteInt32BigEndian(destination: response, startingAt: 0, value: 4); // message size
WriteInt32BigEndian(destination: response, startingAt: 4, value: 7); // correlation ID

client.Send(response);
