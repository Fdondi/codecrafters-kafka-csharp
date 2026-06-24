using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;

TcpListener server = new TcpListener(IPAddress.Any, 9092);
server.Start();

using Socket client = server.AcceptSocket();

byte[] response = new byte[8];
BinaryPrimitives.WriteInt32BigEndian(response.AsSpan(0, 4), 4);
BinaryPrimitives.WriteInt32BigEndian(response.AsSpan(4, 4), 7);

client.Send(response);
