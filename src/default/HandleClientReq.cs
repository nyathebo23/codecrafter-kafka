using System;
using System.Net.Sockets;

namespace Kafka.ProcessReqData;


class HandleClientReq
{

    public static void ParseCorrelationID(NetworkStream stream)
    {
        byte[] request = new byte[1024];
        _ = stream.Read(request, 0, 1024);
        
        int msgSize = 0;
        int corrID = 7;
        byte[] msgSizeBytes = BitConverter.GetBytes(msgSize);
        byte[] corrIDBytes = BitConverter.GetBytes(corrID);
        Array.Reverse(msgSizeBytes);
        Array.Reverse(corrIDBytes);
        byte[] response = [..msgSizeBytes, ..corrIDBytes];
        stream.Write(response, 0, response.Length);

    }
}
