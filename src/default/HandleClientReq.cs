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
        //int corrID = 7;
        Int16 errCode = 35;
        byte[] msgSizeBytes = BitConverter.GetBytes(msgSize);
        byte[] corrIDBytes = request[8..12];
        byte[] errCodeBytes = BitConverter.GetBytes(errCode);
        Array.Reverse(errCodeBytes);
        //Array.Reverse(msgSizeBytes);
        //Array.Reverse(corrIDBytes);
        byte[] response = [..msgSizeBytes, ..corrIDBytes, ..errCodeBytes];
        stream.Write(response, 0, response.Length);

    }
}
