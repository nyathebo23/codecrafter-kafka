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
        byte[] response = [..BitConverter.GetBytes(msgSize), ..BitConverter.GetBytes(corrID)];
        stream.Write(response, 0, response.Length);

    }
}
