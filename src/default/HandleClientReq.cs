using System;
using System.Net.Sockets;

namespace Kafka.ProcessReqData;


class HandleClientReq
{
    public static byte[] Int32ToBigEndianBytes(int value)
    {
        byte[] bytes = BitConverter.GetBytes(value);
        Array.Reverse(bytes);
        return bytes;
    }
    public static byte[] Int16ToBigEndianBytes(Int16 value)
    {
        byte[] bytes = BitConverter.GetBytes(value);
        Array.Reverse(bytes);
        return bytes;
    }
    public static void ParseCorrelationID(NetworkStream stream)
    {
        byte[] request = new byte[1024];
        _ = stream.Read(request, 0, 1024);
        
        int msgSize = 0;
        //int corrID = 7;
        Int16 errCode = 35;
        byte[] msgSizeBytes = BitConverter.GetBytes(msgSize);
        byte[] corrIDBytes = request[8..12];
        byte[] errCodeBytes = Int16ToBigEndianBytes(errCode);
        //Array.Reverse(msgSizeBytes);
        //Array.Reverse(corrIDBytes);
        byte[] response = [..msgSizeBytes, ..corrIDBytes, ..errCodeBytes];
        stream.Write(response, 0, response.Length);

    }


    public static void HandleAPIVersionReq(NetworkStream stream)
    {
        byte[] request = new byte[1024];
        _ = stream.Read(request, 0, 1024);

        byte[] corrIDBytes = request[8..12];
        byte[] errCodeBytes = [0, 0];
        byte[] apiVersionArrayLen = [2];
        byte[] apiKeyBytes = Int16ToBigEndianBytes(18);
        byte[] minAPIVersion = Int16ToBigEndianBytes(0);
        byte[] maxAPIVersion = Int16ToBigEndianBytes(4);

        int msgSize = 19;

        byte[] msgSizeBytes = Int32ToBigEndianBytes(msgSize);
        byte[] response = [.. msgSizeBytes, .. corrIDBytes, .. errCodeBytes, ..apiVersionArrayLen, 
            ..apiKeyBytes, ..minAPIVersion, ..maxAPIVersion, 0, 0, 0, 0, 0, 0];
        stream.Write(response, 0, response.Length);

    }
}
