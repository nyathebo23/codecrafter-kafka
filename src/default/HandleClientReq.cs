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

    public static void HandleAPIVersionReq(NetworkStream stream)
    {
        byte[] request = new byte[1024];
        _ = stream.Read(request, 0, 1024);

        byte[] corrIDBytes = request[8..12];
        Int16 apiVersion = BitConverter.ToInt16([request[7], request[6]]);
        if (apiVersion > 4 || apiVersion < 0)
        {
            byte[] resp = [0, 0, 0, 0, .. corrIDBytes, ..Int16ToBigEndianBytes(35)];
            stream.Write(resp, 0, resp.Length);
            return;
        }
        
        byte[] errCodeBytes = [0, 0];
        byte[] apiVersionArrayLen = [3];

        byte[] apiVersionDescBytes = [.. Int16ToBigEndianBytes(18), 0, 0, .. Int16ToBigEndianBytes(4)];
        byte[] DTPAPIDescBytes = [.. Int16ToBigEndianBytes(75), 0, 0, .. Int16ToBigEndianBytes(1)];
        int msgSize = corrIDBytes.Length + errCodeBytes.Length + 20 ;

        byte[] msgSizeBytes = Int32ToBigEndianBytes(msgSize);
        byte[] response = [.. msgSizeBytes, .. corrIDBytes, .. errCodeBytes, ..apiVersionArrayLen, 
            ..apiVersionDescBytes, 0, ..DTPAPIDescBytes, 0, 0, 0, 0, 0, 0];
        stream.Write(response, 0, response.Length);

    }
}
