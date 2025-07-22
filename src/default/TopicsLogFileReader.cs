
using System.Collections.Concurrent;
using System.Text;
using System.Xml.Linq;

namespace Kafka.ProcessReqData;

class TopicsLogFileReader
{
    private readonly int offsetRecord = 57;
    private readonly byte[] filedata = [];
    public TopicsLogFileReader(string filename)
    {
        try
        {
            filedata = File.ReadAllBytes(filename);
            
        }

        catch { }
    }
    public byte[] MakeTopicsBuffer(List<(string, byte[])> topicsName)
    {
        int dataLength = filedata.Length;
        int startIndex = offsetRecord + 4;
        int topicsCount = topicsName.Count;
        byte[][] topicsUUID = new byte[topicsCount][];
        List<int> partitionsOffset = [];
        uint recordsLength = Utils.BytesToUInt32(filedata[offsetRecord..startIndex]);
        int recordsCount = 0;
        while (startIndex < dataLength)
        {
            if (recordsCount == recordsLength)
            {
                startIndex += offsetRecord + 4;
                recordsCount = 0;   
                recordsLength = Utils.BytesToUInt32(filedata[(startIndex - 4)..startIndex]);
            }
            (int recordLength, startIndex) = Utils.SignedVarint(filedata, startIndex);
            (byte valueType, int nextIndex) = StepForwardAfterValueTypeByte(startIndex);
            if (valueType == 2)
            {
                (int nameLength, nextIndex) = Utils.Varint(filedata, nextIndex);    
                string name = Encoding.UTF8.GetString(filedata, nextIndex, nameLength - 1);
                Console.WriteLine($"{recordLength} {recordsLength} {valueType} {name}");
                int topicInd = topicsName.FindIndex(topicname => topicname.Item1 == name);
                if (topicInd != -1)
                {
                    int startIndUUID = nextIndex + nameLength - 1;
                    topicsUUID[topicInd] = filedata[startIndUUID..(startIndUUID + 16)];
                }
            }
            else if (valueType == 3)
            {
                partitionsOffset.Add(nextIndex + 2);
            }
            recordsCount += 1;
            startIndex += recordLength;
        }
        Console.WriteLine($"{startIndex} {filedata.Length} {topicsUUID.Length}");
        return FinaliseMakeTopicsBuffer(topicsUUID, topicsCount, partitionsOffset, topicsName);
    }

    private byte[] MakePartitionBuffer(byte[] topicUUID, List<int> partitionOffsets)
    {
        List<byte[]> partitions = [];
        Console.WriteLine("6666666666666");

        foreach (int offset in partitionOffsets)
        {
            int startUUID = offset + 4;
            int endUUID = startUUID + 16;
            Console.WriteLine("3333333333333");

            byte[] topicUUIDP = filedata[startUUID..endUUID];
            if (CompareArray(topicUUID, topicUUIDP)) {
                Console.WriteLine("00000000000000");
                byte[] partitionIndex = filedata[offset..startUUID];
                (int lengthReplicasArray, _) = Utils.Varint(filedata, endUUID);
                lengthReplicasArray -= 1;
                int endReplicaArray = endUUID + 1 + lengthReplicasArray * 4;
                byte[] replicaNodes = filedata[endUUID..endReplicaArray];
                (int lengthISRNodes, _) = Utils.Varint(filedata, endReplicaArray);
                lengthISRNodes -= 1;    
                int endISRNodes = endReplicaArray + 1 + lengthISRNodes * 4;
                byte[] ISRNodes = filedata[endReplicaArray..endISRNodes];   
                int startLeader = endISRNodes + 2;
                int endLeader = startLeader + 4;
                Console.WriteLine("11111111111111111");

                byte[] leaderID = filedata[startLeader..endLeader];
                byte[] leaderEpoch = filedata[endLeader..(endLeader + 4)];
                Console.WriteLine("222222222222");

                partitions.Add([0, 0, ..partitionIndex, ..leaderID, ..leaderEpoch, ..replicaNodes, ..ISRNodes, 1, 1, 1, 0]);
            }
        }
        Console.WriteLine(partitions.Count);
        return ConcatByteArrays(partitions);
    }

    private byte[] FinaliseMakeTopicsBuffer(byte[][] topicsUUID, int topicsCount, List<int> partitionsOffset, 
        List<(string, byte[])> topicsName)
    {
        List<byte[]> topicsBuffer = [];

        byte[] topicUUIDDefault = new byte[16];
        Array.Fill<byte>(topicUUIDDefault, 0);
        byte[] errorCodeBytes = [3, 0];
        for (int i = 0; i < topicsCount; i++)
        {
            byte[] topicUUID = topicsUUID[i];
            byte[] topicBuff;
            Console.WriteLine($"aaa {topicUUID == null}");

            if (topicUUID is not null)
            {
                byte[] partitionArray = MakePartitionBuffer(topicUUID, partitionsOffset);
                topicBuff = [0, 0, .. topicsName[i].Item2, .. topicUUID, 0, .. partitionArray];
            }
            else
            {
                Console.WriteLine("777777777777");
                topicBuff = [.. errorCodeBytes, .. topicsName[i].Item2, .. topicUUIDDefault, 0];
            }
            topicBuff = [.. topicBuff, 0, 0, 13, 248, 0];
            topicsBuffer.Add(topicBuff);
        }

        return ConcatByteArrays(topicsBuffer);
    }

    private (byte valType, int nextIndex) StepForwardAfterValueTypeByte(int startIndex)
    {
        (_, int nextIndex) = Utils.SignedVarint(filedata, startIndex + 1);
        (_, nextIndex) = Utils.SignedVarint(filedata, nextIndex);
        (int keyLength, nextIndex) = Utils.SignedVarint(filedata, nextIndex);
        if (keyLength > 0)
        {
            nextIndex += keyLength;
        }
        (_, nextIndex) = Utils.SignedVarint(filedata, nextIndex);
        byte valueType = filedata[nextIndex + 1];
        return (valueType, nextIndex + 3);
    }

    private static bool CompareArray(byte[] array1, byte[] array2)
    {
        for (int i = 0; i < array1.Length; i++)
        {
            if (array1[i] != array2[i]) return false;
        }
        return true;
    }

    private static byte[] ConcatByteArrays(List<byte[]> list)
    {
        byte[] listLenBytes = Utils.EncodeVarint((uint)list.Count + 1);
        int listBLen = listLenBytes.Length;
        int totalLength = listBLen;

        foreach (var arr in list)
        {
            totalLength += arr.Length;
        }

        byte[] result = new byte[totalLength];
        Buffer.BlockCopy(listLenBytes, 0, result, 0, listBLen);

        int offset = listBLen;
        foreach (var arr in list)
        {
            Buffer.BlockCopy(arr, 0, result, offset, arr.Length);
            offset += arr.Length;
        }
        Console.WriteLine(result.Length);
        return result;
    }


}