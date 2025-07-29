
using System.Collections.Concurrent;
using System.Text;

namespace Kafka.ProcessReqData;

class TopicsLogFileReader
{
    private readonly int offsetRecord = 57;
    private readonly byte[] filedata = [];
    private readonly List<(string, byte[])> topicsName;
    public TopicsLogFileReader(string filename, List<(string, byte[])> topics)
    {
        topicsName = topics;
        try
        {
            filedata = File.ReadAllBytes(filename);
            
        }

        catch (Exception e) { 
            Console.Error.WriteLine(e.Message);
        }
    }
    public byte[] MakeTopicsBuffer()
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
                Console
                    .WriteLine(name);
                int topicInd = topicsName.FindIndex(topicname => topicname.Item1 == name);
                if (topicInd != -1)
                {
                    int startIndUUID = nextIndex + nameLength - 1;
                    topicsUUID[topicInd] = filedata[startIndUUID..(startIndUUID + 16)];
                }
            }
            else if (valueType == 3)
            {
                partitionsOffset.Add(nextIndex);
            }
            recordsCount += 1;
            startIndex += recordLength;
        }

        return FinaliseMakeTopicsBuffer(topicsUUID, topicsCount, partitionsOffset);
    }

    private byte[] MakePartitionBuffer(byte[] topicUUID, List<int> partitionOffsets)
    {
        List<byte[]> partitions = [];

        foreach (int offset in partitionOffsets)
        {
            int startUUID = offset + 4;
            int endUUID = startUUID + 16;

            byte[] topicUUIDP = filedata[startUUID..endUUID];
            if (CompareArray(topicUUID, topicUUIDP)) {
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

                byte[] leaderID = filedata[startLeader..endLeader];
                byte[] leaderEpoch = filedata[endLeader..(endLeader + 4)];

                partitions.Add([0, 0, ..partitionIndex, ..leaderID, ..leaderEpoch, ..replicaNodes, ..ISRNodes, 1, 1, 1, 0]);
            }
        }
        return ConcatByteArrays(partitions);
    }

    private byte[] FinaliseMakeTopicsBuffer(byte[][] topicsUUID, int topicsCount, List<int> partitionsOffset)
    {
        List<byte[]> topicsBuffer = [];

        byte[] topicUUIDDefault = new byte[16];
        Array.Fill<byte>(topicUUIDDefault, 0);
        byte[] errorCodeBytes = [0, 3];
        for (int i = 0; i < topicsCount; i++)
        {
            byte[] topicUUID = topicsUUID[i];
            byte[] topicBuff;
            if (topicUUID is not null)
            {
                byte[] partitionArray = MakePartitionBuffer(topicUUID, partitionsOffset);
                topicBuff = [0, 0, .. topicsName[i].Item2, .. topicUUID, 0, .. partitionArray];
            }
            else
            {
                topicBuff = [.. errorCodeBytes, .. topicsName[i].Item2, .. topicUUIDDefault, 0, 1];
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
        return result;
    }

    public byte[] MakeFetchResponsePartition(byte[] partitionID, byte[] topicUUID)
    {
        int startIndex = offsetRecord + 4;
        int startBatchIndex = 0;
        List<byte[]> records = [];
        int recordsCount = 0;
        bool isTopicIDExist = false;
        bool partitionMatchFound = false;
        int partitionInd = Utils.BytesToInt32(partitionID);
        string topicName = GetTopicName(partitionID);
        string filepath = $"/tmp/kraft-combined-logs/{topicName}-{partitionInd}/00000000000000000000.log";
        byte[] filePartitionData = File.ReadAllBytes(filepath);
        uint recordsLength = Utils.BytesToUInt32(filePartitionData[offsetRecord..startIndex]);
        int dataLength = filePartitionData.Length;

        while (startIndex < dataLength)
        {
            Console.WriteLine($"recordCount {recordsCount} startbatch {startBatchIndex}");
            if (recordsCount == recordsLength)
            {
                if (partitionMatchFound)
                {
                    records.Add(filePartitionData[startBatchIndex..startIndex]);
                    Console.WriteLine($"{startBatchIndex} {recordsCount} {records[0][5]} {records[0][6]} {records[0][7]}");
                }
                startBatchIndex = startIndex;
                startIndex += offsetRecord + 4;
                recordsCount = 0;
                recordsLength = Utils.BytesToUInt32(filePartitionData[(startIndex - 4)..startIndex]);
                partitionMatchFound = false;
            }
            (int recordLength, int startRecordIndex) = Utils.SignedVarint(filePartitionData, startIndex);
            (byte valueType, int nextIndex) = StepForwardAfterValueTypeByte(startRecordIndex);
            if (valueType == 2)
            {
                (int nameLength, nextIndex) = Utils.Varint(filePartitionData, nextIndex);
                int startIndUUID = nextIndex + nameLength - 1;
                if (CompareArray(topicUUID, filePartitionData[startIndUUID..(startIndUUID + 16)]))
                {
                    isTopicIDExist = true;
                }
            }
            else if (valueType == 3)
            {
                int startTopicUUID = nextIndex + 4;
                byte[] topicID = filePartitionData[startTopicUUID..(startTopicUUID + 16)];
                byte[] partitionIndex = filePartitionData[nextIndex..startTopicUUID];
                if (CompareArray(topicID, topicUUID)) {
                    if (CompareArray(partitionIndex, partitionID))
                        partitionMatchFound = true;
                    isTopicIDExist = true;
                }
            }
            recordsCount += 1;
            startIndex = startRecordIndex + recordLength;
        }

        if (partitionMatchFound)
            records.Add(filePartitionData[startBatchIndex..startIndex]);
        byte[] blank24 = new byte[24];
        Array.Fill<byte>(blank24, 0);
        byte[] blank4 = [0, 0, 0, 0];
        if (isTopicIDExist) {
            byte[] recordArrayBytes = ConcatByteArrays(records);
            return [2, .. partitionID, 0, 0, .. blank24, 1, .. blank4, ..recordArrayBytes, 0];
        }
        else
        {
            return [2, .. blank4, 0, 100, .. blank24, 1, .. blank4, 0, 0];
        }
    }

    private string GetTopicName(byte[] topicUUID)
    {
        int dataLength = filedata.Length;
        int startIndex = offsetRecord + 4;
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
                nameLength -= 1;
                int startIndUUID = nextIndex + nameLength;
                if (CompareArray(topicUUID, filedata[startIndUUID..(startIndUUID + 16)]))
                {
                    string name = Encoding.UTF8.GetString(filedata, nextIndex, nameLength);
                    return name;
                }
            }
            recordsCount += 1;
            startIndex += recordLength;
        }
        return "";
    }

}