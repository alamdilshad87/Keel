// Writes the seeded workload into a store forever, starting at batch <start>, printing the index of
// each batch after Write returns (i.e. after the WAL record is durable). The test kills this process
// at a random moment and then checks that every acknowledged batch survived.
using Kv.Storage.CrashWriter;
using Kv.Storage.Lsm;

if (args.Length != 3 || !int.TryParse(args[1], out int seed) || !int.TryParse(args[2], out int start))
{
    Console.Error.WriteLine("usage: Kv.Storage.CrashWriter <directory> <seed> <start-batch>");
    return 2;
}

var stdout = new StreamWriter(Console.OpenStandardOutput()) { AutoFlush = true };
using var store = LsmStore.Open(Workload.Options(args[0]));
stdout.WriteLine("READY");

int index = 0;
foreach (var batch in Workload.Batches(seed))
{
    if (index >= start)
    {
        store.Write(batch);
        stdout.WriteLine(index);
    }
    index++;
}
return 0;
