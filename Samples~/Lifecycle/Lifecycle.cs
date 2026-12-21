using System;
using System.Diagnostics;
using System.Net;
using System.Threading;
using SyncShoal;

sealed class Beacon : ISyncTarget<byte>
{
    public byte X;
    public int Spawns, Updates, Despawns;
    public byte Capture() => X;
    public void OnSpawn() => Spawns++;
    public void Apply(byte x) { X = x; Updates++; }
    public void OnDespawn() => Despawns++;
}

static class Lifecycle
{
    static void Main()
    {
        using var receiver = new UdpChannel(0);
        using var sender = new UdpChannel(IPAddress.Loopback, receiver.Port);
        var source = new Beacon();
        var view = new Beacon();
        var replica = new Replica<byte>(view);

        // One implicit object ID. Each field fits in one byte for this short trace.
        byte[] Snapshot(byte generation, byte tick, byte x)
        {
            source.X = x;
            return new byte[] { 1, generation, tick, source.Capture() };
        }
        byte[] Remove(byte generation, byte tick) => new byte[] { 0, generation, tick, 0 };

        void Deliver(string label, byte[] packet, bool expected, bool visible, byte x)
        {
            sender.Send(packet);
            var timer = Stopwatch.StartNew();
            byte[] data;
            IPEndPoint peer;
            while (!receiver.TryReceive(out data, out peer))
            {
                if (timer.ElapsedMilliseconds >= 2000)
                    throw new TimeoutException(label);
                Thread.Sleep(1);
            }
            if (peer.Port != sender.Port || data.Length != 4 || data[0] > 1)
                throw new InvalidOperationException("Unexpected datagram");
            bool accepted = data[0] == 1
                ? replica.Receive(data[1], data[2], data[3])
                : replica.Despawn(data[1], data[2]);
            if (accepted != expected || replica.Active != visible || view.X != x)
                throw new InvalidOperationException(label);
            Console.WriteLine($"{label,-24} {(accepted ? "apply" : "ignore"),6}  " +
                              (replica.Active ? $"x={view.X}" : "hidden"));
        }

        Deliver("spawn", Snapshot(0, 0, 10), true, true, 10);
        var late = Snapshot(0, 1, 11);
        Deliver("move", Snapshot(0, 2, 12), true, true, 12);
        Deliver("late move", late, false, true, 12);
        var final = Snapshot(0, 3, 13);
        Deliver("despawn", Remove(0, 4), true, false, 12);
        Deliver("move after removal", final, false, false, 12);
        var delayedSpawn = Snapshot(1, 0, 20);
        Deliver("remove before spawn", Remove(1, 1), true, false, 12);
        Deliver("delayed spawn", delayedSpawn, false, false, 12);
        Deliver("reuse ID", Snapshot(2, 0, 30), true, true, 30);
        Deliver("old removal", Remove(1, 1), false, true, 30);
        Deliver("replace live object", Snapshot(3, 0, 40), true, true, 40);
        Deliver("cleanup", Remove(3, 1), true, false, 40);
        if (view.Spawns != 3 || view.Updates != 4 || view.Despawns != 3)
            throw new InvalidOperationException("Unexpected callback counts");
        Console.WriteLine("PASS: 3 spawns, 4 state applications, 3 despawns");
    }
}
