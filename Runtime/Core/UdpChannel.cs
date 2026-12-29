using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Sockets;

namespace SyncShoal
{
    // Tick-driven IPv4 transport. Call on the simulation thread and bound each receive loop.
    public sealed class UdpChannel : IDisposable
    {
        // Stop after this many error reports so one call cannot stall a simulation tick.
        const int MaxReportsPerReceive = 64;
        const int SendAttempts = 2;

        readonly UdpClient socket;

        // Reports that a destination port was closed. One report does not mean the peer left the session.
        public int Unreachable { get; private set; }

        public int Port => ((IPEndPoint)socket.Client.LocalEndPoint).Port;

        public UdpChannel(int port, bool lan = false)
        {
            socket = new UdpClient(new IPEndPoint(lan ? IPAddress.Any : IPAddress.Loopback, port));
        }

        public UdpChannel(IPAddress server, int port)
        {
            socket = new UdpClient(AddressFamily.InterNetwork);
            try
            {
                socket.Connect(server, port);
            }
            catch
            {
                socket.Close();
                throw;
            }
        }

        // Skip reports about earlier sends. A closed peer must not hide datagrams from the others.
        public bool TryReceive(out byte[] bytes, out IPEndPoint sender)
        {
            for (var reports = 0; reports < MaxReportsPerReceive; reports++)
            {
                sender = null;
                if (!socket.Client.Poll(0, SelectMode.SelectRead))
                {
                    break;
                }
                try
                {
                    bytes = socket.Receive(ref sender);
                    return true;
                }
                catch (SocketException error) when (IsUnreachable(error))
                {
                    Unreachable++;
                }
            }
            sender = null;
            bytes = null;
            return false;
        }

        public void Send(byte[] bytes) => Transmit(bytes, null);
        public void Send(byte[] bytes, IPEndPoint peer) => Transmit(bytes, peer);

        // A pending report makes the system refuse the next send. Clear it and send that datagram again.
        void Transmit(byte[] bytes, IPEndPoint peer)
        {
            for (var attempt = 0; attempt < SendAttempts; attempt++)
            {
                try
                {
                    socket.Send(bytes, bytes.Length, peer);
                    return;
                }
                catch (SocketException error) when (IsUnreachable(error))
                {
                    Unreachable++;
                }
            }
        }

        // Windows reports a reset. Linux and macOS report a refused connection.
        static bool IsUnreachable(SocketException error)
        {
            return error.SocketErrorCode == SocketError.ConnectionReset ||
                   error.SocketErrorCode == SocketError.ConnectionRefused;
        }

        public void Dispose() => socket.Close();
    }

    // Tick-based delay simulator. The caller transfers ownership of the byte array until delivery.
    public sealed class PacketDelay
    {
        struct Packet
        {
            public int Enqueued, Due;
            public byte[] Data;
        }
        readonly Queue<Packet> packets = new Queue<Packet>();
        // Small simulation windows only. Keep earliest arrivals at the end for cheap removal.
        readonly List<Packet> scheduled;
        readonly Random random;
        public int Dropped { get; private set; }
        public int Duplicated { get; private set; }
        int burstStart;
        long burstEnd;

        public bool Connected { get; private set; } = true;

        // A hard disconnect discards every queued copy, including delayed duplicates.
        // Keep burst timing, cumulative diagnostics and the seeded random stream intact.
        public void SetConnected(bool connected)
        {
            Connected = connected;
            if (connected) return;
            Dropped += scheduled == null ? packets.Count : scheduled.Count;
            packets.Clear();
            scheduled?.Clear();
        }

        // Replace the loss window. Already scheduled datagrams remain in flight.
        public void SetLossBurst(int firstTick, int durationTicks)
        {
            if (durationTicks < 0)
                throw new ArgumentOutOfRangeException(nameof(durationTicks));
            burstStart = firstTick;
            burstEnd = (long)firstTick + durationTicks;
        }

        public bool InLossBurst(int tick) => tick >= burstStart && tick < burstEnd;

        public PacketDelay(Random random) : this(random, false) {}

        public PacketDelay(Random random, bool allowReordering)
        {
            this.random = random ?? throw new ArgumentNullException(nameof(random));
            if (allowReordering) scheduled = new List<Packet>();
        }

        public void Enqueue(byte[] data, int tick, int delay, double loss)
        {
            Enqueue(data, tick, delay, delay, loss);
        }

        // Draw a uniform delay from the inclusive range after simulating packet loss.
        public void Enqueue(byte[] data, int tick, int minimumDelay, int maximumDelay, double loss)
        {
            Enqueue(data, tick, minimumDelay, maximumDelay, loss, 0);
        }

        // Duplicate surviving packets once at the same due tick. Zero preserves old seeded traces.
        public void Enqueue(byte[] data, int tick, int minimumDelay, int maximumDelay, double loss,
                            double duplicateChance)
        {
            if (!(duplicateChance >= 0 && duplicateChance <= 1))
                throw new ArgumentOutOfRangeException(nameof(duplicateChance));
            if (data == null)
                throw new ArgumentNullException(nameof(data));
            if (minimumDelay < 0)
                throw new ArgumentOutOfRangeException(nameof(minimumDelay));
            if (maximumDelay < minimumDelay || maximumDelay > int.MaxValue - (long)tick)
                throw new ArgumentOutOfRangeException(nameof(maximumDelay));
            if (!(loss >= 0 && loss <= 1))
                throw new ArgumentOutOfRangeException(nameof(loss));
            if (!Connected || InLossBurst(tick) || (loss > 0 && random.NextDouble() < loss))
            {
                Dropped++;
                return;
            }
            int delay = minimumDelay;
            if (minimumDelay != maximumDelay)
                delay += (int)(random.NextDouble() * (maximumDelay - minimumDelay + 1.0));
            var packet = new Packet { Enqueued = tick, Due = checked(tick + delay), Data = data };
            Schedule(packet);
            if (duplicateChance > 0 && random.NextDouble() < duplicateChance)
            {
                packet.Data = (byte[])data.Clone();
                Schedule(packet);
                Duplicated++;
            }
        }

        void Schedule(Packet packet)
        {
            if (scheduled == null)
            {
                packets.Enqueue(packet);
                return;
            }
            int index = scheduled.Count;
            while (index > 0 && scheduled[index - 1].Due <= packet.Due) index--;
            scheduled.Insert(index, packet);
        }

        public bool TryTake(int tick, out byte[] data)
        {
            return TryTake(tick, out data, out _);
        }

        // Include time spent behind earlier FIFO entries and waiting for the caller to poll.
        public bool TryTake(int tick, out byte[] data, out long queuedTicks)
        {
            data = null;
            queuedTicks = 0;
            Packet packet;
            if (scheduled != null)
            {
                int last = scheduled.Count - 1;
                if (last < 0 || scheduled[last].Due > tick) return false;
                packet = scheduled[last];
                scheduled.RemoveAt(last);
            }
            else
            {
                if (packets.Count == 0 || packets.Peek().Due > tick) return false;
                packet = packets.Dequeue();
            }
            data = packet.Data;
            queuedTicks = (long)tick - packet.Enqueued;
            return true;
        }
    }
}
