# 0.11.0

Record timed disconnect and reconnect boundaries in PacketDelay traces, including idle links. The original untimed overload keeps its packet-only behavior.

# 0.10.0

Add bounded PacketDelay tracing for scheduling, copies, delivery, loss reasons and disconnect flushes. Recording is disabled by default.

# 0.9.0

Expose elapsed queue ticks per delivered datagram through a TryTake overload. Existing callers retain their original API and seeded timing.

# 0.8.0

Simulate a hard disconnect in PacketDelay. Flush delayed packets and copies, count drops and resume without replaying old traffic.

# 0.7.0

Add seeded packet duplication after loss and jitter, with independent payloads and a cumulative copy counter for both queue modes.

# 0.6.2

Restore the visual on re-enable when SyncPose receives updates through ReplicaRouter. Cover routed checkpoints, removals while hidden and object ID reuse.

# 0.6.1

SyncPose keeps tracking updates while disabled and shows the latest pose when enabled again. Previously an object that had stopped moving stayed invisible, because resent updates carry the same tick. Add editor-free checks for the component.

# 0.6.0

Keep receiving and sending after a peer closes its port. UdpChannel now counts these system reports in Unreachable instead of throwing SocketException, which could hide waiting datagrams or drop the next send. Other network errors still throw.

# 0.5.0

Schedule deterministic bursts of packet loss by simulation tick. Preserve in-flight packets and expose the active window to diagnostics.

# 0.4.0

Add inclusive random delay ranges and opt-in delivery by due tick. Preserve FIFO by default and send order for ties. Include a seeded loss and jitter trace test.

# 0.3.0

Add per-object checkpoints for late joins and lost despawns. Restoring an update checks ownership, generation and tick. Keep immutable state until replacement or removal.

# 0.2.0

Add ReplicaRouter<T> for session-scoped object IDs with fixed owners. Unknown IDs and foreign updates or removals leave replica clocks untouched. Include the UDP lifecycle example with a second sender under Samples~.

# 0.1.0

First extraction from Koi Rush c6f4b49. Includes tick-based transport helpers, prediction replay, interpolation, per-object lifecycle ordering, and a Unity pose receiver. The wire format stays in the consumer.
