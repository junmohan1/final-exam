# Fault Tolerance Test

## Cluster Configuration
- Brokers: 3 (kafka1, kafka2, kafka3)
- Topic: sensor-events
- Partitions: 3
- Replication Factor: 3
- min.insync.replicas: 2

## Before Failure (All Brokers Healthy)

| Partition | Leader | Replicas | ISR |
|:---------:|:------:|:--------:|:---:|
| 0 | 2 | 2,3,1 | 2,3,1 |
| 1 | 3 | 3,1,2 | 3,1,2 |
| 2 | 1 | 1,2,3 | 1,2,3 |

## Failure Simulation
Broker 1 was stopped using `docker stop kafka1`.

## After Failure (Broker 1 Down)

| Partition | Leader | Replicas | ISR |
|:---------:|:------:|:--------:|:---:|
| 0 | 2 | 2,3,1 | 2,3 |
| 1 | 3 | 3,1,2 | 3,2 |
| 2 | **2** (was 1) | 1,2,3 | 2,3 |

## Observations
1. **Automatic Leader Re-election:** Partition 2's leader automatically switched from Broker 1 to Broker 2 within seconds. The Raft consensus protocol (KRaft mode) detected the broker failure and promoted the next in-sync replica.
2. **ISR Shrinkage:** Broker 1 was removed from all ISR lists. The remaining ISR size is 2, which still satisfies `min.insync.replicas=2`. The cluster remains fully operational for both reads and writes.
3. **No Data Loss:** All previously produced messages remain accessible through the surviving brokers (2 and 3). The replication factor of 3 ensures that at least 2 copies of every message exist at all times.
4. **Graceful Degradation:** If a second broker were to fail, ISR would drop to 1, violating `min.insync.replicas=2`. At that point, writes would be rejected with `NotEnoughReplicasException` to prevent data loss (CAP trade-off: consistency over availability).

## Recovery
Broker 1 can be restarted with `docker start kafka1`. It will rejoin the Raft quorum, catch up on missed log entries, and re-enter the ISR after full synchronisation.