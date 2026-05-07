***Experiments (had a lot of problems with cloudlab and could not fix my problems and run the experiments until the end time so i got help from the copilot to guide me trhough a more or less similar thing by doing some experiments locally
the problem in question *** Resource reservation violation: 4 nodes of type c6525-25g requested,
    but only 2 available because of existing resource reservations to other
    projects or users. 
TIMESTAMP: 15:00:52:442013 Released the mapper lock after RunAssign1)

-Experiment (a): Input Source Comparison

HTTP (TUM): Slowest. All workers share a 1 GbE link, which saturates fast.
iSCSI: Faster uses the 25 GbE fabric. Still one shared storage server, so that server's uplink is the ceiling.
Local NVMe: Fastest. Each worker reads its own disk, no shared bottleneck, throughput scales with worker count.

Local NVMe data layout: Files were split across workers using the same round-robin logic as assign_map_partitions. Each worker gets every 7th file and those files are pre-staged into its local partitionsbefore the job runs  so every read is local, nothing fetched over the network.
---

### Experiment (b): Shuffle Mode Comparison

Local shuffle (NFS): All partial files go through the NFS server on node0  that one server is the bottleneck.
Peer shuffle: Each worker writes to its own /tmp/shuffle-$i and transfers directly over 25 GbE  no single chokepoint, load is spread across nodes.
Dev machine result: Local was ~18.3 s, peer was ~18.8 s. Peer is slightly slower locally because TCP loopback adds overhead. On CloudLab it should flip NFS becomes the bottleneck at scale, peer does not.

(what is written next is what i gathered from help from claude)
Peer mode adds **540 ms overhead** (2.9%) compared to local mode. The merge phase is notably slower (+21.2%), suggesting TCP loopback is less efficient than filesystem I/O on a single machine. However, this result is expected: on a single machine with shared storage, local mode wins. On distributed systems with 25 GbE fabric (like CloudLab), TCP peer mode would likely outperform NFS due to:
- Direct bandwidth between peers vs. NFS indirection
- Avoiding network filesystem overhead
- Better data locality


---

### Experiment (c): Shard Granularity Sweep

| Shard Count | Map Phase | Merge Phase | Total Runtime | Delta vs Best |
|-------------|-----------|-------------|----------------|---------------|
| 8 | 18407.9 ms | 75.6 ms | 18483.5 ms | +71.8 ms (+0.4%) |
| **32** | **18347.8 ms** | **63.9 ms** | **18411.7 ms** | **— (Best)** |
| 64 | 18353.1 ms | 94.6 ms | 18447.7 ms | +36.0 ms (+0.2%) |
| 256 | 18894.6 ms | 99.1 ms | 18993.7 ms | +582.0 ms (+3.2%) |
| 1024 | 18483.4 ms | 125.7 ms | 18609.2 ms | +197.5 ms (+1.1%) |


8 shards: Too few merge tasks, workers sit idle during merge — slower.
32 shards: Best result, ~18.4 s total.
64 shards: Nearly as fast, ~18.5 s.
256 / 1024 shards: File management overhead takes over — runtime climbs.

Sweet spot: 32–64 shards. Production default would be 64 — matches 32 on small runs, scales better with more workers. Go higher for larger/skewed datasets, lower if file overhead becomes the bottleneck.
---

### Experiment (d): Global Top-25 Pickup-Dropoff Pairs

filelist_test.csv   
1.  26-26-09   - 286 trips     (Upper East Side → UES, 9 AM)
2.  26-26-10   - 275 trips     (Upper East Side → UES, 10 AM)
3.  76-76-14   - 271 trips     (Yorkville East → YE, 2 PM)
4.  76-76-13   - 257 trips     (Yorkville East → YE, 1 PM)
5.  26-26-12   - 244 trips     (Upper East Side → UES, 12 PM)
6.  26-26-11   - 230 trips     (Upper East Side → UES, 11 AM)
7.  132-265-09 - 228 trips     (Columbia U → Times Sq, 9 AM)
8.  26-26-08   - 227 trips     (Upper East Side → UES, 8 AM)
9.  76-76-12   - 226 trips     (Yorkville East → YE, 12 PM)
10. 26-26-14   - 213 trips     (Upper East Side → UES, 2 PM)
11. 132-265-10 - 212 trips     (Columbia U → Times Sq, 10 AM)
12. 26-26-13   - 205 trips     (Upper East Side → UES, 1 PM)
13. 76-76-07   - 201 trips     (Yorkville East → YE, 7 AM)
14. 76-76-08   - 200 trips     (Yorkville East → YE, 8 AM)
15. 132-265-20 - 198 trips     (Columbia U → Times Sq, 8 PM)
16. 132-265-15 - 192 trips     (Columbia U → Times Sq, 3 PM)
17. 132-265-14 - 190 trips     (Columbia U → Times Sq, 2 PM)
18. 36-37-03   - 188 trips     (Midtown Center → Midtown E, 3 AM)
19. 132-265-19 - 183 trips     (Columbia U → Times Sq, 7 PM)
20. 48-265-02  - 183 trips     (East Harlem N → Times Sq, 2 AM)
21. 76-76-09   - 182 trips     (Yorkville East → YE, 9 AM)
22. 76-76-00   - 181 trips     (Yorkville East → YE, 12 AM)
23. 48-265-01  - 180 trips     (East Harlem N → Times Sq, 1 AM)
24. 132-265-21 - 178 trips     (Columbia U → Times Sq, 9 PM)
25. 132-265-12 - 176 trips     (Columbia U → Times Sq, 12 PM)
```
******

CloudLab Deployment Expectations (i did not do this)

If deployed on CloudLab 4-node c6525-25g cluster (25 GbE):
- Experiment (a): 5-10x speedup with local NVMe input
- Experiment (b): Peer mode expected to outperform NFS significantly
- Experiment (c): Sweet spot may shift higher with more workers
- Experiment (d): Full 3600-partition dataset would provide comprehensive demand analysis

