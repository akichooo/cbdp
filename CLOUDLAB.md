# Running Lab 2 on CloudLab

Assumes you already have a CloudLab account, have joined the
`labcbdpss26` project, and have uploaded your SSH pubkey to the portal.

---

## 1. Instantiate the experiment

> **Before you instantiate**: book a slot in the class
> reservation sheet at
> <https://docs.google.com/spreadsheets/d/16COqy7575ratIouIQvJHW2Xxx7xdXeceYJ8TrGdmOaY/edit?gid=0#gid=0>
> and try to **terminate within 2 hours**. The class shares a small hardware
> pool; the `ny_taxi` dataset persists across experiments, so your
> next slot will have no high setup overhead.

1. Log into <https://www.cloudlab.us/>.
2. **Experiments → Start Experiment → Change Profile** and pick
   **`lab2`** from the `labcbdpss26` project. The profile handles
   the following for you:
    - 4 × `c6525-25g` nodes on a shared 25 GbE experiment LAN.
    - Ubuntu 24.04 with `build-essential`, `cmake`, `libcurl` pre-installed.
    - Per-experiment geni key seeded into every user's `~/.ssh/` at boot,
      so `ssh node3` from node0 works without agent forwarding.
    - The full 2025 NYC TLC dataset mounted **read-only at `/mnt/taxi`**
      on every node, with ready-to-use filelists
      (`filelist_tiny.csv`, `filelist.csv`, `filelist_large.csv`,
      `filelist_full.csv`).
3. **Cluster**: CloudLab Utah. **Project**: `labcbdpss26`.
4. Click **Finish**. Provisioning takes ~5–10 minutes; wait for
   **Ready** in the status page.


## 2. Log into node0

Copy node0's SSH command from the **List View** tab and add `-A` so
your laptop's agent is forwarded through.

```bash
ssh -A username@<node0-public-hostname>
```

Short names `node0`, `node1`, … resolve to the 10.10 experiment-net
addresses via `/etc/hosts` on every node.

## 3. Verify cross-node SSH

The profile seeded a shared `geni-get` keypair into every user's
`~/.ssh/` at boot, so node-to-node SSH works by default:

```bash
ssh node1 hostname          # should print 'node1'
```

## 4. Verify you're on the 25 GbE fabric

On this profile, `node0`, `node1`, ... in `/etc/hosts` resolve to
the 10.10 experiment-net addresses, so hostnames are safe to use
everywhere below. Confirm:

    getent hosts node0 | awk '{print $1}'   # expect 10.10.x.y, not 128.x.x.x
    ethtool $(ip -4 -br addr show | awk '/10\.10\./ {print $1; exit}') | grep -i speed
    # Speed: 25000Mb/s

## 5. Clone and build the lab on every node

Build deps (`build-essential`, `cmake`, `libcurl4-openssl-dev`) are
pre-installed by the profile, so each node just needs to clone and
build.

The `-A` flag forwards your laptop's agent so git reaches GitLab
from each node. The `ssh-keyscan` line pre-trusts GitLab's host
key.

```bash
REPO=git@gitlab.db.in.tum.de:praktikum-cloud-based-data-processing/lab-2-distributed-shuffle.git
BRANCH=main      # or: whichever branch you want

for i in $(seq 0 3); do      # adjust upper bound to num_nodes - 1
  ssh -n -A -o BatchMode=yes node$i \
    "ssh-keyscan -H gitlab.db.in.tum.de >> ~/.ssh/known_hosts 2>/dev/null
     rm -rf ~/lab2 &&
     git clone --branch $BRANCH $REPO ~/lab2 &&
     cd ~/lab2 && cmake -B build -DCMAKE_BUILD_TYPE=Release >/dev/null &&
     cmake --build build -j\$(nproc) >/dev/null &&
     echo 'node$i built'" &
done
wait
```

## 6. Run the distributed pipeline

```bash
cd ~/lab2
./build/coordinator --port 8080 --workers 3 --shards 64 \
    --filelist file:///mnt/taxi/filelist_tiny.csv \
    > /tmp/coord.log 2>&1 &
COORD_PID=$!
sleep 1      # let the coordinator bind :8080 before workers connect

for i in $(seq 1 3); do      # adjust upper bound to num_nodes - 1
  ssh -n -o BatchMode=yes node$i \
    "cd ~/lab2 && ./build/worker \
       --host node0 --port 8080 --id worker-$i \
       --shuffle-mode peer --shuffle-dir /tmp/shuffle-$i \
       --peer-host node$i --peer-port 9090 \
       > /tmp/worker-$i.log 2>&1" &
done

wait $COORD_PID
tail -40 /tmp/coord.log
```

Start with **`filelist_tiny.csv`** (4 partitions, ~40 MB) to prove
the pipeline works, then rerun with **`filelist.csv`** (~4 GB),
**`filelist_large.csv`** (~15 GB), and **`filelist_full.csv`** (~40 GB).

## 7. `local`-mode shuffle via node0 NFS (comparison run)

The Deliverables section of Lab 2 asks for a `local` vs. `peer`
comparison. `peer` is what §6 ran, where workers exchange shards directly
over TCP, no shared filesystem anywhere. For the `local` row, switch
`--shuffle-mode` to `local`, which requires a shared `--shuffle-dir`
visible to every worker. CloudLab has no shared filesystem
on the 25 GbE fabric, so turn **node0 into a small NFS server** and
point every worker's `--shuffle-dir` at it.


## 8. Input locality

For the report's *"where does the time go?"* analysis, run §6 three
times with three different input paths and compare map/merge/total:

- **HTTP from TUM**: the original Lab 1 path,
  `https://db.in.tum.de/teaching/ss26/cbdp-lab/data/filelist.csv`.
  Server-bound, goes through the 1 GbE control NIC.
- **iSCSI ltdataset**: `file:///mnt/taxi/filelist.csv`, the §6
  default. Remote but on the 25 GbE fabric; all nodes share one
  storage server's outbound link.
- **Local NVMe**: pre-stage the partitions onto every worker's
  own `/tmp/nyc/partitions/`, rewrite the filelist as
  `file:///tmp/nyc/partitions/...`, rerun §6. 

---

## Do's and don'ts

### Do

- Use the 10.10.x.y experiment-net IPs for all inter-node traffic.
- Use `geni-get key` for cross-node SSH (don't copy private keys around).
- Stash anything worth keeping under `/proj/labcbdpss26-PG0/` or
  back on your laptop before terminating.

### Don't

- **Don't** bind services to `0.0.0.0` and push heavy traffic as it exposes
  you on the control net.
- **Don't** use the full DNS names (`nodeN.expname.labcbdpss26-PG0.utah.cloudlab.us`)
  in your code, as they resolve to the control net.
- **Don't** use `/proj/.../` as your shuffle directory. It's NFS over
  1 GbE control network, will affect your performance numbers and CloudLab might terminate your experiment.
- **Don't** leave nodes idle; release them when you're done.