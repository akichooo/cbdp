#include "common/http.h"
#include "common/networking.h"
#include "common/partitioner.h"
#include "common/protocol.h"
#include "common/storage.h"

#include <algorithm>
#include <iostream>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

using namespace cbdp;

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

struct Config {
    std::string coordinator_host = "localhost";
    uint16_t coordinator_port = 8080;
    std::string worker_id = "worker-1";

    // "local" -> LocalDirStorage (shared filesystem / docker volume)
    // "peer"  -> PeerExchange (shared-nothing, TCP shuffle)
    std::string shuffle_mode = "local";

    std::string shuffle_dir = "./shuffle";  // local mode: shared dir; peer mode: local cache
    std::string peer_host = "localhost";    // advertised to the coordinator
    uint16_t peer_port = 0;                 // 0 = bind an ephemeral port
    int top_k = 25;
};

Config parse_args(int argc, char* argv[]) {
    Config cfg;
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--host" && i + 1 < argc)
            cfg.coordinator_host = argv[++i];
        else if (arg == "--port" && i + 1 < argc)
            cfg.coordinator_port = static_cast<uint16_t>(std::stoi(argv[++i]));
        else if (arg == "--id" && i + 1 < argc)
            cfg.worker_id = argv[++i];
        else if (arg == "--shuffle-mode" && i + 1 < argc)
            cfg.shuffle_mode = argv[++i];
        else if (arg == "--shuffle-dir" && i + 1 < argc)
            cfg.shuffle_dir = argv[++i];
        else if (arg == "--peer-host" && i + 1 < argc)
            cfg.peer_host = argv[++i];
        else if (arg == "--peer-port" && i + 1 < argc)
            cfg.peer_port = static_cast<uint16_t>(std::stoi(argv[++i]));
        else if (arg == "--top-k" && i + 1 < argc)
            cfg.top_k = std::stoi(argv[++i]);
    }
    return cfg;
}

// ---------------------------------------------------------------------------
// TODO 4: map_phase
//
// For every "<PU>-<DO>-<hour>" key in the assigned partitions, combine
// counts locally per shard and write one partial per shard via
// storage.write_shard.
//
// HVFHS CSV columns (0-indexed): col 5 pickup_datetime (YYYY-MM-DD HH:MM:SS),
// col 7 PULocationID, col 8 DOLocationID. fetch_url handles http(s) and file.
// ---------------------------------------------------------------------------
void map_phase(const std::vector<std::string>& partition_urls,
               int num_shards,
               const std::string& worker_id,
               const Partitioner& partitioner,
               Storage& storage) {
    // Local aggregation: shard_id -> (key -> count)
    std::unordered_map<int, std::unordered_map<std::string, uint64_t>> shards;

    for (const auto& url : partition_urls) {
        std::cout << "[" << worker_id << "] Fetching " << url << "\n";
        auto response = fetch_url(url);
        std::string line;
        bool is_header = true;
        while (std::getline(response, line)) {
            if (is_header) {
                is_header = false;
                continue;  // skip header
            }
            if (line.empty() || line.back() == '\r')
                line.pop_back();
            if (line.empty()) continue;

            // Parse CSV: split by comma (simple split, no quoting)
            std::vector<std::string> cols;
            std::stringstream ss(line);
            std::string col;
            while (std::getline(ss, col, ',')) {
                cols.push_back(col);
            }
            if (cols.size() < 9) continue;  // not enough columns

            // Extract fields
            // col 5: pickup_datetime (YYYY-MM-DD HH:MM:SS)
            // col 7: PULocationID
            // col 8: DOLocationID
            std::string datetime = cols[5];
            std::string pu = cols[7];
            std::string do_ = cols[8];

            // Extract hour from datetime
            if (datetime.length() < 13) continue;
            std::string hour = datetime.substr(11, 2);  // HH from HH:MM:SS

            // Form key: PU-DO-hour
            std::string key = pu + "-" + do_ + "-" + hour;

            // Route to shard
            int shard_id = partitioner.shard_of(key, num_shards);
            shards[shard_id][key]++;
        }
    }

    // Write all shards
    for (auto& [shard_id, counts] : shards) {
        storage.write_shard(shard_id, worker_id, counts);
    }
}

// ---------------------------------------------------------------------------
// TODO 5: merge_shard
//
// Sum counts across every partial from storage.read_shard(shard_id) and
// return the top k (key, count) pairs in a MergeResultMsg, sorted desc.
// ---------------------------------------------------------------------------
MergeResultMsg merge_shard(int shard_id, Storage& storage, int k) {
    auto partials = storage.read_shard(shard_id);
    
    // Merge all partials
    std::unordered_map<std::string, uint64_t> merged;
    for (const auto& partial : partials) {
        for (const auto& [key, count] : partial) {
            merged[key] += count;
        }
    }

    // Sort and take top-k
    std::vector<std::pair<std::string, uint64_t>> sorted;
    for (const auto& [key, count] : merged) {
        sorted.push_back({key, count});
    }
    std::sort(sorted.begin(), sorted.end(),
              [](const auto& a, const auto& b) {
                  if (a.second != b.second) {
                      return a.second > b.second;  // desc by count
                  }
                  return a.first < b.first;  // tie-breaker: lexicographic order
              });
    if (static_cast<int>(sorted.size()) > k) {
        sorted.resize(k);
    }

    MergeResultMsg result;
    result.shard_id = shard_id;
    result.top_k = sorted;
    return result;
}

// ---------------------------------------------------------------------------
// Main (provided): wires the two phases and the Storage backend.
// ---------------------------------------------------------------------------

int main(int argc, char* argv[]) {
    CurlGlobalSetup curl_setup;
    auto cfg = parse_args(argc, argv);

    if (cfg.shuffle_mode != "local" && cfg.shuffle_mode != "peer") {
        std::cerr << "[" << cfg.worker_id << "] unknown --shuffle-mode: "
                  << cfg.shuffle_mode << "\n";
        return 2;
    }

    HashPartitioner partitioner;

    // Build the Storage backend.
    std::unique_ptr<Storage> storage;
    PeerExchange* peer_exchange = nullptr;
    if (cfg.shuffle_mode == "peer") {
        auto pe = std::make_unique<PeerExchange>(
            cfg.worker_id, cfg.shuffle_dir, cfg.peer_port);
        pe->start_server();
        cfg.peer_port = pe->bound_port();
        std::cout << "[" << cfg.worker_id << "] peer-exchange server on "
                  << cfg.peer_host << ":" << cfg.peer_port << "\n";
        peer_exchange = pe.get();
        storage = std::move(pe);
    } else {
        storage = std::make_unique<LocalDirStorage>(cfg.shuffle_dir);
    }

    // Connect and register.
    std::cout << "[" << cfg.worker_id << "] Connecting to "
              << cfg.coordinator_host << ":" << cfg.coordinator_port << "...\n";
    auto conn = connect_to(cfg.coordinator_host, cfg.coordinator_port);

    RegisterMsg reg;
    reg.worker_id = cfg.worker_id;
    if (cfg.shuffle_mode == "peer") {
        reg.peer_host = cfg.peer_host;
        reg.peer_port = cfg.peer_port;
    }
    conn.send_message(serialize(reg));
    std::cout << "[" << cfg.worker_id << "] Registered.\n";

    // ========== PHASE 1: MAP ==========
    {
        auto msg = conn.recv_message();
        if (!msg || msg->type != MessageType::ASSIGN_MAP) {
            std::cerr << "[" << cfg.worker_id << "] Expected ASSIGN_MAP.\n";
            return 1;
        }
        auto assign = deserialize_assign_map(msg->payload);
        std::cout << "[" << cfg.worker_id << "] Map phase: "
                  << assign.partition_urls.size() << " partitions, "
                  << assign.num_shards << " shards";
        if (!assign.peers.empty())
            std::cout << ", " << assign.peers.size() << " peers";
        std::cout << ".\n";

        if (peer_exchange) peer_exchange->set_peers(assign.peers);

        map_phase(assign.partition_urls, assign.num_shards,
                  cfg.worker_id, partitioner, *storage);

        conn.send_message(serialize_simple(MessageType::MAP_DONE));
        std::cout << "[" << cfg.worker_id << "] Map phase complete.\n";
    }

    // ========== PHASE 2: MERGE ==========
    {
        auto msg = conn.recv_message();
        if (!msg || msg->type != MessageType::ASSIGN_MERGE) {
            std::cerr << "[" << cfg.worker_id << "] Expected ASSIGN_MERGE.\n";
            return 1;
        }
        auto assign = deserialize_assign_merge(msg->payload);
        std::cout << "[" << cfg.worker_id << "] Merge phase: "
                  << assign.shard_ids.size() << " shards.\n";

        for (int shard_id : assign.shard_ids) {
            auto result = merge_shard(shard_id, *storage, cfg.top_k);
            conn.send_message(serialize(result));
            std::cout << "[" << cfg.worker_id << "] Merged shard " << shard_id
                      << " (" << result.top_k.size() << " entries)\n";
        }

        conn.send_message(serialize_simple(MessageType::WORKER_DONE));
    }

    // Wait for SHUTDOWN, then tear down the peer server (if any).
    auto shutdown = conn.recv_message();
    if (shutdown && shutdown->type == MessageType::SHUTDOWN) {
        std::cout << "[" << cfg.worker_id << "] Shutdown. Exiting.\n";
    }

    if (peer_exchange) peer_exchange->stop_server();
    return 0;
}
