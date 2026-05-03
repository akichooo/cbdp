#include "common/http.h"
#include "common/networking.h"
#include "common/protocol.h"

#include <algorithm>
#include <chrono>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using namespace cbdp;

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

struct Config {
    uint16_t port = 8080;
    int num_workers = 2;
    int num_shards = 8;     // R: number of shuffle shards
    int top_k = 25;
    std::string filelist_url =
        "https://db.in.tum.de/teaching/ss26/cbdp-lab/data/filelist_test.csv";
};

Config parse_args(int argc, char* argv[]) {
    Config cfg;
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--port" && i + 1 < argc)
            cfg.port = static_cast<uint16_t>(std::stoi(argv[++i]));
        else if (arg == "--workers" && i + 1 < argc)
            cfg.num_workers = std::stoi(argv[++i]);
        else if (arg == "--shards" && i + 1 < argc)
            cfg.num_shards = std::stoi(argv[++i]);
        else if (arg == "--top-k" && i + 1 < argc)
            cfg.top_k = std::stoi(argv[++i]);
        else if (arg == "--filelist" && i + 1 < argc)
            cfg.filelist_url = argv[++i];
    }
    return cfg;
}

// ---------------------------------------------------------------------------
// Per-worker handle held by the coordinator.
// ---------------------------------------------------------------------------

struct WorkerHandle {
    Connection conn;
    std::string worker_id;
    std::string peer_host;
    uint16_t    peer_port = 0;
};

// ---------------------------------------------------------------------------
// TODO 1: assign_map_partitions
//
// Return num_workers vectors that partition `partitions`, deterministically.
// ---------------------------------------------------------------------------
std::vector<std::vector<std::string>> assign_map_partitions(
    const std::vector<std::string>& partitions, int num_workers) {
    std::vector<std::vector<std::string>> result(num_workers);
    for (size_t i = 0; i < partitions.size(); ++i) {
        result[i % num_workers].push_back(partitions[i]);
    }
    return result;
}

// ---------------------------------------------------------------------------
// TODO 2: assign_merge_shards
//
// Return num_workers vectors that partition [0, num_shards), deterministically.
// ---------------------------------------------------------------------------
std::vector<std::vector<int>> assign_merge_shards(int num_shards, int num_workers) {
    std::vector<std::vector<int>> result(num_workers);
    for (int i = 0; i < num_shards; ++i) {
        result[i % num_workers].push_back(i);
    }
    return result;
}

// ---------------------------------------------------------------------------
// TODO 3: merge_global_topk
//
// Each input is one shard's local top-K. Keys are disjoint across inputs
// (map phase hashes each key into exactly one shard). Return the k pairs
// with the largest counts, desc.
// ---------------------------------------------------------------------------
std::vector<std::pair<std::string, uint64_t>> merge_global_topk(
    const std::vector<MergeResultMsg>& shard_results, int k) {
    std::vector<std::pair<std::string, uint64_t>> all_pairs;
    for (const auto& sr : shard_results) {
        for (const auto& p : sr.top_k) {
            all_pairs.push_back(p);
        }
    }
    std::sort(all_pairs.begin(), all_pairs.end(),
              [](const auto& a, const auto& b) {
                  if (a.second != b.second) {
                      return a.second > b.second;  // desc by count
                  }
                  return a.first < b.first;  // tie-breaker: lexicographic order
              });
    if (static_cast<int>(all_pairs.size()) > k) {
        all_pairs.resize(k);
    }
    return all_pairs;
}

// ---------------------------------------------------------------------------
// Phase orchestration (provided).
// ---------------------------------------------------------------------------

// Wait for MAP_DONE from one worker.
static void await_map_done(WorkerHandle& w) {
    while (true) {
        auto msg = w.conn.recv_message();
        if (!msg) {
            throw std::runtime_error("worker " + w.worker_id +
                                     " disconnected during map phase");
        }
        if (msg->type == MessageType::MAP_DONE) return;
    }
}

// Collect MERGE_RESULT messages from one worker until WORKER_DONE.
static std::vector<MergeResultMsg> collect_merge_results(WorkerHandle& w) {
    std::vector<MergeResultMsg> results;
    while (true) {
        auto msg = w.conn.recv_message();
        if (!msg) {
            throw std::runtime_error("worker " + w.worker_id +
                                     " disconnected during merge phase");
        }
        if (msg->type == MessageType::MERGE_RESULT) {
            results.push_back(deserialize_merge_result(msg->payload));
        } else if (msg->type == MessageType::WORKER_DONE) {
            return results;
        }
    }
}

int main(int argc, char* argv[]) {
    CurlGlobalSetup curl_setup;
    auto cfg = parse_args(argc, argv);

    std::cout << "[coordinator] Fetching filelist: " << cfg.filelist_url << "\n";
    std::vector<std::string> partitions;
    try {
        partitions = fetch_filelist(cfg.filelist_url);
    } catch (const std::exception& e) {
        std::cerr << "[coordinator] Failed to fetch filelist: " << e.what() << "\n";
        return 1;
    }
    if (partitions.empty()) {
        std::cerr << "[coordinator] Filelist is empty. Exiting.\n";
        return 1;
    }
    std::cout << "[coordinator] Got " << partitions.size() << " partition URLs, "
              << cfg.num_shards << " shuffle shards, "
              << cfg.num_workers << " workers.\n";

    auto map_assignments = assign_map_partitions(partitions, cfg.num_workers);
    auto merge_assignments = assign_merge_shards(cfg.num_shards, cfg.num_workers);

    // Accept worker connections.
    Server server(cfg.port);
    std::cout << "[coordinator] Listening on port " << cfg.port
              << " for " << cfg.num_workers << " workers...\n";

    std::vector<WorkerHandle> workers(cfg.num_workers);
    for (int i = 0; i < cfg.num_workers; ++i) {
        workers[i].conn = server.accept_connection();
    }

    // Collect REGISTER from all workers before sending any ASSIGN_MAP.
    // The peer address table can only be built once everyone has registered.
    std::vector<PeerAddr> peers;
    for (int i = 0; i < cfg.num_workers; ++i) {
        auto msg = workers[i].conn.recv_message();
        if (!msg || msg->type != MessageType::REGISTER) {
            std::cerr << "[coordinator] Expected REGISTER, got something else.\n";
            return 1;
        }
        auto reg = deserialize_register(msg->payload);
        workers[i].worker_id = reg.worker_id;
        workers[i].peer_host = reg.peer_host;
        workers[i].peer_port = reg.peer_port;
        std::cout << "[coordinator] Worker registered: " << reg.worker_id;
        if (reg.peer_port != 0) {
            std::cout << " (peer @ " << reg.peer_host << ":" << reg.peer_port << ")";
            peers.push_back({reg.worker_id, reg.peer_host, reg.peer_port});
        }
        std::cout << "\n";
    }

    auto t0 = std::chrono::steady_clock::now();

    // ========== PHASE 1: MAP ==========
    std::cout << "\n===== Phase 1: Map =====\n";
    for (int i = 0; i < cfg.num_workers; ++i) {
        AssignMapMsg msg;
        msg.partition_urls = map_assignments[i];
        msg.num_shards = cfg.num_shards;
        msg.peers = peers;  // empty in local mode
        workers[i].conn.send_message(serialize(msg));
        std::cout << "[coordinator] Assigned " << msg.partition_urls.size()
                  << " partitions to " << workers[i].worker_id << "\n";
    }

    {
        std::vector<std::thread> threads;
        for (int i = 0; i < cfg.num_workers; ++i) {
            threads.emplace_back([&, i]() {
                await_map_done(workers[i]);
                std::cout << "[coordinator] " << workers[i].worker_id
                          << " map phase done.\n";
            });
        }
        for (auto& t : threads) t.join();
    }

    auto t1 = std::chrono::steady_clock::now();

    // ========== PHASE 2: MERGE ==========
    std::cout << "\n===== Phase 2: Merge =====\n";
    std::vector<MergeResultMsg> all_shard_results;
    std::mutex results_mu;

    for (int i = 0; i < cfg.num_workers; ++i) {
        AssignMergeMsg msg{merge_assignments[i]};
        workers[i].conn.send_message(serialize(msg));
        std::cout << "[coordinator] Assigned " << merge_assignments[i].size()
                  << " shards to " << workers[i].worker_id << "\n";
    }

    {
        std::vector<std::thread> threads;
        for (int i = 0; i < cfg.num_workers; ++i) {
            threads.emplace_back([&, i]() {
                auto results = collect_merge_results(workers[i]);
                std::lock_guard<std::mutex> lock(results_mu);
                all_shard_results.insert(all_shard_results.end(),
                    std::make_move_iterator(results.begin()),
                    std::make_move_iterator(results.end()));
            });
        }
        for (auto& t : threads) t.join();
    }

    auto t2 = std::chrono::steady_clock::now();

    // ========== GLOBAL TOP-K ==========
    auto global_top = merge_global_topk(all_shard_results, cfg.top_k);

    // Shut everyone down.
    for (auto& w : workers) {
        w.conn.send_message(serialize_simple(MessageType::SHUTDOWN));
    }

    double map_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    double merge_ms = std::chrono::duration<double, std::milli>(t2 - t1).count();
    double total_ms = std::chrono::duration<double, std::milli>(t2 - t0).count();

    std::cout << "\n========== Global Top-" << cfg.top_k
              << " Pickup-Dropoff Pairs ==========\n";
    for (size_t i = 0; i < global_top.size(); ++i) {
        std::cout << (i + 1) << ". " << global_top[i].first
                  << " - " << global_top[i].second << " trips\n";
    }
    std::cout << "===========================================\n";
    std::cout << "Shards produced: " << cfg.num_shards
              << ", merge results received: " << all_shard_results.size() << "\n";
    std::cout << "Map phase:   " << map_ms << " ms\n";
    std::cout << "Merge phase: " << merge_ms << " ms\n";
    std::cout << "Total:       " << total_ms << " ms\n";

    return 0;
}
