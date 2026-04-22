#pragma once

#include "common/protocol.h"

#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

namespace cbdp {

// Shuffle storage. Map phase writes one partial per (shard_id, worker_id);
// merge phase reads every partial for a shard_id. Two backends, selected
// at runtime with --shuffle-mode: `local` (shared directory, every worker
// reads/writes the same path) and `peer` (each worker owns its partials
// locally and serves them over TCP to other workers).

class Storage {
public:
    virtual ~Storage() = default;

    // Called during the map phase by the worker that produced the partial.
    virtual void write_shard(
        int shard_id, const std::string& worker_id,
        const std::unordered_map<std::string, uint64_t>& counts) = 0;

    // Called during the merge phase by the worker assigned to shard_id.
    // Returns one map per contributing worker (including self).
    virtual std::vector<std::unordered_map<std::string, uint64_t>>
        read_shard(int shard_id) = 0;

    // Drop everything from a previous run. Safe to call before map phase.
    virtual void clear() = 0;
};

// ---------------------------------------------------------------------------
// LocalDirStorage: shared-filesystem backend.
// ---------------------------------------------------------------------------

class LocalDirStorage : public Storage {
public:
    explicit LocalDirStorage(const std::string& base_path);

    void write_shard(
        int shard_id, const std::string& worker_id,
        const std::unordered_map<std::string, uint64_t>& counts) override;

    std::vector<std::unordered_map<std::string, uint64_t>>
        read_shard(int shard_id) override;

    void clear() override;

    const std::string& base_path() const { return base_path_; }

private:
    std::string base_path_;
    std::string shard_dir(int shard_id) const;
    std::string shard_file(int shard_id, const std::string& worker_id) const;
};

// PeerExchange: each worker caches its partials locally and serves them
// over TCP. Call start_server() before MAP_DONE and set_peers() before
// read_shard().

class PeerExchange : public Storage {
public:
    PeerExchange(std::string self_id,
                 std::string local_cache_dir,
                 uint16_t peer_port);
    ~PeerExchange() override;

    // Non-copyable / non-movable.
    PeerExchange(const PeerExchange&) = delete;
    PeerExchange& operator=(const PeerExchange&) = delete;

    // Start listening for SHARD_REQUEST. Call once before MAP_DONE is
    // reported, so late-arriving peers can always reach this server.
    void start_server();

    // Stop the shuffle server. Called on shutdown.
    void stop_server();

    // Record the peer address table received from the coordinator. May
    // include self; self is detected by worker_id and skipped on pulls.
    void set_peers(const std::vector<PeerAddr>& peers);

    // Port this worker listens on (useful if peer_port==0 means "pick any").
    uint16_t bound_port() const;

    // Storage API.
    void write_shard(
        int shard_id, const std::string& worker_id,
        const std::unordered_map<std::string, uint64_t>& counts) override;

    std::vector<std::unordered_map<std::string, uint64_t>>
        read_shard(int shard_id) override;

    void clear() override;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace cbdp
