#include "common/storage.h"

#include "common/networking.h"
#include "common/protocol.h"

#include <atomic>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace cbdp {
namespace fs = std::filesystem;

// ---------------------------------------------------------------------------
// PeerExchange::Impl
//
// The producer side is intentionally the same file layout as
// LocalDirStorage (one .dat per shard), so the same serialize_counts
// helper works for both on-disk and on-wire bytes. The difference is
// that merge workers never read peer .dat files off a shared disk; they
// request them from each peer over TCP.
// ---------------------------------------------------------------------------

struct PeerExchange::Impl {
    std::string self_id;
    std::string cache_dir;
    uint16_t requested_port;

    std::vector<PeerAddr> peers;

    std::unique_ptr<Server> server;
    std::thread server_thread;
    std::atomic<bool> stopping{false};
    uint16_t bound_port = 0;

    std::string shard_dir(int shard_id) const {
        std::ostringstream ss;
        ss << cache_dir << "/shard_" << std::setw(4)
           << std::setfill('0') << shard_id;
        return ss.str();
    }

    std::string local_shard_file(int shard_id) const {
        return shard_dir(shard_id) + "/" + self_id + ".dat";
    }

    std::unordered_map<std::string, uint64_t>
    read_local_partial(int shard_id) const {
        auto path = local_shard_file(shard_id);
        std::ifstream in(path, std::ios::binary);
        if (!in) return {};
        std::vector<uint8_t> data(
            (std::istreambuf_iterator<char>(in)),
             std::istreambuf_iterator<char>());
        return deserialize_counts(data);
    }

    // ---- Shuffle server ----

    void handle_peer_connection(Connection conn) {
        try {
            while (true) {
                auto msg = conn.recv_message();
                if (!msg) return;
                if (msg->type != MessageType::SHARD_REQUEST) return;

                auto req = deserialize_shard_request(msg->payload);
                auto partial = read_local_partial(req.shard_id);
                auto payload = serialize_counts(partial);
                conn.send_message(
                    wrap_message(MessageType::SHARD_RESPONSE, payload));
            }
        } catch (const std::exception& e) {
            std::cerr << "[" << self_id << "] peer-server: "
                      << e.what() << "\n";
        }
    }

    void server_loop() {
        while (!stopping.load()) {
            try {
                Connection conn = server->accept_connection();
                std::thread(&Impl::handle_peer_connection,
                            this, std::move(conn)).detach();
            } catch (const std::exception&) {
                // Expected during shutdown when the listening fd closes.
                if (stopping.load()) return;
                throw;
            }
        }
    }

    // ---- Consumer side ----

    std::unordered_map<std::string, uint64_t>
    pull_remote_partial(const PeerAddr& peer, int shard_id) const {
        auto conn = connect_to(peer.host, peer.port);
        conn.send_message(serialize(ShardRequestMsg{shard_id}));

        auto resp = conn.recv_message();
        if (!resp) {
            throw std::runtime_error("peer " + peer.worker_id +
                                     " closed before SHARD_RESPONSE");
        }
        if (resp->type != MessageType::SHARD_RESPONSE) {
            throw std::runtime_error("peer " + peer.worker_id +
                                     " sent unexpected message type");
        }
        return deserialize_counts(resp->payload);
    }
};

// ---------------------------------------------------------------------------
// PeerExchange public API
// ---------------------------------------------------------------------------

PeerExchange::PeerExchange(std::string self_id,
                           std::string local_cache_dir,
                           uint16_t peer_port)
    : impl_(std::make_unique<Impl>()) {
    impl_->self_id = std::move(self_id);
    impl_->cache_dir = std::move(local_cache_dir);
    impl_->requested_port = peer_port;
    fs::create_directories(impl_->cache_dir);
}

PeerExchange::~PeerExchange() {
    stop_server();
}

void PeerExchange::start_server() {
    if (impl_->server) return;
    impl_->server = std::make_unique<Server>(impl_->requested_port);
    impl_->bound_port = impl_->server->port();
    impl_->stopping.store(false);
    impl_->server_thread = std::thread(&Impl::server_loop, impl_.get());
}

void PeerExchange::stop_server() {
    if (!impl_->server) return;
    impl_->stopping.store(true);
    // Closing the listener unblocks accept(). We do not join the detached
    // handler threads; they finish on their own as peers close.
    impl_->server.reset();
    if (impl_->server_thread.joinable()) {
        // Nudge the accept() out of the loop.
        try {
            auto c = connect_to("127.0.0.1", impl_->bound_port);
            (void)c;
        } catch (...) {
            // Fine, listener is already gone.
        }
        impl_->server_thread.join();
    }
}

void PeerExchange::set_peers(const std::vector<PeerAddr>& peers) {
    impl_->peers = peers;
}

uint16_t PeerExchange::bound_port() const {
    return impl_->bound_port;
}

void PeerExchange::write_shard(
    int shard_id, const std::string& worker_id,
    const std::unordered_map<std::string, uint64_t>& counts) {
    // Only self should ever write, but we honour the argument so tests
    // that drive the backend directly stay honest.
    if (worker_id != impl_->self_id) {
        throw std::runtime_error("PeerExchange::write_shard: worker_id " +
                                 worker_id + " != self " + impl_->self_id);
    }
    auto dir = impl_->shard_dir(shard_id);
    fs::create_directories(dir);

    auto data = serialize_counts(counts);
    auto path = impl_->local_shard_file(shard_id);
    auto tmp = path + ".tmp";
    {
        std::ofstream out(tmp, std::ios::binary);
        if (!out) throw std::runtime_error("failed to open " + tmp);
        out.write(reinterpret_cast<const char*>(data.data()),
                  static_cast<std::streamsize>(data.size()));
    }
    fs::rename(tmp, path);
}

// ---------------------------------------------------------------------------
// TODO 7: PeerExchange::read_shard
//
// Return one map per partial: your own (local disk) plus every other
// worker's (over TCP). Don't pull your own partial through the TCP path.
// ---------------------------------------------------------------------------
std::vector<std::unordered_map<std::string, uint64_t>> PeerExchange::read_shard(int shard_id) {
    std::vector<std::unordered_map<std::string, uint64_t>> partials;
    
    // Read local partial (if exists)
    auto local_partial = impl_->read_local_partial(shard_id);
    if (!local_partial.empty()) {
        partials.push_back(local_partial);
    }
    
    // Request from each peer
    for (const auto& peer : impl_->peers) {
        if (peer.worker_id == impl_->self_id) {
            continue;  // don't request from self
        }
        
        try {
            auto remote_partial = impl_->pull_remote_partial(peer, shard_id);
            if (!remote_partial.empty()) {
                partials.push_back(remote_partial);
            }
        } catch (const std::exception&) {
            // If peer is unreachable, skip it
        }
    }
    
    return partials;
}

void PeerExchange::clear() {
    if (fs::exists(impl_->cache_dir)) {
        fs::remove_all(impl_->cache_dir);
    }
    fs::create_directories(impl_->cache_dir);
}

}  // namespace cbdp
