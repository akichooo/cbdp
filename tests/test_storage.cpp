#include "common/networking.h"
#include "common/storage.h"

#include <cassert>
#include <filesystem>
#include <iostream>
#include <unordered_map>

using namespace cbdp;
namespace fs = std::filesystem;

// ---------------------------------------------------------------------------
// LocalDirStorage: shared-filesystem backend.
// ---------------------------------------------------------------------------

void test_local_roundtrip() {
    LocalDirStorage storage("/tmp/cbdp_test_local_storage");
    storage.clear();

    storage.write_shard(0, "worker-1", {{"161-237", 100}, {"132-161", 50}});
    storage.write_shard(0, "worker-2", {{"161-237", 200}, {"75-42",  30}});

    auto partials = storage.read_shard(0);
    assert(partials.size() == 2);

    std::unordered_map<std::string, uint64_t> merged;
    for (const auto& p : partials)
        for (const auto& [k, v] : p) merged[k] += v;

    assert(merged["161-237"] == 300);
    assert(merged["132-161"] == 50);
    assert(merged["75-42"]   == 30);
    storage.clear();
    std::cout << "PASS: test_local_roundtrip\n";
}

void test_local_empty_shard() {
    LocalDirStorage storage("/tmp/cbdp_test_local_storage");
    storage.clear();
    auto partials = storage.read_shard(99);
    assert(partials.empty());
    storage.clear();
    std::cout << "PASS: test_local_empty_shard\n";
}

void test_local_multiple_shards() {
    LocalDirStorage storage("/tmp/cbdp_test_local_storage");
    storage.clear();
    storage.write_shard(0, "w1", {{"a", 10}});
    storage.write_shard(1, "w1", {{"b", 20}});
    storage.write_shard(0, "w2", {{"a", 5}, {"c", 3}});

    assert(storage.read_shard(0).size() == 2);
    assert(storage.read_shard(1).size() == 1);
    storage.clear();
    std::cout << "PASS: test_local_multiple_shards\n";
}

// ---------------------------------------------------------------------------
// PeerExchange: end-to-end loopback over two instances.
// ---------------------------------------------------------------------------

void test_peer_roundtrip_localhost() {
    // Two peer-exchange instances on the same machine, one port each.
    PeerExchange a("worker-a", "/tmp/cbdp_test_peer_a", 0);
    PeerExchange b("worker-b", "/tmp/cbdp_test_peer_b", 0);
    a.clear();
    b.clear();
    a.start_server();
    b.start_server();

    std::vector<PeerAddr> peers = {
        {"worker-a", "127.0.0.1", a.bound_port()},
        {"worker-b", "127.0.0.1", b.bound_port()},
    };
    a.set_peers(peers);
    b.set_peers(peers);

    // Each worker produces a partial for shard 3.
    a.write_shard(3, "worker-a", {{"161-237", 40}, {"7-7", 1}});
    b.write_shard(3, "worker-b", {{"161-237", 60}, {"9-9", 2}});

    // Merge worker is 'a'. It must pull b's partial over TCP and include
    // its own local partial.
    auto partials = a.read_shard(3);
    assert(partials.size() == 2);

    std::unordered_map<std::string, uint64_t> merged;
    for (const auto& p : partials)
        for (const auto& [k, v] : p) merged[k] += v;
    assert(merged["161-237"] == 100);
    assert(merged["7-7"] == 1);
    assert(merged["9-9"] == 2);

    // Merge worker is 'b': symmetric.
    auto partials_b = b.read_shard(3);
    assert(partials_b.size() == 2);

    a.stop_server();
    b.stop_server();
    a.clear();
    b.clear();
    std::cout << "PASS: test_peer_roundtrip_localhost\n";
}

void test_peer_empty_remote_shard() {
    PeerExchange a("worker-a", "/tmp/cbdp_test_peer_empty_a", 0);
    PeerExchange b("worker-b", "/tmp/cbdp_test_peer_empty_b", 0);
    a.clear();
    b.clear();
    a.start_server();
    b.start_server();
    a.set_peers({{"worker-a", "127.0.0.1", a.bound_port()},
                 {"worker-b", "127.0.0.1", b.bound_port()}});

    // Only 'a' has data for shard 5; b returns an empty map.
    a.write_shard(5, "worker-a", {{"key", 1}});
    auto partials = a.read_shard(5);
    assert(partials.size() == 1);
    assert(partials[0].at("key") == 1);

    a.stop_server();
    b.stop_server();
    a.clear();
    b.clear();
    std::cout << "PASS: test_peer_empty_remote_shard\n";
}

int main() {
    test_local_roundtrip();
    test_local_empty_shard();
    test_local_multiple_shards();
    test_peer_roundtrip_localhost();
    test_peer_empty_remote_shard();
    std::cout << "\nAll storage tests passed.\n";
    return 0;
}
