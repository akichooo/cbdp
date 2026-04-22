#include "common/protocol.h"

#include <cassert>
#include <iostream>

using namespace cbdp;

static std::vector<uint8_t> strip_header(const std::vector<uint8_t>& wire) {
    return std::vector<uint8_t>(wire.begin() + 5, wire.end());
}

void test_register_roundtrip() {
    RegisterMsg orig{"worker-42", "10.0.0.7", 9090};
    auto wire = serialize(orig);
    auto decoded = deserialize_register(strip_header(wire));
    assert(decoded.worker_id == "worker-42");
    assert(decoded.peer_host == "10.0.0.7");
    assert(decoded.peer_port == 9090);
    std::cout << "PASS: test_register_roundtrip\n";
}

void test_register_local_mode() {
    RegisterMsg orig{"worker-1", "", 0};
    auto wire = serialize(orig);
    auto decoded = deserialize_register(strip_header(wire));
    assert(decoded.worker_id == "worker-1");
    assert(decoded.peer_host.empty());
    assert(decoded.peer_port == 0);
    std::cout << "PASS: test_register_local_mode\n";
}

void test_assign_map_roundtrip() {
    AssignMapMsg orig;
    orig.partition_urls = {"https://host/p0.csv", "https://host/p1.csv"};
    orig.num_shards = 8;
    orig.peers = {{"worker-1", "host-a", 9091},
                  {"worker-2", "host-b", 9092}};

    auto decoded = deserialize_assign_map(strip_header(serialize(orig)));
    assert(decoded.partition_urls.size() == 2);
    assert(decoded.partition_urls[0] == "https://host/p0.csv");
    assert(decoded.num_shards == 8);
    assert(decoded.peers.size() == 2);
    assert(decoded.peers[1].worker_id == "worker-2");
    assert(decoded.peers[1].port == 9092);
    std::cout << "PASS: test_assign_map_roundtrip\n";
}

void test_assign_map_no_peers() {
    AssignMapMsg orig;
    orig.partition_urls = {"url1"};
    orig.num_shards = 4;
    // empty peers -> local mode
    auto decoded = deserialize_assign_map(strip_header(serialize(orig)));
    assert(decoded.peers.empty());
    assert(decoded.num_shards == 4);
    std::cout << "PASS: test_assign_map_no_peers\n";
}

void test_assign_merge_roundtrip() {
    AssignMergeMsg orig{{0, 3, 5, 7}};
    auto decoded = deserialize_assign_merge(strip_header(serialize(orig)));
    assert(decoded.shard_ids.size() == 4);
    assert(decoded.shard_ids.front() == 0);
    assert(decoded.shard_ids.back() == 7);
    std::cout << "PASS: test_assign_merge_roundtrip\n";
}

void test_merge_result_roundtrip() {
    MergeResultMsg orig;
    orig.shard_id = 3;
    orig.top_k = {{"161-237", 1000}, {"132-161", 500}};
    auto decoded = deserialize_merge_result(strip_header(serialize(orig)));
    assert(decoded.shard_id == 3);
    assert(decoded.top_k.size() == 2);
    assert(decoded.top_k[0].first == "161-237");
    assert(decoded.top_k[0].second == 1000);
    std::cout << "PASS: test_merge_result_roundtrip\n";
}

void test_shard_request_roundtrip() {
    auto decoded = deserialize_shard_request(
        strip_header(serialize(ShardRequestMsg{17})));
    assert(decoded.shard_id == 17);
    std::cout << "PASS: test_shard_request_roundtrip\n";
}

void test_counts_roundtrip() {
    std::unordered_map<std::string, uint64_t> counts = {
        {"a", 1}, {"b", 2}, {"c", 3}};
    auto data = serialize_counts(counts);
    auto decoded = deserialize_counts(data);
    assert(decoded.size() == 3);
    assert(decoded["a"] == 1);
    assert(decoded["b"] == 2);
    assert(decoded["c"] == 3);
    std::cout << "PASS: test_counts_roundtrip\n";
}

void test_counts_empty() {
    auto data = serialize_counts({});
    auto decoded = deserialize_counts(data);
    assert(decoded.empty());
    std::cout << "PASS: test_counts_empty\n";
}

int main() {
    test_register_roundtrip();
    test_register_local_mode();
    test_assign_map_roundtrip();
    test_assign_map_no_peers();
    test_assign_merge_roundtrip();
    test_merge_result_roundtrip();
    test_shard_request_roundtrip();
    test_counts_roundtrip();
    test_counts_empty();
    std::cout << "\nAll protocol tests passed.\n";
    return 0;
}
