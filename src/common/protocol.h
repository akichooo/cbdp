#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace cbdp {

// Lab 2 wire protocol. Framing:
//   [msg_type: 1 byte][payload_len: 4 bytes big-endian][payload: N bytes]
//
// Coordinator <-> Worker: REGISTER, ASSIGN_MAP, MAP_DONE, ASSIGN_MERGE,
// MERGE_RESULT (one per shard), WORKER_DONE, SHUTDOWN.
//
// Worker <-> Worker (peer mode only): SHARD_REQUEST / SHARD_RESPONSE.

enum class MessageType : uint8_t {
    // Coordinator -> Worker
    ASSIGN_MAP      = 0x01,   // payload: partition URL list + num_shards + peer table
    ASSIGN_MERGE    = 0x02,   // payload: shard IDs assigned to this worker
    SHUTDOWN        = 0x03,   // payload: empty

    // Worker -> Coordinator
    REGISTER        = 0x10,   // payload: worker_id + peer_host + peer_port
    MAP_DONE        = 0x11,   // payload: empty, local partials are ready
    MERGE_RESULT    = 0x12,   // payload: shard_id + top-K (domain, count)
    WORKER_DONE     = 0x13,   // payload: empty, about to exit

    // Worker -> Worker (peer-exchange shuffle)
    SHARD_REQUEST   = 0x20,   // payload: shard_id (u32)
    SHARD_RESPONSE  = 0x21,   // payload: serialized (domain -> count) map
};

// ---------------------------------------------------------------------------
// Peer address table entry. Populated in peer-exchange mode only.
// ---------------------------------------------------------------------------

struct PeerAddr {
    std::string worker_id;
    std::string host;
    uint16_t    port = 0;
};

// ---------------------------------------------------------------------------
// Structured messages
// ---------------------------------------------------------------------------

struct RegisterMsg {
    std::string worker_id;
    std::string peer_host;      // empty in local mode
    uint16_t    peer_port = 0;  // 0 in local mode
};

struct AssignMapMsg {
    std::vector<std::string> partition_urls;   // HTTP URLs (same format as Lab 1)
    int num_shards = 0;                        // R
    std::vector<PeerAddr> peers;               // empty in local mode
};

struct AssignMergeMsg {
    std::vector<int> shard_ids;                // shard IDs this worker must merge
};

struct MergeResultMsg {
    int shard_id = 0;
    std::vector<std::pair<std::string, uint64_t>> top_k;  // sorted desc
};

struct ShardRequestMsg {
    int shard_id = 0;
};

// SHARD_RESPONSE carries a raw (domain -> count) map. The serialization
// helpers below are shared with the file-based storage backend so the
// on-disk and on-wire formats match byte-for-byte.

// ---------------------------------------------------------------------------
// Framing + serialization helpers (provided)
// ---------------------------------------------------------------------------

struct RawMessage {
    MessageType type;
    std::vector<uint8_t> payload;
};

std::vector<uint8_t> serialize(const RegisterMsg& msg);
std::vector<uint8_t> serialize(const AssignMapMsg& msg);
std::vector<uint8_t> serialize(const AssignMergeMsg& msg);
std::vector<uint8_t> serialize(const MergeResultMsg& msg);
std::vector<uint8_t> serialize(const ShardRequestMsg& msg);
std::vector<uint8_t> serialize_simple(MessageType type);  // MAP_DONE, WORKER_DONE, SHUTDOWN

// Counts maps are used both by MERGE_RESULT's peer ancestors and by
// Storage backends. Exposed so the peer-exchange server and the local
// filesystem backend can share one encoder/decoder.
std::vector<uint8_t> serialize_counts(
    const std::unordered_map<std::string, uint64_t>& counts);
std::unordered_map<std::string, uint64_t> deserialize_counts(
    const std::vector<uint8_t>& data);

std::vector<uint8_t> wrap_message(MessageType type,
                                  const std::vector<uint8_t>& payload);

RegisterMsg     deserialize_register(const std::vector<uint8_t>& payload);
AssignMapMsg    deserialize_assign_map(const std::vector<uint8_t>& payload);
AssignMergeMsg  deserialize_assign_merge(const std::vector<uint8_t>& payload);
MergeResultMsg  deserialize_merge_result(const std::vector<uint8_t>& payload);
ShardRequestMsg deserialize_shard_request(const std::vector<uint8_t>& payload);

}  // namespace cbdp
