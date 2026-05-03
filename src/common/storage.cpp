#include "common/storage.h"

#include <filesystem>
#include <fstream>
#include <iomanip>
#include <sstream>
#include <stdexcept>

namespace cbdp {
namespace fs = std::filesystem;

LocalDirStorage::LocalDirStorage(const std::string& base_path)
    : base_path_(base_path) {
    fs::create_directories(base_path_);
}

std::string LocalDirStorage::shard_dir(int shard_id) const {
    std::ostringstream ss;
    ss << base_path_ << "/shard_" << std::setw(4) << std::setfill('0') << shard_id;
    return ss.str();
}

std::string LocalDirStorage::shard_file(int shard_id,
                                        const std::string& worker_id) const {
    return shard_dir(shard_id) + "/" + worker_id + ".dat";
}

void LocalDirStorage::write_shard(
    int shard_id, const std::string& worker_id,
    const std::unordered_map<std::string, uint64_t>& counts) {
    auto dir = shard_dir(shard_id);
    fs::create_directories(dir);

    auto data = serialize_counts(counts);
    auto path = shard_file(shard_id, worker_id);

    // Write to a sibling temp file and rename, so a partially-written
    // .dat is never picked up by a merger racing the map phase.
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
// TODO 6: LocalDirStorage::read_shard
//
// Return one map<key, count> per partial in shard_id, any order.
// Empty or missing shard returns {}.
// ---------------------------------------------------------------------------
std::vector<std::unordered_map<std::string, uint64_t>>
LocalDirStorage::read_shard(int shard_id) {
    auto dir = shard_dir(shard_id);
    std::vector<std::unordered_map<std::string, uint64_t>> partials;
    
    if (!fs::exists(dir)) {
        return partials;
    }

    for (const auto& entry : fs::directory_iterator(dir)) {
        if (entry.path().extension() == ".dat") {
            std::ifstream in(entry.path(), std::ios::binary);
            if (!in) continue;
            
            std::vector<uint8_t> data(
                (std::istreambuf_iterator<char>(in)),
                std::istreambuf_iterator<char>()
            );
            
            auto counts = deserialize_counts(data);
            partials.push_back(counts);
        }
    }
    
    return partials;
}

void LocalDirStorage::clear() {
    if (fs::exists(base_path_)) {
        fs::remove_all(base_path_);
    }
    fs::create_directories(base_path_);
}

}  // namespace cbdp
