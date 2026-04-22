#pragma once

#include "common/protocol.h"

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace cbdp {

// ---------------------------------------------------------------------------
// TCP networking layer.
//
// Lab 1's networking layer with send_message / recv_message framing
// filled in. You can drop in your own Lab 1 solution; the header is
// identical.
// ---------------------------------------------------------------------------

class Connection {
public:
    Connection() = default;
    explicit Connection(int fd);
    ~Connection();

    Connection(Connection&& other) noexcept;
    Connection& operator=(Connection&& other) noexcept;
    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;

    void send_message(const std::vector<uint8_t>& data);
    std::optional<RawMessage> recv_message();

    bool is_valid() const { return fd_ >= 0; }
    void close();

private:
    int fd_ = -1;
};

class Server {
public:
    explicit Server(uint16_t port);
    ~Server();

    Connection accept_connection();
    uint16_t port() const { return port_; }

private:
    int listen_fd_ = -1;
    uint16_t port_;
};

Connection connect_to(const std::string& host, uint16_t port);

}  // namespace cbdp
