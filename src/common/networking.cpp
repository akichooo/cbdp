#include "common/networking.h"

#include <arpa/inet.h>
#include <netdb.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string>

namespace cbdp {

// ---------------------------------------------------------------------------
// PROVIDED. The send/recv framing is the reference solution to TODOs 1-2
// from Lab 1. If you want to substitute your own implementation, keep the
// wire format documented in common/protocol.h: [type:1][len:4][payload:N].
// ---------------------------------------------------------------------------

Connection::Connection(int fd) : fd_(fd) {}

Connection::~Connection() { close(); }

Connection::Connection(Connection&& other) noexcept : fd_(other.fd_) {
    other.fd_ = -1;
}

Connection& Connection::operator=(Connection&& other) noexcept {
    if (this != &other) {
        close();
        fd_ = other.fd_;
        other.fd_ = -1;
    }
    return *this;
}

void Connection::close() {
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
}

void Connection::send_message(const std::vector<uint8_t>& data) {
    size_t sent = 0;
    while (sent < data.size()) {
        ssize_t n = ::send(fd_, data.data() + sent, data.size() - sent,
                           MSG_NOSIGNAL);
        if (n <= 0) {
            throw std::runtime_error("send failed: " +
                                     std::string(strerror(errno)));
        }
        sent += static_cast<size_t>(n);
    }
}

std::optional<RawMessage> Connection::recv_message() {
    auto recv_exact = [this](uint8_t* buf, size_t n, bool allow_eof) {
        size_t got = 0;
        while (got < n) {
            ssize_t r = ::recv(fd_, buf + got, n - got, 0);
            if (r < 0) {
                throw std::runtime_error("recv failed: " +
                                         std::string(strerror(errno)));
            }
            if (r == 0) {
                if (got == 0 && allow_eof) return false;
                throw std::runtime_error("connection closed mid-message");
            }
            got += static_cast<size_t>(r);
        }
        return true;
    };

    uint8_t header[5];
    if (!recv_exact(header, 5, /*allow_eof=*/true)) {
        return std::nullopt;
    }

    RawMessage msg;
    msg.type = static_cast<MessageType>(header[0]);
    uint32_t payload_len =
        (static_cast<uint32_t>(header[1]) << 24) |
        (static_cast<uint32_t>(header[2]) << 16) |
        (static_cast<uint32_t>(header[3]) <<  8) |
        (static_cast<uint32_t>(header[4]));

    msg.payload.resize(payload_len);
    if (payload_len > 0) {
        recv_exact(msg.payload.data(), payload_len, /*allow_eof=*/false);
    }
    return msg;
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

Server::Server(uint16_t port) : port_(port) {
    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) {
        throw std::runtime_error("socket() failed: " +
                                 std::string(strerror(errno)));
    }

    int opt = 1;
    setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);

    if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        ::close(listen_fd_);
        throw std::runtime_error("bind() failed on port " + std::to_string(port) +
                                 ": " + std::string(strerror(errno)));
    }

    if (::listen(listen_fd_, 32) < 0) {
        ::close(listen_fd_);
        throw std::runtime_error("listen() failed: " +
                                 std::string(strerror(errno)));
    }

    if (port == 0) {
        sockaddr_in bound{};
        socklen_t len = sizeof(bound);
        if (::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&bound), &len) == 0) {
            port_ = ntohs(bound.sin_port);
        }
    }
}

Server::~Server() {
    if (listen_fd_ >= 0) ::close(listen_fd_);
}

Connection Server::accept_connection() {
    sockaddr_in client_addr{};
    socklen_t len = sizeof(client_addr);
    int client_fd = ::accept(listen_fd_,
                             reinterpret_cast<sockaddr*>(&client_addr), &len);
    if (client_fd < 0) {
        throw std::runtime_error("accept() failed: " +
                                 std::string(strerror(errno)));
    }
    return Connection(client_fd);
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

Connection connect_to(const std::string& host, uint16_t port) {
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;

    addrinfo* result = nullptr;
    int err = getaddrinfo(host.c_str(), std::to_string(port).c_str(),
                          &hints, &result);
    if (err != 0) {
        throw std::runtime_error("getaddrinfo failed for " + host + ":" +
                                 std::to_string(port) + ": " + gai_strerror(err));
    }

    int fd = ::socket(result->ai_family, result->ai_socktype, result->ai_protocol);
    if (fd < 0) {
        freeaddrinfo(result);
        throw std::runtime_error("socket() failed: " +
                                 std::string(strerror(errno)));
    }

    if (::connect(fd, result->ai_addr, result->ai_addrlen) < 0) {
        ::close(fd);
        freeaddrinfo(result);
        throw std::runtime_error("connect() failed to " + host + ":" +
                                 std::to_string(port) + ": " +
                                 std::string(strerror(errno)));
    }

    freeaddrinfo(result);
    return Connection(fd);
}

}  // namespace cbdp
