#include "broker.hpp"
#include "tls_certs.hpp"

#include <arpa/inet.h>
#include <chrono>
#include <csignal>
#include <fcntl.h>
#include <cstdlib>
#include <fstream>
#include <netinet/in.h>
#include <spawn.h>
#include <stdexcept>
#include <sys/socket.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

extern char** environ;

namespace {

std::string mosquitto_path() {
    if (const char* env = std::getenv("MOSQUITTO"))
        return env;
    const char* path = std::getenv("PATH");
    if (!path)
        return {};
    std::string p = path;
    std::size_t start = 0;
    while (start <= p.size()) {
        auto end = p.find(':', start);
        if (end == std::string::npos)
            end = p.size();
        auto candidate = std::filesystem::path(p.substr(start, end - start)) / "mosquitto";
        if (::access(candidate.c_str(), X_OK) == 0)
            return candidate.string();
        start = end + 1;
    }
    return {};
}

unsigned short free_port() {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in addr {};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    ::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    socklen_t len = sizeof(addr);
    ::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len);
    ::close(fd);
    return ntohs(addr.sin_port);
}

bool can_connect(unsigned short port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in addr {};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(port);
    const bool ok = ::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0;
    ::close(fd);
    return ok;
}

} // namespace

bool Broker::available() { return !mosquitto_path().empty(); }

Broker::Broker()
    : Broker(Options {}) { }

Broker::Broker(Options opts)
    : opts_ { opts } {
    const char* tmp = std::getenv("TMPDIR");
    std::string t = std::string(tmp ? tmp : "/tmp") + "/fuse-mqtt-broker-XXXXXX";
    std::vector<char> buf(t.begin(), t.end());
    buf.push_back('\0');
    if (!::mkdtemp(buf.data()))
        throw std::runtime_error("mkdtemp failed");
    dir_ = buf.data();
    port_ = free_port();
    if (opts_.tls && opts_.plain_listener)
        plain_port_ = free_port();
    if (opts_.tls)
        TlsCerts::generate(dir_);
    start();
}

Broker::~Broker() {
    kill();
    std::error_code ec;
    std::filesystem::remove_all(dir_, ec);
}

void Broker::start() {
    if (running())
        return;
    const auto conf = dir_ / "mosquitto.conf";
    {
        std::ofstream f(conf);
        f << "listener " << port_ << " 127.0.0.1\n"
          << "allow_anonymous " << (opts_.allow_anonymous ? "true" : "false") << "\n"
          << "max_queued_messages 100000\n"
          << "max_inflight_messages 0\n"
          << "log_dest none\n";
        if (opts_.tls) {
            f << "certfile " << (dir_ / "server.pem").string() << "\n"
              << "keyfile " << (dir_ / "server.key").string() << "\n"
              << "cafile " << (dir_ / "ca.pem").string() << "\n";
            if (plain_port_)
                f << "listener " << plain_port_ << " 127.0.0.1\n"; // settings above belong to the TLS listener
        }
        if (!opts_.acl.empty()) {
            std::ofstream acl(dir_ / "acl");
            acl << opts_.acl;
            f << "acl_file " << (dir_ / "acl").string() << "\n";
        }
        f << opts_.extra_config << "\n";
        if (opts_.persistence) {
            f << "persistence true\n"
              << "persistence_location " << dir_.string() << "/\n"
              << "autosave_interval 0\n";
        } else {
            f << "persistence false\n";
        }
    }
    const std::string bin = mosquitto_path();
    if (bin.empty())
        throw std::runtime_error("mosquitto not found (set MOSQUITTO or PATH)");
    std::string c = conf.string();
    char* argv[] = { const_cast<char*>(bin.c_str()), const_cast<char*>("-c"), c.data(), nullptr };
    posix_spawn_file_actions_t actions;
    posix_spawn_file_actions_init(&actions);
    posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, "/dev/null", O_WRONLY, 0);
    posix_spawn_file_actions_addopen(&actions, STDERR_FILENO, "/dev/null", O_WRONLY, 0);
    const int rc = ::posix_spawn(&pid_, bin.c_str(), &actions, nullptr, argv, environ);
    posix_spawn_file_actions_destroy(&actions);
    if (rc != 0) {
        pid_ = -1;
        throw std::runtime_error("failed to spawn mosquitto");
    }
    wait_ready();
}

void Broker::wait_ready() {
    for (int i = 0; i < 500; ++i) {
        if (can_connect(port_) && can_connect(plain_port()))
            return;
        int status = 0;
        if (::waitpid(pid_, &status, WNOHANG) == pid_) {
            pid_ = -1;
            throw std::runtime_error("mosquitto exited during startup");
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    throw std::runtime_error("mosquitto did not start listening");
}

void Broker::wait_exit() {
    int status = 0;
    ::waitpid(pid_, &status, 0);
    pid_ = -1;
}

void Broker::kill() {
    if (!running())
        return;
    ::kill(pid_, SIGKILL);
    wait_exit();
}

void Broker::stop() {
    if (!running())
        return;
    ::kill(pid_, SIGTERM);
    wait_exit();
}
