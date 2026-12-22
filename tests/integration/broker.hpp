#ifndef FUSE_MQTT_TESTS_BROKER_HPP
#define FUSE_MQTT_TESTS_BROKER_HPP

#include <filesystem>
#include <string>
#include <sys/types.h>

// Runs a private mosquitto instance on a free localhost port.
class Broker {
public:
    struct Options {
        bool persistence = false; // keep sessions across a graceful restart
    };

    Broker();
    explicit Broker(Options opts);
    ~Broker();

    Broker(const Broker&) = delete;
    Broker& operator=(const Broker&) = delete;

    void start();
    void kill();      // SIGKILL: no persistence flush
    void stop();      // SIGTERM: graceful, flushes persistence
    void restart() { stop(); start(); }
    bool running() const { return pid_ > 0; }

    unsigned short port() const { return port_; }
    std::string port_str() const { return std::to_string(port_); }

    static bool available(); // mosquitto binary found

private:
    void wait_ready();
    void wait_exit();

    Options opts_;
    std::filesystem::path dir_;
    unsigned short port_ = 0;
    pid_t pid_ = -1;
};

#endif
