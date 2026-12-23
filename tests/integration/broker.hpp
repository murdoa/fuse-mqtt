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
        bool tls = false;         // TLS listener with a generated certificate for "localhost"
        bool plain_listener = false; // with tls: also a plain TCP listener, on plain_port()
        std::string acl;          // contents of an ACL file (mosquitto format), if any
        std::string extra_config; // appended to mosquitto.conf
        bool allow_anonymous = true;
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
    unsigned short plain_port() const { return plain_port_ ? plain_port_ : port_; }

    static bool available(); // mosquitto binary found

    // With Options::tls: the CA certificate that signed the broker's certificate.
    std::filesystem::path ca_file() const { return dir_ / "ca.pem"; }

private:
    void wait_ready();
    void wait_exit();

    Options opts_;
    std::filesystem::path dir_;
    unsigned short port_ = 0;
    unsigned short plain_port_ = 0;
    pid_t pid_ = -1;
};

#endif
