#ifndef FUSE_MQTT_TESTS_TLS_CERTS_HPP
#define FUSE_MQTT_TESTS_TLS_CERTS_HPP

#include <filesystem>

// A throwaway CA and a server certificate it signed, written as PEM files.
// Generated at run time so no keys live in the repository.
struct TlsCerts {
    std::filesystem::path ca;          // CA certificate (trust anchor)
    std::filesystem::path server_cert; // CN=localhost, SAN DNS:localhost only
    std::filesystem::path server_key;

    // Writes the files into `dir`. `common_name` and the DNS SAN of the
    // server certificate are `host`.
    static TlsCerts generate(const std::filesystem::path& dir, const char* host = "localhost");
};

#endif
