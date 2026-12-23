// The OpenSSL pool must be installed before OpenSSL's first allocation, so
// this binary has its own main().
#include <catch2/catch_session.hpp>

#include <cstdio>

#include <fuse-mqtt/openssl_pool.hpp>

int main(int argc, char** argv) {
    if (!fusemqtt::openssl_pool::install()) {
        std::fprintf(stderr, "openssl_pool::install() failed: OpenSSL was already in use\n");
        return 1;
    }
    return Catch::Session().run(argc, argv);
}
