#include "tls_certs.hpp"

#include <cstdio>
#include <memory>
#include <stdexcept>
#include <string>

#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

namespace {

struct Free {
    void operator()(EVP_PKEY* p) const { EVP_PKEY_free(p); }
    void operator()(X509* p) const { X509_free(p); }
    void operator()(X509_EXTENSION* p) const { X509_EXTENSION_free(p); }
    void operator()(FILE* f) const { std::fclose(f); }
};
template <typename T>
using Ptr = std::unique_ptr<T, Free>;

void check(bool ok, const char* what) {
    if (!ok)
        throw std::runtime_error(std::string("TLS test certificates: ") + what);
}

Ptr<EVP_PKEY> make_key() {
    Ptr<EVP_PKEY> key { EVP_EC_gen("P-256") };
    check(key != nullptr, "key generation");
    return key;
}

void add_ext(X509* cert, X509* issuer, int nid, const char* value) {
    X509V3_CTX ctx;
    X509V3_set_ctx_nodb(&ctx);
    X509V3_set_ctx(&ctx, issuer, cert, nullptr, nullptr, 0);
    Ptr<X509_EXTENSION> ext { X509V3_EXT_conf_nid(nullptr, &ctx, nid, value) };
    check(ext != nullptr, "extension");
    check(X509_add_ext(cert, ext.get(), -1) == 1, "add extension");
}

Ptr<X509> make_cert(EVP_PKEY* key, const char* cn, long serial, X509* issuer) {
    Ptr<X509> cert { X509_new() };
    check(cert != nullptr, "X509_new");
    X509_set_version(cert.get(), 2);
    ASN1_INTEGER_set(X509_get_serialNumber(cert.get()), serial);
    X509_gmtime_adj(X509_getm_notBefore(cert.get()), -3600);
    X509_gmtime_adj(X509_getm_notAfter(cert.get()), 60L * 60 * 24 * 2);
    X509_set_pubkey(cert.get(), key);
    X509_NAME* name = X509_get_subject_name(cert.get());
    X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char*>(cn), -1, -1, 0);
    X509* signer = issuer ? issuer : cert.get();
    X509_set_issuer_name(cert.get(), X509_get_subject_name(signer));
    return cert;
}

void write_cert(const std::filesystem::path& path, X509* cert) {
    Ptr<FILE> f { std::fopen(path.c_str(), "w") };
    check(f && PEM_write_X509(f.get(), cert) == 1, "write certificate");
}

void write_key(const std::filesystem::path& path, EVP_PKEY* key) {
    Ptr<FILE> f { std::fopen(path.c_str(), "w") };
    check(f && PEM_write_PrivateKey(f.get(), key, nullptr, nullptr, 0, nullptr, nullptr) == 1, "write key");
}

} // namespace

TlsCerts TlsCerts::generate(const std::filesystem::path& dir, const char* host) {
    auto ca_key = make_key();
    auto ca = make_cert(ca_key.get(), "fuse-mqtt test CA", 1, nullptr);
    add_ext(ca.get(), ca.get(), NID_basic_constraints, "critical,CA:TRUE");
    add_ext(ca.get(), ca.get(), NID_key_usage, "critical,keyCertSign,cRLSign");
    add_ext(ca.get(), ca.get(), NID_subject_key_identifier, "hash");
    check(X509_sign(ca.get(), ca_key.get(), EVP_sha256()) > 0, "sign CA");

    auto key = make_key();
    auto cert = make_cert(key.get(), host, 2, ca.get());
    add_ext(cert.get(), ca.get(), NID_basic_constraints, "critical,CA:FALSE");
    add_ext(cert.get(), ca.get(), NID_key_usage, "critical,digitalSignature");
    add_ext(cert.get(), ca.get(), NID_ext_key_usage, "serverAuth");
    add_ext(cert.get(), ca.get(), NID_subject_alt_name, (std::string("DNS:") + host).c_str());
    add_ext(cert.get(), ca.get(), NID_authority_key_identifier, "keyid:always");
    check(X509_sign(cert.get(), ca_key.get(), EVP_sha256()) > 0, "sign server certificate");

    TlsCerts out { dir / "ca.pem", dir / "server.pem", dir / "server.key" };
    write_cert(out.ca, ca.get());
    write_cert(out.server_cert, cert.get());
    write_key(out.server_key, key.get());
    return out;
}
