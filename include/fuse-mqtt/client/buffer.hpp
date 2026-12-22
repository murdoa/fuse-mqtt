#ifndef CLIENT_BUFFER_HPP
#define CLIENT_BUFFER_HPP

#include <span>
#include <boost/asio/buffer.hpp>

namespace fusemqtt {

namespace asio = boost::asio;

struct Buffer {
    std::size_t N;
    std::unique_ptr<unsigned char[]> local_buf;
    unsigned char* buf;

    Buffer() : N{0}, local_buf{}, buf{nullptr} {}
    Buffer(const std::size_t N_) : N{N_}, local_buf{new unsigned char[N]}, buf{local_buf.get()} {}
    Buffer(const std::size_t N_, unsigned char* buf_) : N{N_}, local_buf{}, buf{buf_} {}

    template <typename T>
    T* get_buf_ptr() { // add check ensure T is not a ptr
        return reinterpret_cast<T*>(buf);
    }

    unsigned char* get() {
        return buf;
    }

    template <typename T>
    std::span<T> get_full_span() {
        const std::size_t nElements = N / sizeof(T);
        return std::span<T> { reinterpret_cast<T*>(buf), nElements };
    }
    
    std::span<unsigned char> get_full_span() {
        return { buf, N };
    }
    
    std::span<unsigned char> get_span(const std::size_t N1) {
        if (N1 > N)
            return { buf, N };
        return { buf, N1 };
    }

    template <typename T>
    std::span<T> get_span_other(const std::size_t N1) {
        if (N1 > N)
            return std::span<T> { get_buf_ptr<T>(), N };
        return std::span<T> { get_buf_ptr<T>(), N1 };
    }

    asio::mutable_buffer get_buffer(const std::size_t N1) {
        if (N1 > N)
            return asio::mutable_buffer { get_buf_ptr<void>(), N };
        return asio::mutable_buffer { get_buf_ptr<void>(), N1 };
    }
    asio::const_buffer get_buffer_const(const std::size_t N1) {
        if (N1 > N)
            return asio::const_buffer { get_buf_ptr<void>(), N };
        return asio::const_buffer { get_buf_ptr<void>(), N1 };
    }
};

}

#endif