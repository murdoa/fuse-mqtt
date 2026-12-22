#ifndef FUSE_MQTT_SOCKET_DEF_HPP
#define FUSE_MQTT_SOCKET_DEF_HPP

#include <fuse-mqtt/better-enums/enum.hpp>

#include <boost/asio/buffer.hpp>
#include <boost/asio/io_context.hpp>

#include "../concept_.hpp"

namespace fusemqtt {

BETTER_ENUM(SocketConnectStage, 
    unsigned int,
    Resolver,
    Connect,
    SSL_SetVerifyMode,
    SSL_SetVerifyCallback,
    SSL_Handshake,
    Finished)

namespace detail {
    template< class T, class U >
    concept_ SameHelper = std::is_same<T, U>::value;
}
 
template< class T, class U >
concept_ same_as = detail::SameHelper<T, U> && detail::SameHelper<U, T>;

void CallbackSigConnect(const boost::system::error_code& err, const SocketConnectStage stage) { (void)err; (void)stage; }
void CallbackSigRead(const boost::system::error_code& err, std::size_t bytes_read) { (void)err; (void)bytes_read;}
void CallbackSigWrite(const boost::system::error_code& err, std::size_t bytes_transferred) { (void)err; (void)bytes_transferred;}

template <typename T>
concept_ SocketWrapper = requires(T x) {
    typename T::executor_type;
    { x.create() } -> same_as<bool>;
    { x.close() } -> same_as<void>;
    //{ x.get_io_service() } -> same_as<typename T::executor_type&>;
    { x.connect(std::string{}, std::string{}, CallbackSigConnect ) } -> same_as<void>;
    { x.async_read_some(boost::asio::mutable_buffer{}, CallbackSigRead) };
    { x.async_write_some(boost::asio::const_buffer{}, CallbackSigWrite) };
};

template<typename T>
concept_ SocketConnectCallback = requires (T x, SocketConnectStage stage) {
    { x(boost::system::error_code{}, stage) };
};

class SocketWrapperBase {
protected:
    boost::asio::io_context& io_context;
public:
    typedef boost::asio::io_context executor_type;
    SocketWrapperBase(boost::asio::io_context& io_context_)
        : io_context { io_context_ } { }

    boost::asio::io_context& get_io_service() const {
        return io_context;
    }
};

}

#endif