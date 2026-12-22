#ifndef CLIENT_MESSAGEPOOLV2_HPP
#define CLIENT_MESSAGEPOOLV2_HPP

#include "buffer.hpp"

#include "static_list.hpp"

#include <chrono>
#include <mutex>
#include <map>

#include <type_traits>

#include <fuse-mqtt/concept_.hpp>

#include <fmt/format.h>

namespace fusemqtt {

namespace krn = std::chrono;

struct Message {
    uint16_t packet_id = 0;
    krn::time_point<krn::steady_clock> sendtime;
    std::size_t payload_len = 0;
    Buffer payload;
};

template <typename T>
concept_ MessageVisitor = std::is_invocable_v<T, Message&>;

struct MessagePoolv2 {
    const std::size_t msg_size;
    const std::size_t N;

    std::unique_ptr<unsigned char[]> buffer_space;
    StaticList<Message> msg_list;

    MessagePoolv2(const std::size_t msg_size_, const std::size_t N_)
        : msg_size { msg_size_ }
        , N { N_ }
        , buffer_space(new unsigned char[N_ * msg_size_])
        , msg_list(N_) {

        // Initalize buffers
        unsigned int i = 0u;
        for (auto& msg : msg_list.access_raw()) {
            msg.payload = Buffer { msg_size, buffer_space.get() + (msg_size * i++) };
        }
    }

    MessagePoolv2(const MessagePoolv2&) = delete;
    MessagePoolv2(MessagePoolv2&&) = delete; 
    MessagePoolv2& operator=(const MessagePoolv2&) = delete;
    MessagePoolv2& operator=(MessagePoolv2&&) = delete; 

    template <MessageVisitor Visitor>
    void add_msg(Visitor&& visitor) {
        msg_list.push_back_rotate(std::forward<Visitor>(visitor));
    }

    template <MessageVisitor Visitor>
    bool find(uint16_t packet_id, Visitor&& visitor) {
        auto out = std::find_if(std::begin(msg_list), std::end(msg_list), [packet_id](auto& msg) {
            return msg.packet_id == packet_id;
        });

        if (out != std::end(msg_list)) {
            visitor(*out);
            return true;
        }
        return false;
    }

    template <MessageVisitor Visitor>
    void for_each(Visitor&& visitor) {
        std::for_each(std::begin(msg_list), std::end(msg_list), visitor);
    }

    std::size_t remove(uint16_t packet_id) {
        return msg_list.remove_if([packet_id](auto& msg) {
            return msg.packet_id == packet_id;
        });
    }

    std::size_t capacity() const {
        return msg_list.capacity();
    }
    std::size_t size() const {
        return msg_list.size();
    }
    bool empty() const {
        return msg_list.empty();
    }

    void clear() {
        msg_list.clear();
    }
};

struct TieredMessagePool {

    using PoolSize = std::pair<std::size_t, std::size_t>; // msg_size, N

    const std::vector<PoolSize> sizes;
    std::map<std::size_t, MessagePoolv2*> pools;

    TieredMessagePool(std::initializer_list<PoolSize> pool_sizes)
        : sizes { pool_sizes } {
        for (const auto& [size, N] : pool_sizes) {
            pools.emplace(size, new MessagePoolv2 { size, N });
        }
    }

    ~TieredMessagePool() {
        for (auto& [pool_size, pool] : pools) {
            delete pool;
        }
    }


    template <MessageVisitor Visitor>
    bool add_msg(const std::size_t size, Visitor&& visitor) {
        for (auto& [pool_size, pool] : pools) {
            if (size <= pool_size) {
                pool->add_msg(std::forward<Visitor>(visitor));
                return true;
            }
        }
        return false;
    }

    template <MessageVisitor Visitor>
    bool find(const uint16_t packet_id, Visitor&& visitor) {
        for (auto& [size, pool] : pools) {
            if (pool->find(packet_id, std::forward<Visitor>(visitor)))
                return true;
        }
        return false;
    }

    template <MessageVisitor Visitor>
    void for_each(Visitor&& visitor) {
        for (auto& [size, pool] : pools) {
            pool->for_each(std::forward<Visitor>(visitor));
        }
    }

    std::size_t remove(uint16_t packet_id) {
        std::size_t removed = 0;
        for (auto& [size, pool] : pools) {
            removed += pool->remove(packet_id);
        }
        return removed;
    }

    const auto& capacity() {
        return sizes;
    }

    std::size_t size() const {
        std::size_t cnt = 0;
        for (auto& [size, pool] : pools) {
            cnt += pool->size();
        }
        return cnt;
    }

    bool empty() const {
        bool empty_ = true;
        for (auto& [size, pool] : pools) {
            empty_ &= pool->empty();
        }
        return empty_;
    }

    void clear() {
        for (auto& [size, pool] : pools) {
            pool->clear();
        }
    }
};

}

#endif