#ifndef FUSE_MQTT_CLIENT_MSG_QUEUE_HPP
#define FUSE_MQTT_CLIENT_MSG_QUEUE_HPP

#include <fuse-mqtt/packets/publish.hpp>

#include <algorithm>
#include <chrono>
#include <list>
#include <mutex>
#include <optional>

#include "../concept_.hpp"

namespace fusemqtt {

template <typename T>
concept_ PublishPacket = std::is_base_of_v<PUBLISH_BASE, T> && std::is_convertible_v<const volatile T*, const volatile PUBLISH_BASE*>;

namespace chrono = std::chrono;

template <PublishPacket T>
class MsgQueue {
public:
    struct MsgEntry {
        T packet;

        unsigned int sent_cnt = 0;
        chrono::time_point<chrono::steady_clock, chrono::nanoseconds> sent_time;

        bool pubrec_recv = false;
        chrono::time_point<chrono::steady_clock, chrono::nanoseconds> pubrec_time;

        unsigned int pubrel_cnt = 0;
        chrono::time_point<chrono::steady_clock, chrono::nanoseconds> pubrel_time;

        MsgEntry(T&& packet_)
            : packet { std::move(packet_) } { }
    };

private:
    template <typename Callable>
    MsgEntry* get(Callable predicate) {
        const auto it = std::find_if(list.begin(), list.end(), predicate);

        if (it != list.end()) {
            return &(*it);
        } else {
            return nullptr;
        }
    }

public:
    std::mutex mutex;
    std::list<MsgEntry> list;
    const std::size_t maxSize = 1000;

    constexpr static QoS_t list_qos = []() {
        if constexpr (std::is_same_v<PUBLISH_QOS_0, T>) {
            return QoS_t::QoS0;
        } else if constexpr (std::is_same_v<PUBLISH_QOS_1, T>) {
            return QoS_t::QoS1;
        } else if constexpr (std::is_same_v<PUBLISH_QOS_2, T>) {
            return QoS_t::QoS2;
        }
        return QoS_t::Error;
    }();

    MsgQueue() { }

    MsgEntry& push_back(T&& packet) {
        std::lock_guard<std::mutex> lock { mutex };

        const auto it = std::find_if(list.begin(), list.end(), [&](const auto& entry) {
            return entry.packet.payload.span.data() == packet.payload.span.data();
        });

        if (it != list.end()) {
            list.erase(it);
        }

        list.emplace_back(std::move(packet));
        return list.back();
    }

    std::size_t size() {
        std::lock_guard<std::mutex> lock { mutex };
        return list.size();
    }

    MsgEntry* get_by_packet_id(const uint16_t packet_id) {
        std::lock_guard<std::mutex> lock { mutex };
        return get([packet_id](const MsgEntry& entry) {
            return entry.packet.packetIdentifier == packet_id;
        });
    }

    void erase_by_packet_id(const uint16_t packet_id) {
        std::lock_guard<std::mutex> lock { mutex };
        const auto it = std::find_if(list.begin(), list.end(), [packet_id](const MsgEntry& entry) {
            return entry.packet.packetIdentifier == packet_id;
        });

        if (it != list.end())
            list.erase(it);
    }

    void mark_sent(const uint16_t packet_id) {
        std::lock_guard<std::mutex> lock { mutex };
        const auto it = std::find_if(list.begin(), list.end(), [packet_id](const MsgEntry& entry) {
            return entry.packet.packetIdentifier == packet_id;
        });

        if (it != list.end()) {
            it->sent_cnt += 1;
            it->sent_time = std::chrono::steady_clock::now();
        }
    }

    void mark_pubrel(const uint16_t packet_id) {
        std::lock_guard<std::mutex> lock { mutex };
        const auto it = std::find_if(list.begin(), list.end(), [packet_id](const MsgEntry& entry) {
            return entry.packet.packetIdentifier == packet_id;
        });

        if (it != list.end()) {
            it->pubrel += 1;
            it->pubrel_time = std::chrono::steady_clock::now();
        }
    }

    template <typename Callable>
    void iterate(Callable func) {
        std::lock_guard<std::mutex> lock { mutex };
        std::for_each(list.begin(), list.end(), func);
    }

    MsgEntry* get_unsent() {
        std::lock_guard<std::mutex> lock { mutex };
        return get([](const MsgEntry& entry) {
            return entry.sent_cnt == 0;
        });
    }

    MsgEntry* get_resend() {
        std::lock_guard<std::mutex> lock { mutex };
        return get([](const MsgEntry& entry) {
            return (entry.sent_cnt > 0) && (entry.sent_cnt < 3) && (!entry.pubrec_recv) && (chrono::duration_cast<chrono::milliseconds>(chrono::steady_clock::now() - entry.sent_time).count() > 100);
        });
    }

    void clear() {
        list.remove_if([](const auto& entry){
            return true;
        });
    }

    MsgEntry* get_resend_pubrel() {
        if constexpr (list_qos != +QoS_t::QoS2) {
            return nullptr;
        } else {
            std::lock_guard<std::mutex> lock { mutex };
            return get([](const MsgEntry& entry) {
                return entry.pubrec_recv && entry.pubrel_cnt > 0  && entry.pubrel_cnt < 3  &&  (chrono::duration_cast<chrono::milliseconds>(chrono::steady_clock::now() - entry.pubrec_time).count() > 100);
            });
        }
    }

    void remove_stale() {
        std::lock_guard<std::mutex> lock { mutex };
        list.remove_if([&](const MsgEntry& entry) {
            if constexpr (list_qos == +QoS_t::QoS1) {
                return entry.sent_cnt >= 3;
            } else if constexpr (list_qos == +QoS_t::QoS2) {
                if (entry.pubrec_recv) {
                    return entry.pubrel_cnt >= 3;
                } else {
                    return entry.sent_cnt >= 3;
                }
            } else {
                return entry.sent_cnt > 1;
            }
        });
    }
};

}

#endif