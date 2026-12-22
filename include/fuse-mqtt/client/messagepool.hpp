#ifndef CLIENT_MESSAGEPOOL_HPP
#define CLIENT_MESSAGEPOOL_HPP

#include "buffer.hpp"

#include <chrono>
#include <mutex>

namespace fusemqtt {

namespace krn = std::chrono;

struct MessagePool {
    const unsigned int msg_size;
    const unsigned int N;

    std::unique_ptr<unsigned char[]> pool;

    struct MsgInfo {
        uint16_t packet_id;
        int resend_cnt;

        krn::time_point<krn::steady_clock> sendtime;

        Buffer buffer{};
        std::size_t payload_len;

        MsgInfo* prev;
        MsgInfo* next;

        std::mutex lock;

        MsgInfo() : packet_id(0), resend_cnt(0), sendtime(krn::steady_clock::now() - krn::hours(1)), buffer(), payload_len(0), prev(nullptr), next(nullptr) {

        }
    };

    struct Iterator 
    {
        using iterator_category = std::bidirectional_iterator_tag;
        using difference_type   = std::ptrdiff_t;
        using value_type        = MsgInfo;
        using pointer           = MsgInfo*;
        using reference         = MsgInfo&;

        Iterator(pointer ptr) : m_ptr(ptr) {}

        reference operator*() const { return *m_ptr; }
        pointer operator->() { return m_ptr; }
        Iterator& operator++() { m_ptr = m_ptr->next; return *this; }  
        Iterator operator++(int) { Iterator tmp = *this; ++(*this); return tmp; }
        friend bool operator== (const Iterator& a, const Iterator& b) { return a.m_ptr == b.m_ptr; };
        friend bool operator!= (const Iterator& a, const Iterator& b) { return a.m_ptr != b.m_ptr; };  

    private:
        pointer m_ptr;
    };

    MsgInfo* head = nullptr;
    MsgInfo* tail = nullptr;
    unsigned int unallocated_slots;

    Iterator begin() {
        return {head};
    }

    Iterator end() {
        return Iterator{nullptr};
    }

    std::unique_ptr<MsgInfo[]> msgs;
    
    MessagePool(const unsigned int msg_size_, const unsigned int N_) :
        msg_size{msg_size_}, N{N_}, pool(new unsigned char[N * msg_size]), unallocated_slots{N}, msgs(new MsgInfo[N]) {
            for(unsigned int i = 0; i < N; i += 1) {
                msgs[i].buffer = Buffer{msg_size, pool.get() + (msg_size * i)}; 
            }
        }


    MsgInfo* get_new_buffer(const uint16_t packet_id) {
        MsgInfo* ret = nullptr;
        if (unallocated_slots == 0) {
            MsgInfo* resassign = head;
            // Removes msg from list
            clear_location(*resassign);

            // Add to end of list
            unallocated_slots--;
            tail->next = resassign;
            resassign->prev = tail;
            tail = resassign;
            ret = resassign;
        } else {
            for (unsigned int i = 0; i < N; i += 1) {
                auto& msg = msgs[i];
                if (msg.prev == nullptr && &msg != head) {
                    if (tail == nullptr) {
                        head = &msg;
                        tail = &msg;
                    } else {
                        tail->next = &msg;
                        msg.prev = tail;
                    }
                    tail = &msg;
                    ret = &msg;

                    unallocated_slots--;
                    break;
                }
            }
        }

        // Setup packet
        if (ret) {
            ret->packet_id = packet_id;
            ret->resend_cnt = 0;
            ret->payload_len = 0;
            ret->sendtime = krn::steady_clock::now();
        }

        return ret;
    }

    MsgInfo* lookup_by_id(const uint16_t packet_id) {
        for(auto& msg: *this) {
            if (msg.packet_id == packet_id) {
                return &msg;
            }
        }
        return nullptr;
    }

    void clear_location(MsgInfo& msg) {
        if (msg.prev != nullptr) {
            msg.prev->next = msg.next;
        }
        if (msg.next != nullptr) {
            msg.next->prev = msg.prev;
        }

        if (head == &msg)
            head = msg.next;

        if (tail == &msg)
            tail = msg.prev;

        msg.prev = nullptr;
        msg.next = nullptr;

        msg.packet_id = 0;
        msg.payload_len = 0;
        msg.resend_cnt = 0;

        unallocated_slots++;
    }

    void clear_all() {
        for (unsigned int i = 0; i < N; i += 1) {
            clear_location(msgs[i]);
        }

        head = nullptr;
        tail = nullptr;

        unallocated_slots = N;
    }

    void remove(const uint16_t packet_id) {
        for(auto& msg: *this) {
            if (msg.packet_id == packet_id) {
                clear_location(msg);
                return;
            }
        }
        //spdlog::error("Packet ID: {} Not Found", packet_id);
    }

};

}

#endif