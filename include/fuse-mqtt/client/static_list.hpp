#ifndef CLIENT_STATIC_LIST_HPP
#define CLIENT_STATIC_LIST_HPP

#include "unique_ptr_array.hpp"
#include <type_traits>

template <class T>
class StaticList {

    struct ListNode {
        ListNode* prev;
        ListNode* next;
        unsigned int idx;
        T* val_ptr;
    };

    struct NodeIterator {
        using iterator_category = std::forward_iterator_tag;
        using difference_type = std::ptrdiff_t;
        using value_type        = ListNode;
        using pointer           = ListNode*;
        using reference         = ListNode&;

        NodeIterator(pointer ptr)
            : m_ptr(ptr) { }

        reference operator*() const { return *m_ptr; }
        pointer operator->() { return m_ptr; }

        pointer get() {
            return m_ptr;
        }

        NodeIterator& operator++() {
            m_ptr = m_ptr->next;
            return *this;
        }

        NodeIterator operator++(int) {
            NodeIterator tmp = *this;
            ++(*this);
            return tmp;
        }

        NodeIterator& operator--() {
            m_ptr = m_ptr->prev;
            return *this;
        }

        NodeIterator operator--(int) {
            NodeIterator tmp = *this;
            --(*this);
            return tmp;
        }

        friend bool operator==(const NodeIterator& a, const NodeIterator& b) { return a.m_ptr == b.m_ptr; };
        friend bool operator!=(const NodeIterator& a, const NodeIterator& b) { return a.m_ptr != b.m_ptr; };

    private:
        pointer m_ptr;
    };

    struct ValueIterator {
        using iterator_category = std::forward_iterator_tag;
        using difference_type = std::ptrdiff_t;
        using value_type        = T;
        using reference         = T&;
        using pointer           = T*;

        ValueIterator(ListNode* ptr)
            : m_ptr(ptr) { }

        reference operator*() const { return *m_ptr->val_ptr; }
        pointer operator->() { return m_ptr->val_ptr; }

        ListNode* get() {
            return m_ptr;
        }

        ValueIterator& operator++() {
            m_ptr = m_ptr->next;
            return *this;
        }

        ValueIterator operator++(int) {
            ValueIterator tmp = *this;
            ++(*this);
            return tmp;
        }

        ValueIterator& operator--() {
            m_ptr = m_ptr->prev;
            return *this;
        }

        ValueIterator operator--(int) {
            ValueIterator tmp = *this;
            --(*this);
            return tmp;
        }

        friend bool operator==(const ValueIterator& a, const ValueIterator& b) { return a.m_ptr == b.m_ptr; };
        friend bool operator!=(const ValueIterator& a, const ValueIterator& b) { return a.m_ptr != b.m_ptr; };

    private:
        ListNode* m_ptr;
    };

    class Nodes {

        const ListNode& head_prior;
        ListNode& tail_after;
    public:

        Nodes(const ListNode& head_prior_, ListNode& tail_after_) : head_prior(head_prior_), tail_after(tail_after_) {

        }

        NodeIterator begin() {
            return {head_prior.next};
        }

        NodeIterator end() {
            return {&tail_after};
        }

    };

    const std::size_t N;
    std::size_t unallocated;

    UniquePtrArray<T> arr_val;
    UniquePtrArray<bool> arr_aloc;
    UniquePtrArray<ListNode> arr_lst;

    ListNode head_prior;
    ListNode tail_after;

    ListNode*& head;
    ListNode*& tail;

    Nodes nodes; 

private:
    std::size_t get_unalloc_idx(void) const {
        return static_cast<std::size_t>(std::find(std::begin(arr_aloc), std::end(arr_aloc), false) - std::begin(arr_aloc));
    }

    void add_after(ListNode& prior, ListNode& val) {
        val.prev = &prior;
        val.next = prior.next;

        prior.next = &val;
        val.next->prev = &val;
    }

    void add_before(ListNode& after, ListNode& val) {
        val.prev = after.prev;
        val.next = &after;

        after.prev = &val;
        val.prev->next = &val;
    }

public:
    StaticList(const std::size_t N_)
        : N(N_)
        , unallocated(N)
        , arr_val(N)
        , arr_aloc(N, false)
        , arr_lst(N)
        , head_prior { nullptr, &tail_after, 0, nullptr }
        , tail_after { &head_prior, nullptr, 0, nullptr }
        , head { head_prior.next }
        , tail { tail_after.prev }
        , nodes { head_prior, tail_after } {
        std::generate(std::begin(arr_lst), std::end(arr_lst), [&, i = 0u]() mutable {
            return ListNode { nullptr, nullptr, i, &arr_val[i++] };
        });
    }

    UniquePtrArray<T>& access_raw() {
        return arr_val;
    }

    T& front() const {
        return arr_val[head->idx];
    }
    T& back() const {
        return arr_val[tail->idx];
    }

    ValueIterator begin() {
        return ValueIterator(head);
    }

    ValueIterator end() {
        return ValueIterator(&tail_after);
    }

    auto rbegin() {
        return std::make_reverse_iterator<ValueIterator>(end());
    }

    auto rend() {
        return std::make_reverse_iterator<ValueIterator>(begin());
    }

    std::size_t size() const {
        return N - unallocated;
    }

    std::size_t capacity() const {
        return N;
    }

    bool empty() const {
        return unallocated == N;
    }

    void clear() {
        head = &tail_after;
        tail = &head_prior;
        arr_aloc.fill(false);
    }

    template<class Callable, typename std::enable_if_t<std::is_invocable_v<Callable, T&>, int> = 0>
    void push_front(Callable&& visitor) {
        if (unallocated == N) {
            const std::size_t idx = 0;
            arr_aloc[idx] = true;

            visitor(arr_val[idx]);

            add_after(head_prior, arr_lst[idx]);
            unallocated--;
        } else if (unallocated == 0) {
            visitor( arr_val[head->idx]);
        } else {
            const auto idx = get_unalloc_idx();
            arr_aloc[idx] = true;
            visitor(arr_val[idx]);
            add_after(head_prior, arr_lst[idx]);
            unallocated--;
        }
    }

    void push_front(const T& val) {
        return push_front([&val](T& list_val) {
            list_val = val;
        });
    }

    void push_front(T&& val) {
        return push_front([&val](T& list_val) {
            list_val = std::move(val);
        });
    }

    template<class Callable, typename std::enable_if_t<std::is_invocable_v<Callable, T&>, int> = 0>
    void push_back(Callable&& visitor) {
        if (unallocated == N) {
            const std::size_t idx = 0;
            arr_aloc[idx] = true;
            visitor(arr_val[idx]);
            add_before(tail_after, arr_lst[idx]);
            unallocated--;
        } else if (unallocated == 0) {
            visitor(arr_val[tail->idx]);
        } else {
            const auto idx = get_unalloc_idx();
            arr_aloc[idx] = true;
            visitor(arr_val[idx]);
            add_before(tail_after, arr_lst[idx]);
            unallocated--;
        }
    }

    void push_back(T& val) {
        return push_back([&val](T& list_val) {
            list_val = val;
        });
    }

    void push_back(T&& val) {
        return push_back([&val](T& list_val) {
            list_val = std::move(val);
        });
    }

    template<class Callable, typename std::enable_if_t<std::is_invocable_v<Callable, T&>, int> = 0>
    void push_front_rotate(Callable&& visitor) {
        if (unallocated == N) {
            const std::size_t idx = 0;
            arr_aloc[idx] = true;

            visitor(arr_val[idx]);

            add_after(head_prior, arr_lst[idx]);
            unallocated--;
        } else if (unallocated == 0) {
            const auto idx = tail->idx;
            remove(--end());
            visitor(arr_val[idx]);
            add_after(head_prior, arr_lst[idx]);
            unallocated--;
        } else {
            const auto idx = get_unalloc_idx();
            arr_aloc[idx] = true;
            visitor(arr_val[idx]);
            add_after(head_prior, arr_lst[idx]);
            unallocated--;
        }
    }

    template<class Callable, typename std::enable_if_t<std::is_invocable_v<Callable, T&>, int> = 0>
    void push_back_rotate(Callable&& visitor) {
        if (unallocated == N) {
            const std::size_t idx = 0;
            arr_aloc[idx] = true;
            visitor(arr_val[idx]);
            add_before(tail_after, arr_lst[idx]);
            unallocated--;
        } else if (unallocated == 0) {
            const auto idx = head->idx;
            remove(begin());
            visitor(arr_val[idx]);
            add_before(tail_after, arr_lst[idx]);
            unallocated--;
        } else {
            const auto idx = get_unalloc_idx();
            arr_aloc[idx] = true;
            visitor(arr_val[idx]);
            add_before(tail_after, arr_lst[idx]);
            unallocated--;
        }
    }

    template<class Callable, typename std::enable_if_t<std::is_invocable_v<Callable, T&>, int> = 0>
    ValueIterator insert(ValueIterator pos, Callable&& visitor) {
        if (unallocated == N) {
            const auto idx = 0u;
            arr_aloc[idx] = true;
            visitor(arr_val[idx]);
            add_after(tail_after, arr_lst[idx]);
            unallocated--;
            return pos++;
        } else if (unallocated > 0) {
            const auto idx = get_unalloc_idx();
            arr_aloc[idx] = true;
            visitor(arr_val[idx]);
            add_after(tail_after, arr_lst[idx]);
            unallocated--;
            return pos++;
        }
        return end();
    }
    
    ValueIterator insert(ValueIterator pos, const T& val) {
        return insert(pos, [&val](auto& lst_val) {
            lst_val = val;
        });
    }

    ValueIterator insert(ValueIterator pos, const T&& val) {
        return insert(pos, [&val](auto& lst_val) {
            lst_val = std::move(val);
        });
    }

    std::size_t remove(ValueIterator value) {
        auto list_node = value.get();

        arr_aloc[list_node->idx] = false;
        unallocated++;

        list_node->prev->next = list_node->next;
        list_node->next->prev = list_node->prev;

        return 1;
    }

    template< class UnaryPredicate >
    std::size_t remove_if( UnaryPredicate p ) {
        std::size_t cnt = 0;

        for(auto& node: nodes) {
            if ( p(*node.val_ptr) ) {
                remove(ValueIterator(&node));
                cnt++;
            }
        }

        return cnt;
    }
};

#endif