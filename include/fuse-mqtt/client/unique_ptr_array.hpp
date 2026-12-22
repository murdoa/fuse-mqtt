#ifndef CLIENT_UNIQUE_PTR_ARRAY_HPP
#define CLIENT_UNIQUE_PTR_ARRAY_HPP

#include <algorithm>
#include <iterator>
#include <memory>
#include <stdexcept>


template<class T>
class UniquePtrArray {
    struct Iterator 
    {
        using iterator_category = std::random_access_iterator_tag;
        using difference_type   = std::ptrdiff_t;
        using value_type        = T;
        using pointer           = T*;
        using reference         = T&;

        Iterator(pointer ptr) : m_ptr(ptr) {}

        reference operator*() const { return *m_ptr; }
        pointer operator->() { return m_ptr; }


        Iterator& operator++() { m_ptr++; return *this; }  
        Iterator& operator--() { m_ptr--; return *this; }  

        Iterator operator++(int) { Iterator tmp = *this; ++(*this); return tmp; }
        Iterator operator--(int) { Iterator tmp = *this; --(*this); return tmp; } 
        Iterator& operator[](const difference_type  idx) { return m_ptr[idx]; }  
        Iterator& operator+=(difference_type rhs) {m_ptr += rhs; return *this;}
        Iterator& operator-=(difference_type rhs) {m_ptr -= rhs; return *this;}

        Iterator operator+(const Iterator& rhs) {return Iterator(m_ptr+&(*rhs));} 
        difference_type operator-(const Iterator& rhs) const {return m_ptr-&(*rhs);}
        Iterator operator+(difference_type rhs) const {return Iterator(m_ptr+rhs);}
        Iterator operator-(difference_type rhs) const {return Iterator(m_ptr-rhs);}
        friend Iterator operator+(difference_type lhs, const Iterator& rhs) {return Iterator(lhs+ &(*rhs));}
        friend Iterator operator-(difference_type lhs, const Iterator& rhs) {return Iterator(lhs-&(*rhs));}
        
        bool operator==(const Iterator& rhs) const {return m_ptr == &(*rhs);}
        bool operator!=(const Iterator& rhs) const {return m_ptr != &(*rhs);}
        bool operator>(const Iterator& rhs) const {return m_ptr > &(*rhs);}
        bool operator<(const Iterator& rhs) const {return m_ptr < &(*rhs);}
        bool operator>=(const Iterator& rhs) const {return m_ptr >= &(*rhs);}
        bool operator<=(const Iterator& rhs) const {return m_ptr <= &(*rhs);}

    private:
        pointer m_ptr;
    };


    const std::size_t N;
    std::unique_ptr<T[]> arr;

public:
    UniquePtrArray(const std::size_t N_) : N{N_}, arr{new T[N_]} {}
    UniquePtrArray(const std::size_t N_, const T& val_) : N{N_}, arr{new T[N_]} {
        this->fill(val_);
    }
    UniquePtrArray(const std::size_t N_, const T&& val_) : N{N_}, arr{new T[N_]} {
        this->fill(val_);
    }

    T& at(const std::size_t idx) {
        if (idx >= N)
            std::out_of_range("Idx out of range of array");
        return arr[idx];
    }

    T& operator[](const std::size_t idx) {
        return arr[idx];
    }

    T& front() const {
        return arr[0];
    }

    T& back() const {
        return arr[N-1];
    }

    T* data() const {
        return arr.get();
    }

    Iterator begin() const {
        return arr.get();
    }

    Iterator end() const {
        return arr.get() + N;
    }

    std::reverse_iterator<Iterator> rbegin() const {
        return std::make_reverse_iterator(this->end());
    }

    std::reverse_iterator<Iterator> rend() const {
        return std::make_reverse_iterator(this->begin());
    }

    bool empty() const {
        return N == 0;
    }

    std::size_t size() const {
        return N;
    }

    std::size_t max_size() const {
        return N;
    }

    void fill( const T& value ) {
        std::fill(this->begin(), this->end(), value);
    }
};

#endif