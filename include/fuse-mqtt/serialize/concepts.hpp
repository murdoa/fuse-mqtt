#ifndef FUSE_MQTT_CONCEPTS_HPP
#define FUSE_MQTT_CONCEPTS_HPP

#include <type_traits>

template<typename T>
concept bool Integral = std::is_integral_v<T> && (sizeof(T) <= 8);

template<typename T>
concept bool Union = std::is_union_v<T> && requires (T x) { x.value; };

template<typename T>
concept bool Enum = std::is_enum_v<T>;

#include <boost/fusion/include/is_sequence.hpp>
#include <boost/fusion/include/for_each.hpp>
template<typename T>
concept bool FusionSequence = boost::fusion::traits::is_sequence<T>::value;

template<typename T>
concept bool BetterEnum = requires (T x) {
    typename T::_enumerated;
    x._to_string;
    x._values;
};

#endif