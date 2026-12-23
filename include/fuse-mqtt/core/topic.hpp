#ifndef FUSE_MQTT_TOPIC_HPP
#define FUSE_MQTT_TOPIC_HPP

// MQTT 3.1.1 topic name / topic filter validation and matching (section 4.7).
// All functions are allocation-free.

#include <cstddef>
#include <string_view>

namespace fusemqtt::topic {

inline constexpr std::size_t max_length = 65'535;

// A topic name, as used in PUBLISH: no wildcards, non-empty.
constexpr bool valid_name(std::string_view t) {
    if (t.empty() || t.size() > max_length)
        return false;
    for (char c : t)
        if (c == '+' || c == '#' || c == '\0')
            return false;
    return true;
}

// A topic filter, as used in SUBSCRIBE: '+' must occupy a whole level and
// '#' must occupy the whole last level.
constexpr bool valid_filter(std::string_view f) {
    if (f.empty() || f.size() > max_length)
        return false;
    for (std::size_t i = 0; i < f.size(); ++i) {
        const char c = f[i];
        if (c == '\0')
            return false;
        if (c == '+' || c == '#') {
            const bool starts_level = i == 0 || f[i - 1] == '/';
            const bool ends_level = i + 1 == f.size() || f[i + 1] == '/';
            if (!starts_level || !ends_level)
                return false;
            if (c == '#' && i + 1 != f.size())
                return false;
        }
    }
    return true;
}

namespace detail {
    // s[from, to), to clamped to the end. Unlike substr it cannot throw:
    // callers pass from <= s.size().
    constexpr std::string_view slice(std::string_view s, std::size_t from, std::size_t to) {
        return { s.data() + from, (to < s.size() ? to : s.size()) - from };
    }
}

// Does topic name `t` match topic filter `f`? Assumes both are valid.
// Wildcards at the first level do not match topics starting with '$'.
constexpr bool matches(std::string_view f, std::string_view t) {
    if (!t.empty() && t[0] == '$' && !f.empty() && (f[0] == '+' || f[0] == '#'))
        return false;

    std::size_t fi = 0;
    std::size_t ti = 0;
    while (true) {
        const std::size_t fe = f.find('/', fi);
        const std::size_t te = t.find('/', ti);
        const std::string_view flevel = detail::slice(f, fi, fe);
        const std::string_view tlevel = detail::slice(t, ti, te);

        if (flevel == "#")
            return true;
        if (flevel != "+" && flevel != tlevel)
            return false;

        const bool f_last = fe == std::string_view::npos;
        const bool t_last = te == std::string_view::npos;
        if (t_last) {
            if (f_last)
                return true;
            // "a/#" matches "a": the remaining filter must be exactly "/#".
            return detail::slice(f, fe, f.size()) == "/#";
        }
        if (f_last)
            return false;
        fi = fe + 1;
        ti = te + 1;
    }
}

} // namespace fusemqtt::topic

#endif
