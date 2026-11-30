/**
 * FNV-1a, non-cryptogrpahic hash.
 *
 * Used by producers to map record keys to partitions so that every records with
 * a given key go to the same partition and maintain order.
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace tributary {

/**
 * 32-bit FNV-1a of data.
 *
 *  ""  -> 0x811c9dc5
 *  "a" -> 0xe40c292c
 */
inline uint32_t Fnv1a32(std::string_view data) {
    uint32_t hash = 0x811c9dc5u;  // offset basis

    for (const char c : data) {
        hash ^= static_cast<uint8_t>(c);
        hash *= 0x01000193u;  // FNV prime
    }

    return hash;
}

}  // namespace tributary
