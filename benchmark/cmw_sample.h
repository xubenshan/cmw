#ifndef CMW_BENCHMARK_CMW_SAMPLE_H_
#define CMW_BENCHMARK_CMW_SAMPLE_H_

#include <cstddef>
#include <cstdint>
#include <string>

#include <cmw/serialize/data_stream.h>
#include <cmw/serialize/serializable.h>

namespace cmw_bench {
using hnu::cmw::serialize::DataStream;

// Loans are local to one host. Use memcpy for the two potentially unaligned
// native-endian integers. The business payload starts immediately after them.
constexpr size_t kLoanHeaderBytes = 2 * sizeof(uint64_t);

// Fold all three sequence bytes covered by the 16-million-message limit.
// Vary the pattern within the frame as well as across queue rotations.
inline uint8_t PatternStart(uint64_t sequence) {
    return static_cast<uint8_t>(0xa5u ^ sequence ^ (sequence >> 8) ^ (sequence >> 16));
}

inline void FillPayload(uint8_t* data, size_t size, uint64_t sequence) {
    uint8_t value = PatternStart(sequence);
    for (size_t i = 0; i < size; ++i) data[i] = value++;
}

inline bool CheckPayload(const uint8_t* data, size_t size, uint64_t sequence) {
    uint8_t value = PatternStart(sequence);
    uint8_t mismatch = 0;
    for (size_t i = 0; i < size; ++i) mismatch |= data[i] ^ value++;
    return mismatch == 0;
}

struct Sample : public hnu::cmw::serialize::Serializable {
    uint64_t sequence = 0;  // zero is reserved for discovery and warm-up
    uint64_t timestamp_ns = 0;
    std::string payload;
    SERIALIZE(sequence, timestamp_ns, payload)
};

}  // namespace cmw_bench
#endif
