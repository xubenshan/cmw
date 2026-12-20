#include <algorithm>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <vector>

#include <cmw/serialize/data_stream.h>
#include <cmw/serialize/serializable.h>

namespace {

using hnu::cmw::serialize::DataStream;
using hnu::cmw::serialize::Serializable;

struct BenchmarkMessage : public Serializable {
    uint64_t sequence = 0;
    std::vector<uint32_t> payload;

    SERIALIZE(sequence, payload)
};

uint64_t Percentile(std::vector<uint64_t> samples, double percentile) {
    std::sort(samples.begin(), samples.end());
    const size_t index = static_cast<size_t>(
        percentile * static_cast<double>(samples.size() - 1));
    return samples[index];
}

}  // namespace

int main() {
    constexpr size_t warmup_iterations = 1000;
    constexpr size_t measured_iterations = 10000;

    BenchmarkMessage input;
    input.payload.resize(1024);
    for (size_t index = 0; index < input.payload.size(); ++index) {
        input.payload[index] = static_cast<uint32_t>(index);
    }

    for (size_t index = 0; index < warmup_iterations; ++index) {
        DataStream stream;
        stream << input;
        BenchmarkMessage output;
        stream >> output;
    }

    std::vector<uint64_t> samples;
    samples.reserve(measured_iterations);
    for (size_t index = 0; index < measured_iterations; ++index) {
        const auto start = std::chrono::steady_clock::now();
        DataStream stream;
        stream << input;
        BenchmarkMessage output;
        stream >> output;
        const auto end = std::chrono::steady_clock::now();
        samples.push_back(static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(end - start)
                .count()));
    }

    std::cout << "serialization_round_trip"
              << " payload_bytes=" << input.payload.size() * sizeof(uint32_t)
              << " p50_ns=" << Percentile(samples, 0.50)
              << " p99_ns=" << Percentile(samples, 0.99)
              << " max_ns=" << *std::max_element(samples.begin(), samples.end())
              << '\n';
    return 0;
}

