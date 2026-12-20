#ifndef CMW_BENCHMARK_TRANSPORT_STATS_H_
#define CMW_BENCHMARK_TRANSPORT_STATS_H_

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <vector>

namespace cmw_bench {

struct Summary {
    uint64_t expected = 0;
    uint64_t received = 0;
    uint64_t lost = 0;
    uint64_t duplicates = 0;
    uint64_t out_of_order = 0;
    uint64_t invalid = 0;
    uint64_t p50_ns = 0;
    uint64_t p95_ns = 0;
    uint64_t p99_ns = 0;
    uint64_t p999_ns = 0;
    uint64_t max_ns = 0;
    double throughput_msg_per_s = 0;
    double loss_pct = 0;
    double duplicate_pct = 0;
    double out_of_order_pct = 0;
};

// Callers synchronize access. Each (consumer, sequence) is one expected delivery.
class DeliveryStats {
 public:
    DeliveryStats(uint64_t count, size_t consumers) : count_(count) {
        if (consumers != 0 && count > latencies_.max_size() / consumers) {
            throw std::length_error("too many expected deliveries");
        }
        const size_t expected = static_cast<size_t>(count) * consumers;
        seen_.resize(expected);
        highest_.resize(consumers);
        latencies_.reserve(expected);
    }

    void Record(size_t consumer, uint64_t sequence, uint64_t latency_ns) {
        if (consumer >= highest_.size() || sequence == 0 || sequence > count_) {
            ++invalid_;
            return;
        }
        const size_t index = consumer * count_ + (sequence - 1);
        if (seen_[index]) {
            ++duplicates_;
            return;
        }
        seen_[index] = true;
        if (sequence < highest_[consumer]) {
            ++out_of_order_;
        } else {
            highest_[consumer] = sequence;
        }
        latencies_.push_back(latency_ns);
    }

    bool Complete() const { return latencies_.size() == seen_.size(); }
    uint64_t Received() const { return latencies_.size(); }

    Summary Summarize(uint64_t elapsed_ns) const {
        Summary result;
        result.expected = seen_.size();
        result.received = Received();
        result.lost = result.expected - result.received;
        result.duplicates = duplicates_;
        result.out_of_order = out_of_order_;
        result.invalid = invalid_;
        if (result.expected != 0) {
            result.loss_pct = 100.0 * result.lost / result.expected;
        }
        if (latencies_.empty()) {
            return result;
        }
        // Duplicates are a share of all in-range arrivals. Only first arrivals
        // contribute to reordering, throughput and latency percentiles.
        result.duplicate_pct = 100.0 * duplicates_ / (result.received + duplicates_);
        result.out_of_order_pct = 100.0 * out_of_order_ / result.received;
        if (elapsed_ns != 0) {
            result.throughput_msg_per_s = 1e9 * result.received / elapsed_ns;
        }

        auto sorted = latencies_;
        std::sort(sorted.begin(), sorted.end());
        // Nearest rank in [1, n] is ceil(n * per_mille / 1000). Split n to
        // avoid overflow and round-off at exact percentile boundaries.
        const auto percentile = [&sorted](size_t per_mille) {
            const size_t n = sorted.size();
            const size_t rank = (n / 1000) * per_mille +
                                ((n % 1000) * per_mille + 999) / 1000;
            return sorted[rank - 1];
        };
        result.p50_ns = percentile(500);
        result.p95_ns = percentile(950);
        result.p99_ns = percentile(990);
        result.p999_ns = percentile(999);
        result.max_ns = sorted.back();
        return result;
    }

 private:
    uint64_t count_;
    std::vector<bool> seen_;
    std::vector<uint64_t> highest_;
    std::vector<uint64_t> latencies_;
    uint64_t duplicates_ = 0;
    uint64_t out_of_order_ = 0;
    uint64_t invalid_ = 0;
};

}  // namespace cmw_bench

#endif  // CMW_BENCHMARK_TRANSPORT_STATS_H_
