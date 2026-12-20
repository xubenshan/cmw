#include <cmw/benchmark/transport_stats.h>

#include <cmath>
#include <iostream>
#include <limits>

namespace {

using cmw_bench::DeliveryStats;

#define CHECK(condition)                                                        \
    do {                                                                        \
        if (!(condition)) {                                                     \
            std::cerr << __FILE__ << ':' << __LINE__ << " failed " #condition   \
                      << '\n';                                                  \
            return false;                                                       \
        }                                                                       \
    } while (false)

bool CheckMissingAndRepeated() {
    DeliveryStats stats(5, 1);
    stats.Record(0, 1, 10);
    stats.Record(0, 5, 30);
    stats.Record(0, 2, 20);
    stats.Record(0, 2, 999);
    stats.Record(0, 0, 999);
    stats.Record(0, 6, 999);
    stats.Record(1, 3, 999);
    CHECK(!stats.Complete() && stats.Received() == 3);
    const auto s = stats.Summarize(500000000);
    CHECK(s.expected == 5 && s.received == 3 && s.lost == 2);
    CHECK(s.duplicates == 1 && s.out_of_order == 1 && s.invalid == 3);
    CHECK(s.throughput_msg_per_s == 6 && s.loss_pct == 40);
    CHECK(s.duplicate_pct == 25 && std::abs(s.out_of_order_pct - 100.0 / 3) < 1e-9);
    CHECK(s.p50_ns == 20 && s.p95_ns == 30 && s.max_ns == 30);

    // Summarizing a partial run must not disturb subsequent accounting.
    stats.Record(0, 3, 15);
    stats.Record(0, 4, 25);
    CHECK(stats.Complete());
    const auto complete = stats.Summarize(0);
    CHECK(complete.received == 5 && complete.lost == 0 && complete.out_of_order == 3);
    CHECK(complete.throughput_msg_per_s == 0 && complete.p50_ns == 20);
    return true;
}

bool CheckMultipleConsumers() {
    DeliveryStats stats(2, 2);
    stats.Record(0, 2, 4);
    stats.Record(1, 1, 1);
    stats.Record(1, 2, 2);
    stats.Record(1, 1, 99);
    CHECK(!stats.Complete() && stats.Received() == 3);
    CHECK(stats.Summarize(1).out_of_order == 0);
    stats.Record(0, 1, 3);
    CHECK(stats.Complete());
    const auto s = stats.Summarize(2000000000);
    CHECK(s.expected == 4 && s.received == 4 && s.lost == 0);
    CHECK(s.duplicates == 1 && s.out_of_order == 1 && s.invalid == 0);
    CHECK(s.duplicate_pct == 20 && s.out_of_order_pct == 25);
    CHECK(s.p50_ns == 2 && s.max_ns == 4 && s.throughput_msg_per_s == 2);
    return true;
}

bool CheckEmptyAndBounds() {
    DeliveryStats waiting(8, 2);
    CHECK(!waiting.Complete());
    const auto empty = waiting.Summarize(0);
    CHECK(empty.lost == 16 && empty.loss_pct == 100 && empty.throughput_msg_per_s == 0);
    CHECK(empty.duplicate_pct == 0 && empty.out_of_order_pct == 0);
    CHECK(empty.p50_ns == 0 && empty.p95_ns == 0 && empty.p99_ns == 0 &&
          empty.p999_ns == 0 && empty.max_ns == 0);
    DeliveryStats zero(0, 1);
    zero.Record(0, 1, 42);
    CHECK(zero.Complete() && zero.Summarize(0).invalid == 1);
    CHECK(zero.Summarize(0).loss_pct == 0);
    DeliveryStats no_consumers(3, 0);
    CHECK(no_consumers.Complete() && no_consumers.Summarize(1).expected == 0);
    try {
        DeliveryStats too_many(std::numeric_limits<uint64_t>::max(), 2);
        return false;
    } catch (const std::length_error&) {
        return true;
    }
}

bool CheckPercentiles() {
    DeliveryStats stats(1000, 1);
    stats.Record(0, 1, 1000);
    CHECK(stats.Summarize(1).p999_ns == 1000);
    for (uint64_t i = 2; i <= 1000; ++i) {
        stats.Record(0, i, 1001 - i);
    }
    const auto s = stats.Summarize(1000000000);
    CHECK(s.p50_ns == 500 && s.p95_ns == 950 && s.p99_ns == 990);
    CHECK(s.p999_ns == 999 && s.max_ns == 1000);
    CHECK(s.throughput_msg_per_s == 1000 && s.out_of_order == 0);
    return true;
}

}  // namespace

int main() {
    return CheckMissingAndRepeated() && CheckMultipleConsumers() &&
           CheckEmptyAndBounds() && CheckPercentiles() ? 0 : 1;
}
