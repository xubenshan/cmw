#include <cstdint>
#include <iostream>
#include <memory>
#include <string>
#include <tuple>
#include <vector>

#include <cmw/croutine/croutine_factory.h>
#include <cmw/data/data_dispatcher.h>
#include <cmw/data/data_visitor.h>

namespace {
using namespace hnu::cmw;
using croutine::RoutineState;

template <typename T>
void Send(uint64_t channel, const T& value) {
    data::DataDispatcher<T>::Instance()->Dispatch(channel, std::make_shared<T>(value));
}

#define CHECK(expr) do { if (!(expr)) { \
    std::cerr << __LINE__ << ": " << #expr << " failed\n"; return 1; \
} } while (false)

template <typename... Inputs>
int CheckCancelledFusion(uint64_t first_channel) {
    std::vector<std::weak_ptr<int>> samples;
    {
        std::vector<data::VisitorConfig> channels;
        for (size_t i = 0; i < sizeof...(Inputs); ++i) channels.emplace_back(first_channel + i, 4);
        auto visitor = std::make_shared<data::DataVisitor<Inputs...>>(channels);
        auto factory = croutine::CreateRoutineFactory([&](const auto&... msgs) {
            samples = {msgs...};
            croutine::CRoutine::Yield();
        }, visitor);
        croutine::CRoutine routine(factory.create_routine());
        visitor->RegisterNotifyCallback([&] { routine.Wake(); });
        CHECK(routine.Resume() == RoutineState::DATA_WAIT);
        // AllLatest triggers on the first channel, so publish it last.
        for (size_t i = channels.size(); i > 0; --i) Send(channels[i - 1].channel_id, 1);
        CHECK(routine.Resume() == RoutineState::READY);
        CHECK(samples.size() == channels.size());
        routine.Stop();
    }
    // The visitor's history and the suspended callback have both been destroyed.
    for (const auto& sample : samples) CHECK(sample.expired());
    return 0;
}
}  // namespace

int main() {
    int failures = CheckCancelledFusion<int, int>(10);
    failures += CheckCancelledFusion<int, int, int>(20);
    failures += CheckCancelledFusion<int, int, int, int>(30);
    CHECK(failures == 0);

    using Visitor = data::DataVisitor<int, std::string, double, uint64_t>;
    const std::vector<data::VisitorConfig> channels{{1, 4}, {2, 4}, {3, 4}, {4, 4}};
    auto visitor = std::make_shared<Visitor>(channels);
    using Frame = std::tuple<int, std::string, double, uint64_t>;
    std::vector<Frame> frames;
    auto factory = croutine::CreateRoutineFactory(
        [&](const std::shared_ptr<int>& a, const std::shared_ptr<std::string>& b,
            const std::shared_ptr<double>& c, const std::shared_ptr<uint64_t>& d) {
            if (*a == 12) croutine::CRoutine::Yield();
            frames.emplace_back(*a, *b, *c, *d);
        }, visitor);
    // Drive the actual coroutine explicitly so publication and consumption
    // have a deterministic order, even when other inputs change in between.
    croutine::CRoutine routine(factory.create_routine());
    factory.GetDataVisitor()->RegisterNotifyCallback([&] { routine.Wake(); });
    CHECK(routine.Resume() == RoutineState::DATA_WAIT);

    Send(2, std::string("old"));
    Send(3, 1.25);
    Send(1, 10);  // No fourth input yet.
    CHECK(routine.Resume() == RoutineState::DATA_WAIT);
    CHECK(frames.empty());

    Send(4, uint64_t{100});
    Send(2, std::string("new"));
    CHECK(routine.state() == RoutineState::DATA_WAIT);
    Send(1, 11);
    Send(4, uint64_t{101});  // A later update must not change the queued frame.
    CHECK(routine.Resume() == RoutineState::READY);
    CHECK(frames.size() == 1 && frames.front() == Frame(11, "new", 1.25, 100));
    CHECK(routine.Resume() == RoutineState::DATA_WAIT);

    Send(3, 2.5);
    CHECK(routine.state() == RoutineState::DATA_WAIT);
    Send(1, 12);
    CHECK(routine.Resume() == RoutineState::READY);  // Inside the four-input callback.
    CHECK(frames.size() == 1);
    CHECK(routine.Resume() == RoutineState::READY);  // Finishes without a new input.
    CHECK(frames.size() == 2 && frames.back() == Frame(12, "new", 2.5, 101));
    CHECK(routine.Resume() == RoutineState::DATA_WAIT);
    CHECK(frames.size() == 2);
    return 0;
}
