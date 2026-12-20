#include <cmw/base/concurrent_object_pool.h>
#include <cmw/croutine/croutine_context.h>

#include <atomic>
#include <cstdint>
#include <iostream>
#include <thread>
#include <vector>

using Context = hnu::cmw::croutine::RoutineContext;
using Pool = hnu::cmw::base::CCObjectPool<Context>;

int main() {
    if (std::make_shared<Pool>(0)->GetObject()) return 1;
    auto pool = std::make_shared<Pool>(2);
    auto a = pool->GetObject(), b = pool->GetObject();
    if (!a || !b || a == b || pool->GetObject()) return 2;
    // Checking only the first slot would miss an 8-byte offset in the stride.
    for (auto* context : {a.get(), b.get()}) {
        const auto* top = context->stack + sizeof(context->stack);
        if (reinterpret_cast<std::uintptr_t>(top) % 16 != 0) {
            std::cerr << "Misaligned coroutine stack in context pool\n";
            return 9;
        }
    }
    const auto first = a.get(), second = b.get();
    a.reset();
    b.reset();

    std::atomic<bool> occupied[2]{{false}, {false}};
    std::atomic<bool> valid{true};
    std::atomic<int> ready{0};
    std::vector<std::thread> workers;
    for (int i = 0; i < 4; ++i) {
        workers.emplace_back([&] {
            ++ready;
            while (ready.load() != 4) std::this_thread::yield();
            for (int n = 0; n < 20000 && valid; ) {
                auto slot = pool->GetObject();
                if (!slot) {
                    std::this_thread::yield();
                    continue;
                }
                const int index = slot.get() == first ? 0 : 1;
                if ((index && slot.get() != second) || occupied[index].exchange(true)) {
                    valid = false;
                    break;
                }
                slot->sp = slot->stack + (++n % 1024);
                occupied[index] = false;
            }
        });
    }
    for (auto& worker : workers) worker.join();
    a = pool->GetObject();
    b = pool->GetObject();
    if (!valid || !a || !b || a == b || pool->GetObject()) {
        std::cerr << "Duplicate checkout or missing context after concurrent reuse\n";
        return 3;
    }
    std::weak_ptr<Pool> weak = pool;
    pool.reset();
    if (weak.expired()) return 4;
    a.reset();
    b.reset();
    if (!weak.expired()) return 5;

    struct Item { explicit Item(int x) : value(x) {} int value; };
    auto items = std::make_shared<hnu::cmw::base::CCObjectPool<Item>>(1);
    try {
        items->GetObject();
        return 8;
    } catch (const std::logic_error&) {
        // The uninitialized slot must be returned even when initialization fails.
    }
    items->ConstructAll(42);
    if (items->GetObject()->value != 42) return 6;
    if (items->ConstructObject(17)->value != 17) return 7;
    return 0;
}
