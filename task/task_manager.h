#ifndef CMW_TASK_TASK_MANAGER_H_
#define CMW_TASK_TASK_MANAGER_H_

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <cmw/croutine/croutine.h>

namespace hnu {
namespace cmw {

enum class AsyncError { QUEUE_FULL, TIMEOUT, SHUTDOWN };

class AsyncTaskError : public std::runtime_error {
 public:
    explicit AsyncTaskError(AsyncError code);
    AsyncError code() const noexcept { return code_; }

 private:
    AsyncError code_;
};

// submitted = accepted + waiting + rejected_full + timed_out + rejected_shutdown
// accepted = pending + running + completed + cancelled
struct AsyncQueueStats {
    uint32_t capacity = 0;
    uint64_t submitted = 0, accepted = 0, waiting = 0;
    uint64_t pending = 0, running = 0, completed = 0, cancelled = 0;
    uint64_t rejected_full = 0, timed_out = 0, rejected_shutdown = 0;
    uint64_t high_watermark = 0, wakeups = 0;
};

class TaskManager {
 public:
    static TaskManager* Instance(bool create_if_needed = true);
    static void CleanUp();
    // Reject self-removal before Clear changes global shutdown state.
    static void CheckShutdownContext();
    ~TaskManager();

    void Shutdown();
    AsyncQueueStats Stats() const;

    template <typename F, typename... Args>
    auto Enqueue(F&& func, Args&&... args)
        -> std::future<typename std::result_of<F(Args...)>::type> {
        return EnqueueFor(std::chrono::milliseconds::zero(), std::forward<F>(func),
                          std::forward<Args>(args)...);
    }

    template <typename F, typename... Args>
    auto EnqueueFor(std::chrono::milliseconds timeout, F&& func, Args&&... args)
        -> std::future<typename std::result_of<F(Args...)>::type> {
        using Result = typename std::result_of<F(Args...)>::type;
        auto call = std::bind(std::forward<F>(func), std::forward<Args>(args)...);
        auto task = std::make_unique<Job<Result, decltype(call)>>(std::move(call));
        auto result = task->promise.get_future();
        Submit(std::move(task), timeout);
        return result;
    }

 private:
    TaskManager();
    struct Task {
        virtual ~Task() = default;
        virtual void Run() = 0;
        virtual void Reject(AsyncError reason) = 0;
    };

    template <typename R, typename F>
    static void Invoke(std::promise<R>& promise, F& call) { promise.set_value(call()); }

    template <typename F>
    static void Invoke(std::promise<void>& promise, F& call) {
        call();
        promise.set_value();
    }

    template <typename R, typename F>
    struct Job final : Task {
        explicit Job(F&& fn) : call(std::move(fn)) {}

        void Run() override {
            try {
                Invoke(promise, call);
            } catch (...) {
                promise.set_exception(std::current_exception());
            }
        }
        void Reject(AsyncError reason) override {
            promise.set_exception(std::make_exception_ptr(AsyncTaskError(reason)));
        }

        F call;
        std::promise<R> promise;
    };

    struct Worker {
        uint64_t id;
        std::string name;
        bool idle = false;
        // Removing a suspended coroutine does not unwind its stack. Own the
        // callable and its promise here so Shutdown can settle them explicitly.
        std::unique_ptr<Task> active;
    };

    void Submit(std::unique_ptr<Task> task, std::chrono::milliseconds timeout);
    void RunWorker(Worker* worker);

    mutable std::mutex mutex_;
    std::condition_variable space_;
    bool stopped_ = false;
    AsyncQueueStats stats_;
    std::deque<std::unique_ptr<Task>> queue_;
    std::vector<std::unique_ptr<Worker>> workers_;
};

}  // namespace cmw
}  // namespace hnu

#endif
