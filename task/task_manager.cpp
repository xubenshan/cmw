#include <cmw/task/task_manager.h>

#include <algorithm>
#include <atomic>

#include <cmw/common/global_data.h>
#include <cmw/scheduler/scheduler_factory.h>
#include <cmw/state.h>

namespace hnu {
namespace cmw {

namespace {
std::atomic<TaskManager*> instance{nullptr};
std::mutex instance_mutex;
}  // namespace

AsyncTaskError::AsyncTaskError(AsyncError code)
    : std::runtime_error(code == AsyncError::QUEUE_FULL ? "Async queue is full" :
                         code == AsyncError::TIMEOUT ? "Async submission timed out" :
                         "Async task manager is shut down"),
      code_(code) {}

TaskManager* TaskManager::Instance(bool create_if_needed) {
    auto* manager = instance.load(std::memory_order_acquire);
    if (!manager) {
        // CleanUp must also wait for a concurrent first submission to finish
        // registering workers before the scheduler starts shutting down.
        std::lock_guard<std::mutex> lock(instance_mutex);
        manager = instance.load(std::memory_order_relaxed);
        if (!manager && create_if_needed) {
            manager = new TaskManager;
            instance.store(manager, std::memory_order_release);
        }
    }
    return manager;
}

void TaskManager::CleanUp() {
    if (auto* manager = Instance(false)) manager->Shutdown();
}

TaskManager::TaskManager() {
    stats_.capacity = common::GlobalData::Instance()->Config().scheduler_conf.async_queue_capacity;
    if (IsShutdown()) {
        stopped_ = true;
        return;
    }
    auto* scheduler = scheduler::Instance();
    const auto count = scheduler ? scheduler->TaskPoolSize() : 0;
    workers_.reserve(count);
    for (uint32_t i = 0; i < count; ++i) {
        auto worker = std::make_unique<Worker>();
        worker->name = "/internal/task" + std::to_string(i);
        worker->id = common::GlobalData::RegisterTaskName(worker->name);
        if (scheduler->CreateTask([this, ptr = worker.get()] { RunWorker(ptr); }, worker->name)) {
            workers_.push_back(std::move(worker));
        } else {
            AERROR << "Unable to register Async worker " << worker->name;
        }
    }
    if (workers_.empty()) stopped_ = true;
}

TaskManager::~TaskManager() { Shutdown(); }

AsyncQueueStats TaskManager::Stats() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return stats_;
}

void TaskManager::Submit(std::unique_ptr<Task> task, std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(mutex_);
    ++stats_.submitted;
    const auto closed = [this] { return stopped_ || IsShutdown(); };
    if (!closed() && queue_.size() == stats_.capacity) {
        // Waiting inside a coroutine could exhaust the same worker group
        // that must provide a free slot. Never block a scheduler thread here.
        if (timeout.count() <= 0 || croutine::CRoutine::GetCurrentRoutine()) {
            ++stats_.rejected_full;
            lock.unlock();
            return task->Reject(AsyncError::QUEUE_FULL);
        }
        ++stats_.waiting;
        using Clock = std::chrono::steady_clock;
        const auto now = Clock::now();
        const auto max = std::chrono::duration_cast<std::chrono::milliseconds>(
            Clock::time_point::max() - now);
        const auto deadline = timeout < max ? now + timeout : Clock::time_point::max();
        const bool ready = space_.wait_until(lock, deadline, [&] {
            return closed() || queue_.size() < stats_.capacity;
        });
        --stats_.waiting;
        if (!ready) {
            ++stats_.timed_out;
            lock.unlock();
            return task->Reject(AsyncError::TIMEOUT);
        }
    }
    if (closed()) {
        ++stats_.rejected_shutdown;
        lock.unlock();
        return task->Reject(AsyncError::SHUTDOWN);
    }
    queue_.push_back(std::move(task));
    ++stats_.accepted;
    ++stats_.pending;
    stats_.high_watermark = std::max(stats_.high_watermark, stats_.pending);
    for (auto& worker : workers_) {
        if (!worker->idle) continue;
        worker->idle = false;
        ++stats_.wakeups;
        const auto id = worker->id;
        lock.unlock();
        scheduler::Instance()->NotifyTask(id);
        return;
    }
}

void TaskManager::RunWorker(Worker* worker) {
    for (;;) {
        {
            std::unique_lock<std::mutex> lock(mutex_);
            if (stopped_) return;
            if (queue_.empty()) {
                // Publish idleness before yielding. Classic latches a notify
                // that arrives between unlocking and the context switch.
                worker->idle = true;
                lock.unlock();
                croutine::CRoutine::Yield(croutine::RoutineState::DATA_WAIT);
                continue;
            }
            worker->idle = false;
            worker->active = std::move(queue_.front());
            queue_.pop_front();
            --stats_.pending;
            ++stats_.running;
        }
        space_.notify_one();
        worker->active->Run();
        worker->active.reset();
        {
            std::lock_guard<std::mutex> lock(mutex_);
            --stats_.running;
            ++stats_.completed;
        }
        // A hot Async queue must also share its group with other routines.
        croutine::CRoutine::Yield(croutine::RoutineState::READY);
    }
}

void TaskManager::CheckShutdownContext() {
    const auto* current = croutine::CRoutine::GetCurrentRoutine();
    if (!current) return;
    const auto* manager = Instance(false);
    if (!manager) return;
    for (const auto& worker : manager->workers_) {
        if (worker->id == current->id()) {
            throw std::logic_error("An Async task cannot shut down its own worker pool");
        }
    }
}

void TaskManager::Shutdown() {
    CheckShutdownContext();
    std::deque<std::unique_ptr<Task>> cancelled;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopped_) return;
        stopped_ = true;
        cancelled.swap(queue_);
        stats_.cancelled += stats_.pending;
        stats_.pending = 0;
    }
    space_.notify_all();
    for (auto& task : cancelled) task->Reject(AsyncError::SHUTDOWN);
    cancelled.clear();

    for (auto& worker : workers_) {
        scheduler::Instance()->RemoveTask(worker->name);
        // RemoveTask waits for executing code to return or yield. An active
        // job still present now was suspended and can no longer be resumed.
        if (worker->active) {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                --stats_.running;
                ++stats_.cancelled;
            }
            worker->active->Reject(AsyncError::SHUTDOWN);
            worker->active.reset();
        }
    }
}

}  // namespace cmw
}  // namespace hnu
