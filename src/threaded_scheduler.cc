#include <synapse/threaded_scheduler.h>

#include <condition_variable>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>

namespace synapse {
namespace impl {

struct Task {
  std::function<void()> callback;
  std::chrono::steady_clock::time_point time;
};

struct TaskComparator {
  bool operator()(const std::unique_ptr<Task>& lhs,
                  const std::unique_ptr<Task>& rhs) const {
    return lhs->time > rhs->time;
  }
};

struct ThreadedSchedulerData {
  std::priority_queue<std::unique_ptr<Task>, std::vector<std::unique_ptr<Task>>,
                      TaskComparator>
      tasks;
  std::mutex mutex;
  std::condition_variable cv;
  std::thread worker;
  bool stop = false;
};

}  // namespace impl

ThreadedScheduler::ThreadedScheduler()
    : data_(std::make_unique<impl::ThreadedSchedulerData>()) {
  data_->worker = std::thread([this]() {
    while (true) {
      std::unique_lock<std::mutex> lock(data_->mutex);

      if (data_->stop && data_->tasks.empty()) {
        return;
      }

      if (data_->tasks.empty()) {
        data_->cv.wait(lock,
                       [this] { return data_->stop || !data_->tasks.empty(); });
      } else {
        auto next_time = data_->tasks.top()->time;
        data_->cv.wait_until(lock, next_time, [this, next_time] {
          return data_->stop ||
                 (!data_->tasks.empty() &&
                  data_->tasks.top()->time < next_time) ||
                 std::chrono::steady_clock::now() >= next_time;
        });
      }

      if (data_->stop && data_->tasks.empty()) {
        return;
      }

      auto now = std::chrono::steady_clock::now();
      while (!data_->tasks.empty() && data_->tasks.top()->time <= now) {
        std::unique_ptr<impl::Task> task = std::move(
            const_cast<std::unique_ptr<impl::Task>&>(data_->tasks.top()));
        data_->tasks.pop();

        lock.unlock();
        if (task->callback) {
          task->callback();
        }
        lock.lock();
        now = std::chrono::steady_clock::now();
      }
    }
  });
}

ThreadedScheduler::~ThreadedScheduler() {
  {
    std::lock_guard<std::mutex> lock(data_->mutex);
    data_->stop = true;
  }
  data_->cv.notify_all();
  if (data_->worker.joinable()) {
    data_->worker.join();
  }
}

void ThreadedScheduler::schedule(std::function<void()> callback,
                                 std::chrono::milliseconds delay) {
  {
    std::lock_guard<std::mutex> lock(data_->mutex);
    if (data_->stop) {
      return;
    }
    auto task = std::make_unique<impl::Task>();
    task->callback = std::move(callback);
    task->time = std::chrono::steady_clock::now() + delay;

    data_->tasks.push(std::move(task));
  }
  data_->cv.notify_all();
}

}  // namespace synapse
