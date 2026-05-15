#ifndef SYNAPSE_THREADED_SCHEDULER_H_
#define SYNAPSE_THREADED_SCHEDULER_H_

#include <synapse/scheduler.h>

#include <memory>

namespace synapse {

namespace impl {
struct ThreadedSchedulerData;
}

class ThreadedScheduler : public Scheduler {
 public:
  ThreadedScheduler();
  ~ThreadedScheduler() override;

  void schedule(std::function<void()> callback,
                std::chrono::milliseconds delay) override;

 private:
  std::unique_ptr<impl::ThreadedSchedulerData> data_;
};

}  // namespace synapse

#endif  // SYNAPSE_THREADED_SCHEDULER_H_
