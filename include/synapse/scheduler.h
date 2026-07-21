#ifndef SYNAPSE_SCHEDULER_H_
#define SYNAPSE_SCHEDULER_H_

#include <chrono>
#include <functional>

namespace synapse {

enum class SchedulerType { kBuiltInScheduler, kLibEvent };

struct Scheduler {
  virtual ~Scheduler() = default;
  virtual void schedule(std::function<void()> callback,
                        std::chrono::milliseconds delay) = 0;

  virtual SchedulerType scheduler_type() = 0;
};

}  // namespace synapse

#endif  // SYNAPSE_SCHEDULER_H_
