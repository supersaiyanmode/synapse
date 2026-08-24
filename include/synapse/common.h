#ifndef SYNAPSE_COMMON_H_
#define SYNAPSE_COMMON_H_

namespace synapse {

enum class TimeoutBehavior {
  kIgnore,
  kException,
  kClose,
};

struct Connection {
  virtual ~Connection() = default;
  virtual void close() = 0;
  virtual void start() = 0;
};

struct ConnectionManager {
  virtual ~ConnectionManager() = default;
  virtual void remove(Connection* conn) = 0;
};

}  // namespace synapse

#endif  // SYNAPSE_COMMON_H_
