#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>

namespace flashkv::net {

struct IoEvents {
  bool readable{false};
  bool writable{false};
  bool error{false};
};

// Cross-platform non-blocking I/O event loop (kqueue on macOS, epoll on Linux).
// All fd callbacks execute on the thread running Run()/RunOnce().
class EventLoop {
 public:
  using FdCallback = std::function<void(const IoEvents&)>;
  using Task = std::function<void()>;

  EventLoop();
  ~EventLoop();

  EventLoop(const EventLoop&) = delete;
  EventLoop& operator=(const EventLoop&) = delete;

  bool IsValid() const noexcept { return backend_fd_ >= 0; }

  bool AddFd(int fd, bool readable, bool writable, FdCallback cb);
  bool UpdateFd(int fd, bool readable, bool writable);
  void RemoveFd(int fd);

  // Thread-safe task posting; wakes up the loop if blocked in Poll().
  void Post(Task task);

  // Registers a periodic callback fired approximately every `interval_ms`.
  void SetTickCallback(int interval_ms, Task cb);

  // Polls once for at most `timeout_ms` and dispatches events, tasks, and ticks.
  void RunOnce(int timeout_ms);
  void Run();
  void Stop();

 private:
  struct FdEntry {
    int fd{-1};
    bool readable{false};
    bool writable{false};
    bool removed{false};
    FdCallback cb;
  };

  bool ApplyRegistration(int fd, bool add, bool readable, bool writable);
  void DrainWakeupPipe();
  void DrainTasks();
  void MaybeFireTick();

  int backend_fd_{-1};
  int wakeup_pipe_[2]{-1, -1};
  std::atomic<bool> running_{false};

  std::unordered_map<int, std::shared_ptr<FdEntry>> entries_;

  std::mutex task_mu_;
  std::vector<Task> pending_tasks_;

  int tick_interval_ms_{0};
  Task tick_cb_;
  std::chrono::steady_clock::time_point last_tick_;
};

}  // namespace flashkv::net
