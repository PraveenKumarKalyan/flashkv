#include "net/event_loop.hpp"
#include "net/socket_util.hpp"

#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <csignal>

#if defined(__APPLE__)
#include <sys/event.h>
#include <sys/time.h>
#elif defined(__linux__)
#include <sys/epoll.h>
#else
#error "Unsupported platform: requires macOS (kqueue) or Linux (epoll)"
#endif

namespace flashkv::net {
namespace {

constexpr int kMaxEvents = 256;

void IgnoreSigpipeOnce() {
  static const bool ignored = []() {
    std::signal(SIGPIPE, SIG_IGN);
    return true;
  }();
  (void)ignored;
}

}  // namespace

EventLoop::EventLoop() : last_tick_(std::chrono::steady_clock::now()) {
  IgnoreSigpipeOnce();

#if defined(__APPLE__)
  backend_fd_ = ::kqueue();
#elif defined(__linux__)
  backend_fd_ = ::epoll_create1(EPOLL_CLOEXEC);
#endif
  if (backend_fd_ < 0) {
    return;
  }

  if (::pipe(wakeup_pipe_) != 0) {
    ::close(backend_fd_);
    backend_fd_ = -1;
    return;
  }
  SetNonBlocking(wakeup_pipe_[0]);
  SetNonBlocking(wakeup_pipe_[1]);

  AddFd(wakeup_pipe_[0], true, false, [this](const IoEvents& ev) {
    if (ev.readable) {
      DrainWakeupPipe();
    }
  });
}

EventLoop::~EventLoop() {
  if (wakeup_pipe_[0] >= 0) {
    ::close(wakeup_pipe_[0]);
  }
  if (wakeup_pipe_[1] >= 0) {
    ::close(wakeup_pipe_[1]);
  }
  if (backend_fd_ >= 0) {
    ::close(backend_fd_);
  }
}

bool EventLoop::ApplyRegistration(int fd, bool add, bool readable, bool writable) {
#if defined(__APPLE__)
  (void)add;
  struct kevent changes[2];
  EV_SET(&changes[0], fd, EVFILT_READ, EV_ADD | (readable ? EV_ENABLE : EV_DISABLE), 0, 0,
         nullptr);
  EV_SET(&changes[1], fd, EVFILT_WRITE, EV_ADD | (writable ? EV_ENABLE : EV_DISABLE), 0, 0,
         nullptr);
  return ::kevent(backend_fd_, changes, 2, nullptr, 0, nullptr) == 0;
#elif defined(__linux__)
  epoll_event ev{};
  ev.data.fd = fd;
  ev.events = EPOLLERR | EPOLLHUP;
  if (readable) {
    ev.events |= EPOLLIN;
  }
  if (writable) {
    ev.events |= EPOLLOUT;
  }
  const int op = add ? EPOLL_CTL_ADD : EPOLL_CTL_MOD;
  return ::epoll_ctl(backend_fd_, op, fd, &ev) == 0;
#endif
}

bool EventLoop::AddFd(int fd, bool readable, bool writable, FdCallback cb) {
  if (backend_fd_ < 0 || fd < 0) {
    return false;
  }
  if (!ApplyRegistration(fd, true, readable, writable)) {
    return false;
  }
  auto entry = std::make_shared<FdEntry>();
  entry->fd = fd;
  entry->readable = readable;
  entry->writable = writable;
  entry->cb = std::move(cb);
  entries_.insert_or_assign(fd, std::move(entry));
  return true;
}

bool EventLoop::UpdateFd(int fd, bool readable, bool writable) {
  auto it = entries_.find(fd);
  if (it == entries_.end() || it->second->removed) {
    return false;
  }
  if (it->second->readable == readable && it->second->writable == writable) {
    return true;
  }
  if (!ApplyRegistration(fd, false, readable, writable)) {
    return false;
  }
  it->second->readable = readable;
  it->second->writable = writable;
  return true;
}

void EventLoop::RemoveFd(int fd) {
  auto it = entries_.find(fd);
  if (it == entries_.end()) {
    return;
  }
  it->second->removed = true;
  entries_.erase(it);

#if defined(__APPLE__)
  struct kevent changes[2];
  EV_SET(&changes[0], fd, EVFILT_READ, EV_DELETE, 0, 0, nullptr);
  EV_SET(&changes[1], fd, EVFILT_WRITE, EV_DELETE, 0, 0, nullptr);
  ::kevent(backend_fd_, changes, 2, nullptr, 0, nullptr);
#elif defined(__linux__)
  ::epoll_ctl(backend_fd_, EPOLL_CTL_DEL, fd, nullptr);
#endif
}

void EventLoop::Post(Task task) {
  {
    std::lock_guard<std::mutex> lock(task_mu_);
    pending_tasks_.push_back(std::move(task));
  }
  if (wakeup_pipe_[1] >= 0) {
    const char byte = 1;
    (void)::write(wakeup_pipe_[1], &byte, 1);
  }
}

void EventLoop::SetTickCallback(int interval_ms, Task cb) {
  tick_interval_ms_ = std::max(0, interval_ms);
  tick_cb_ = std::move(cb);
  last_tick_ = std::chrono::steady_clock::now();
}

void EventLoop::DrainWakeupPipe() {
  char buf[128];
  while (::read(wakeup_pipe_[0], buf, sizeof(buf)) > 0) {
  }
}

void EventLoop::DrainTasks() {
  std::vector<Task> tasks;
  {
    std::lock_guard<std::mutex> lock(task_mu_);
    tasks.swap(pending_tasks_);
  }
  for (auto& task : tasks) {
    if (task) {
      task();
    }
  }
}

void EventLoop::MaybeFireTick() {
  if (tick_interval_ms_ <= 0 || !tick_cb_) {
    return;
  }
  const auto now = std::chrono::steady_clock::now();
  const auto elapsed =
      std::chrono::duration_cast<std::chrono::milliseconds>(now - last_tick_).count();
  if (elapsed >= tick_interval_ms_) {
    last_tick_ = now;
    tick_cb_();
  }
}

void EventLoop::RunOnce(int timeout_ms) {
  if (backend_fd_ < 0) {
    return;
  }

  int effective_timeout = timeout_ms;
  if (tick_interval_ms_ > 0) {
    const auto now = std::chrono::steady_clock::now();
    const auto elapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(now - last_tick_).count();
    const int remaining = static_cast<int>(std::max<long long>(0, tick_interval_ms_ - elapsed));
    effective_timeout = (effective_timeout < 0) ? remaining : std::min(effective_timeout, remaining);
  }

  // Coalesce multiple filters/events for the same fd in a single poll batch.
  struct PendingDispatch {
    std::shared_ptr<FdEntry> entry;
    IoEvents events;
  };
  std::vector<PendingDispatch> batch;

#if defined(__APPLE__)
  struct kevent events[kMaxEvents];
  struct timespec ts {};
  struct timespec* ts_ptr = nullptr;
  if (effective_timeout >= 0) {
    ts.tv_sec = effective_timeout / 1000;
    ts.tv_nsec = (effective_timeout % 1000) * 1000000L;
    ts_ptr = &ts;
  }
  const int n = ::kevent(backend_fd_, nullptr, 0, events, kMaxEvents, ts_ptr);
  if (n > 0) {
    std::unordered_map<int, std::size_t> index_by_fd;
    batch.reserve(static_cast<std::size_t>(n));
    for (int i = 0; i < n; ++i) {
      const int fd = static_cast<int>(events[i].ident);
      auto it = entries_.find(fd);
      if (it == entries_.end()) {
        continue;
      }
      auto idx_it = index_by_fd.find(fd);
      if (idx_it == index_by_fd.end()) {
        index_by_fd.emplace(fd, batch.size());
        batch.push_back({it->second, {}});
        idx_it = index_by_fd.find(fd);
      }
      IoEvents& io = batch[idx_it->second].events;
      if (events[i].filter == EVFILT_READ) {
        io.readable = true;
      } else if (events[i].filter == EVFILT_WRITE) {
        io.writable = true;
      }
      if ((events[i].flags & EV_EOF) != 0) {
        if (events[i].filter == EVFILT_READ) {
          io.readable = true;
        } else {
          io.error = true;
        }
      }
      if ((events[i].flags & EV_ERROR) != 0) {
        io.error = true;
      }
    }
  }
#elif defined(__linux__)
  epoll_event events[kMaxEvents];
  const int n = ::epoll_wait(backend_fd_, events, kMaxEvents, effective_timeout);
  if (n > 0) {
    batch.reserve(static_cast<std::size_t>(n));
    for (int i = 0; i < n; ++i) {
      const int fd = events[i].data.fd;
      auto it = entries_.find(fd);
      if (it == entries_.end()) {
        continue;
      }
      IoEvents io;
      io.readable = (events[i].events & (EPOLLIN | EPOLLRDHUP | EPOLLHUP)) != 0;
      io.writable = (events[i].events & EPOLLOUT) != 0;
      io.error = (events[i].events & EPOLLERR) != 0;
      batch.push_back({it->second, io});
    }
  }
#endif

  for (auto& item : batch) {
    if (!item.entry->removed && item.entry->cb) {
      item.entry->cb(item.events);
    }
  }

  DrainTasks();
  MaybeFireTick();
}

void EventLoop::Run() {
  running_.store(true, std::memory_order_relaxed);
  while (running_.load(std::memory_order_relaxed)) {
    RunOnce(50);
  }
}

void EventLoop::Stop() {
  running_.store(false, std::memory_order_relaxed);
  if (wakeup_pipe_[1] >= 0) {
    const char byte = 1;
    (void)::write(wakeup_pipe_[1], &byte, 1);
  }
}

}  // namespace flashkv::net
