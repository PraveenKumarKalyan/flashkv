#pragma once

#include <chrono>
#include <iostream>
#include <mutex>
#include <string_view>

namespace flashkv {

enum class LogLevel {
  kDebug = 0,
  kInfo = 1,
  kWarn = 2,
  kError = 3,
};

inline void Log(LogLevel level, std::string_view component, std::string_view msg) {
  static std::mutex mu;
  const char* tag = "INFO";
  switch (level) {
    case LogLevel::kDebug:
      tag = "DEBUG";
      break;
    case LogLevel::kInfo:
      tag = "INFO";
      break;
    case LogLevel::kWarn:
      tag = "WARN";
      break;
    case LogLevel::kError:
      tag = "ERROR";
      break;
  }
  const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                      std::chrono::steady_clock::now().time_since_epoch())
                      .count();
  std::lock_guard<std::mutex> lock(mu);
  std::cerr << "[" << ms << "][" << tag << "][" << component << "] " << msg << "\n";
}

}  // namespace flashkv
