#pragma once

#include <chrono>
#include <cstdint>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <muduo/base/Logging.h>

namespace minirpc_examples {

inline void UseQuietDefaultLogLevel() {
  // Application output stays readable; WARN still includes real protocol
  // violations, connection failures and shutdown races.
  muduo::Logger::setLogLevel(muduo::Logger::WARN);
}

inline bool ParseFlags(int argc, char** argv,
                       std::map<std::string, std::string>* flags) {
  flags->clear();
  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if (arg.rfind("--", 0) != 0 || arg.size() == 2) {
      std::cerr << "unexpected argument: " << arg << "\n";
      return false;
    }
    arg.erase(0, 2);
    const std::size_t equals = arg.find('=');
    if (equals != std::string::npos) {
      (*flags)[arg.substr(0, equals)] = arg.substr(equals + 1);
    } else if (i + 1 < argc && std::string(argv[i + 1]).rfind("--", 0) != 0) {
      (*flags)[arg] = argv[++i];
    } else {
      (*flags)[arg] = "1";
    }
  }
  return true;
}

inline std::string FlagString(const std::map<std::string, std::string>& flags,
                              const std::string& key,
                              const std::string& fallback) {
  const auto it = flags.find(key);
  return it == flags.end() ? fallback : it->second;
}

inline std::uint64_t FlagUnsigned(const std::map<std::string, std::string>& flags,
                                  const std::string& key,
                                  std::uint64_t fallback) {
  const auto it = flags.find(key);
  if (it == flags.end()) return fallback;
  std::size_t consumed = 0;
  unsigned long long value = 0;
  try {
    value = std::stoull(it->second, &consumed, 10);
  } catch (const std::exception&) {
    throw std::invalid_argument("invalid unsigned value for --" + key + ": " +
                                it->second);
  }
  if (consumed != it->second.size()) {
    throw std::invalid_argument("invalid unsigned value for --" + key + ": " +
                                it->second);
  }
  return static_cast<std::uint64_t>(value);
}

inline bool FlagBool(const std::map<std::string, std::string>& flags,
                     const std::string& key) {
  const auto it = flags.find(key);
  if (it == flags.end()) return false;
  return it->second != "0" && it->second != "false";
}

inline std::vector<std::int64_t> ParseIntList(const std::string& text) {
  std::vector<std::int64_t> values;
  std::stringstream stream(text);
  std::string item;
  while (std::getline(stream, item, ',')) {
    if (item.empty()) continue;
    std::size_t consumed = 0;
    long long value = std::stoll(item, &consumed, 10);
    if (consumed != item.size()) {
      throw std::invalid_argument("invalid integer list item: " + item);
    }
    values.push_back(static_cast<std::int64_t>(value));
  }
  return values;
}

inline volatile std::sig_atomic_t& StopRequested() {
  static volatile std::sig_atomic_t stop = 0;
  return stop;
}

inline void RequestStop(int) { StopRequested() = 1; }

inline void InstallStopHandlers() {
  StopRequested() = 0;
  std::signal(SIGINT, RequestStop);
  std::signal(SIGTERM, RequestStop);
}

inline void WaitForStop() {
  while (!StopRequested()) {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
}

inline std::uint16_t PortFlag(const std::map<std::string, std::string>& flags,
                              std::uint16_t fallback) {
  const std::uint64_t port = FlagUnsigned(flags, "port", fallback);
  if (port == 0 || port > 65535) {
    throw std::invalid_argument("--port must be in [1, 65535]");
  }
  return static_cast<std::uint16_t>(port);
}

}  // namespace minirpc_examples
