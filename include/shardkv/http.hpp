#pragma once
#include "shardkv/types.hpp"
#include <atomic>
#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>

namespace shardkv {
struct Endpoint {
  std::string host;
  int port{};
  static Endpoint parse(const std::string& text);
  std::string str() const;
};
struct Response { int status{200}; Json body = Json::object(); };
using Handler = std::function<Response(const std::string&, const std::string&, const Json&)>;

class WorkerPool {
public:
  explicit WorkerPool(std::size_t count, std::size_t capacity = 256);
  ~WorkerPool();
  bool submit(std::function<void()> job);
private:
  std::mutex mutex_;
  std::condition_variable cv_;
  std::deque<std::function<void()>> jobs_;
  std::vector<std::thread> threads_;
  std::size_t capacity_;
  bool stopping_{};
};

Response request(const Endpoint& endpoint, const std::string& method,
                 const std::string& path, const Json& body, int timeout_ms = 1500);
void serve(const Endpoint& endpoint, const Handler& handler, const std::atomic<bool>& stop);
} // namespace shardkv
