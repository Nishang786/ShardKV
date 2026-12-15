#include "shardkv/http.hpp"
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <fcntl.h>
#include <algorithm>
#include <charconv>
#include <chrono>
#include <cctype>
#include <cerrno>
#include <climits>
#include <memory>
#include <sstream>
#include <stdexcept>

namespace shardkv {
namespace {
using Clock = std::chrono::steady_clock;
constexpr std::size_t max_body = 32 * 1024 * 1024;
constexpr std::size_t max_header = 8192;
class Fd {
public:
  explicit Fd(int fd) : fd_(fd) { if (fd < 0) throw std::runtime_error("socket operation failed"); }
  ~Fd() { if (fd_ >= 0) ::close(fd_); }
  Fd(const Fd&) = delete;
  Fd& operator=(const Fd&) = delete;
  int get() const { return fd_; }
private:
  int fd_;
};
sockaddr_in address(const Endpoint& endpoint) {
  sockaddr_in result{};
  result.sin_family = AF_INET;
  result.sin_port = htons(static_cast<std::uint16_t>(endpoint.port));
  if (::inet_pton(AF_INET, endpoint.host.c_str(), &result.sin_addr) != 1)
    throw std::invalid_argument("Use an IPv4 address, e.g. 127.0.0.1:7101");
  return result;
}
void nonblocking(int fd) {
  const int flags = ::fcntl(fd, F_GETFL, 0);
  if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) throw std::runtime_error("fcntl failed");
  int yes = 1;
  ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
#ifdef SO_NOSIGPIPE
  ::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &yes, sizeof(yes));
#endif
}
void ready(int fd, short events, Clock::time_point deadline) {
  while (true) {
    const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now()).count();
    if (left <= 0) throw std::runtime_error("HTTP deadline exceeded");
    pollfd p{fd, events, 0};
    const int result = ::poll(&p, 1, static_cast<int>(std::min<std::int64_t>(left, INT_MAX)));
    if (result > 0) {
      if (p.revents & events) return;
      throw std::runtime_error("HTTP connection closed");
    }
    if (result < 0 && errno == EINTR) continue;
    if (result == 0) throw std::runtime_error("HTTP deadline exceeded");
    throw std::runtime_error("poll failed");
  }
}
void send_all(int fd, const std::string& text, Clock::time_point deadline) {
  std::size_t offset = 0;
  while (offset < text.size()) {
    ready(fd, POLLOUT, deadline);
#ifdef MSG_NOSIGNAL
    constexpr int flags = MSG_NOSIGNAL;
#else
    constexpr int flags = 0;
#endif
    const auto n = ::send(fd, text.data() + offset, text.size() - offset, flags);
    if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) continue;
    if (n <= 0) throw std::runtime_error("HTTP send failed");
    offset += static_cast<std::size_t>(n);
  }
}
struct Frame { std::string first; Json body; };
Frame read_frame(int fd, Clock::time_point deadline) {
  std::string data;
  std::size_t split = std::string::npos;
  auto receive = [&] {
    ready(fd, POLLIN, deadline);
    char buffer[8192];
    const auto n = ::recv(fd, buffer, sizeof(buffer), 0);
    if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) return;
    if (n <= 0) throw std::runtime_error("Truncated HTTP message");
    data.append(buffer, static_cast<std::size_t>(n));
  };
  while ((split = data.find("\r\n\r\n")) == std::string::npos) {
    if (data.size() >= max_header) throw std::invalid_argument("HTTP headers too large");
    receive();
  }
  if (split > max_header) throw std::invalid_argument("HTTP headers too large");
  std::istringstream headers(data.substr(0, split));
  Frame frame;
  std::getline(headers, frame.first);
  if (!frame.first.empty() && frame.first.back() == '\r') frame.first.pop_back();
  std::string line;
  std::size_t size = 0;
  bool length_seen = false;
  while (std::getline(headers, line)) {
    if (!line.empty() && line.back() == '\r') line.pop_back();
    const auto colon = line.find(':');
    if (colon == std::string::npos) throw std::invalid_argument("Malformed HTTP header");
    auto key = line.substr(0, colon);
    std::transform(key.begin(), key.end(), key.begin(), [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    auto value = line.substr(colon + 1);
    const auto first = value.find_first_not_of(" \t");
    value = first == std::string::npos ? "" : value.substr(first);
    if (key == "transfer-encoding") throw std::invalid_argument("Chunked encoding is unsupported");
    if (key == "content-length") {
      if (length_seen) throw std::invalid_argument("Duplicate content length");
      const auto parsed = std::from_chars(value.data(), value.data() + value.size(), size);
      if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size() || size > max_body)
        throw std::invalid_argument("Invalid or oversized content length");
      length_seen = true;
    }
  }
  const auto body_start = split + 4;
  while (data.size() - body_start < size) receive();
  frame.body = size == 0 ? Json::object() : Json::parse(data.substr(body_start, size));
  return frame;
}
std::string wire(const std::string& first, const Json& body) {
  const auto text = body.dump();
  if (text.size() > max_body) throw std::invalid_argument("HTTP body exceeds 32 MiB limit");
  return first + "\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: " + std::to_string(text.size()) + "\r\n\r\n" + text;
}
}
Endpoint Endpoint::parse(const std::string& text) {
  const auto colon = text.find(':');
  if (colon == std::string::npos) throw std::invalid_argument("Expected IPv4:port");
  int port = 0;
  const auto digits = text.substr(colon + 1);
  auto parsed = std::from_chars(digits.data(), digits.data() + digits.size(), port);
  if (parsed.ec != std::errc{} || parsed.ptr != digits.data() + digits.size() || port < 1 || port > 65535)
    throw std::invalid_argument("Invalid port");
  Endpoint result{text.substr(0, colon), port};
  (void)address(result);
  return result;
}
std::string Endpoint::str() const { return host + ":" + std::to_string(port); }
WorkerPool::WorkerPool(std::size_t count, std::size_t capacity) : capacity_(capacity) {
  for (std::size_t i = 0; i < count; ++i) threads_.emplace_back([this] {
    while (true) {
      std::function<void()> job;
      {
        std::unique_lock lock(mutex_);
        cv_.wait(lock, [this] { return stopping_ || !jobs_.empty(); });
        if (stopping_ && jobs_.empty()) return;
        job = std::move(jobs_.front());
        jobs_.pop_front();
      }
      job();
    }
  });
}
WorkerPool::~WorkerPool() {
  { std::lock_guard lock(mutex_); stopping_ = true; }
  cv_.notify_all();
  for (auto& thread : threads_) thread.join();
}
bool WorkerPool::submit(std::function<void()> job) {
  { std::lock_guard lock(mutex_);
    if (stopping_ || jobs_.size() >= capacity_) return false;
    jobs_.push_back(std::move(job));
  }
  cv_.notify_one();
  return true;
}
Response request(const Endpoint& endpoint, const std::string& method, const std::string& path, const Json& body, int timeout_ms) {
  const auto deadline = Clock::now() + std::chrono::milliseconds(timeout_ms);
  Fd fd(::socket(AF_INET, SOCK_STREAM, 0));
  nonblocking(fd.get());
  auto addr = address(endpoint);
  if (::connect(fd.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
    if (errno != EINPROGRESS) throw std::runtime_error("Connection refused: " + endpoint.str());
    ready(fd.get(), POLLOUT, deadline);
    int error = 0;
    socklen_t len = sizeof(error);
    if (::getsockopt(fd.get(), SOL_SOCKET, SO_ERROR, &error, &len) < 0 || error != 0)
      throw std::runtime_error("Cannot connect to " + endpoint.str());
  }
  send_all(fd.get(), wire(method + " " + path + " HTTP/1.1\r\nHost: " + endpoint.str(), body), deadline);
  auto frame = read_frame(fd.get(), deadline);
  std::istringstream first(frame.first);
  std::string version;
  Response response;
  if (!(first >> version >> response.status) || version != "HTTP/1.1") throw std::runtime_error("Malformed HTTP response");
  response.body = std::move(frame.body);
  return response;
}
void serve(const Endpoint& endpoint, const Handler& handler, const std::atomic<bool>& stop) {
  Fd listener(::socket(AF_INET, SOCK_STREAM, 0));
  int yes = 1;
  ::setsockopt(listener.get(), SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
  nonblocking(listener.get());
  auto addr = address(endpoint);
  if (::bind(listener.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0)
    throw std::runtime_error("Cannot bind " + endpoint.str());
  if (::listen(listener.get(), 128) < 0) throw std::runtime_error("listen failed");
  // Separate pools reserve capacity for consensus when clients wait for quorum.
  WorkerPool rpc_workers(4, 64);
  WorkerPool client_workers(8, 128);
  WorkerPool ingress_workers(4, 64);
  while (!stop.load()) {
    pollfd p{listener.get(), POLLIN, 0};
    if (::poll(&p, 1, 100) <= 0) continue;
    int accepted = ::accept(listener.get(), nullptr, nullptr);
    if (accepted < 0) continue;
    auto fd = std::make_shared<Fd>(accepted);
    nonblocking(fd->get());
    if (!ingress_workers.submit([fd, &handler, &rpc_workers, &client_workers] {
      try {
        auto frame = read_frame(fd->get(), Clock::now() + std::chrono::milliseconds(1500));
        std::istringstream line(frame.first);
        std::string method, path, version;
        if (!(line >> method >> path >> version) || version != "HTTP/1.1") throw std::invalid_argument("Malformed HTTP request");
        auto& pool = path == "/raft" ? rpc_workers : client_workers;
        if (!pool.submit([fd, method, path, body = std::move(frame.body), &handler] {
          Response response;
          try { response = handler(method, path, body); }
          catch (const std::exception& e) { response = {400, {{"error", e.what()}}}; }
          try { send_all(fd->get(), wire("HTTP/1.1 " + std::to_string(response.status) + " Response", response.body), Clock::now() + std::chrono::milliseconds(1500)); }
          catch (const std::exception&) { /* Client disconnected or timed out. */ }
        })) {
          send_all(fd->get(), wire("HTTP/1.1 503 Busy", {{"error", "server_busy"}}), Clock::now() + std::chrono::milliseconds(100));
        }
      } catch (const std::exception&) {
        try { send_all(fd->get(), wire("HTTP/1.1 400 Bad Request", {{"error", "invalid_http_or_json"}}), Clock::now() + std::chrono::milliseconds(100)); }
        catch (const std::exception&) {}
      }
    })) { /* Closing fd rejects excess ingress connections. */ }
  }
}
} // namespace shardkv
