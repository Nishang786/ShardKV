#include "shardkv/http.hpp"
#include <chrono>
#include <iostream>
#include <sstream>

int main(int argc, char** argv) {
  using namespace shardkv;
  try {
    std::string nodes = "127.0.0.1:7101,127.0.0.1:7102,127.0.0.1:7103";
    int i = 1;
    if (i < argc && std::string(argv[i]) == "--nodes") {
      if (++i >= argc) throw std::invalid_argument("Missing --nodes value");
      nodes = argv[i++];
    }
    if (i >= argc || std::string(argv[i]) == "--help") {
      std::cout << "shardkv-cli [--nodes IPv4:port,...] put KEY VALUE | get KEY | delete KEY | scan START END [LIMIT] | status\n"
                   "SCAN uses [START, END); pass '' for an unbounded endpoint.\n";
      return i >= argc ? 1 : 0;
    }
    const std::string op = argv[i++];
    const bool status = op == "status";
    Json body{{"op", op}};
    if (op == "put") {
      if (argc - i != 2) throw std::invalid_argument("put requires KEY VALUE");
      body["key"] = argv[i++]; body["value"] = argv[i++];
    } else if (op == "get" || op == "delete") {
      if (argc - i != 1) throw std::invalid_argument(op + " requires KEY");
      body["key"] = argv[i++];
    } else if (op == "scan") {
      if (argc - i < 2 || argc - i > 3) throw std::invalid_argument("scan requires START END [LIMIT]");
      body["key"] = argv[i++]; body["end"] = argv[i++];
      if (i < argc) body["limit"] = std::stoul(argv[i++]);
    } else if (!status || i != argc) throw std::invalid_argument("Invalid command");
    std::vector<Endpoint> endpoints;
    std::string item;
    std::istringstream list(nodes);
    while (std::getline(list, item, ',')) endpoints.push_back(Endpoint::parse(item));
    if (endpoints.empty()) throw std::invalid_argument("No nodes supplied");
    Json statuses = Json::array();
    std::string last_error;
    // Discover with read-only requests first; a dead seed must not block failover.
    std::vector<Endpoint> leaders;
    for (const auto& endpoint : endpoints) {
      try {
        const auto response = request(endpoint, "GET", "/status", Json::object(), 500);
        statuses.push_back(response.body);
        if (response.status == 200 && response.body.value("role", "") == "leader") leaders.push_back(endpoint);
      } catch (const std::exception& e) { statuses.push_back({{"address", endpoint.str()}, {"error", e.what()}}); }
    }
    if (status) { std::cout << statuses.dump(2) << '\n'; return 0; }
    for (const auto& endpoint : leaders) {
      try {
        const auto response = request(endpoint, "POST", "/kv", body, 2800);
        if (response.status == 200) { std::cout << response.body.dump(2) << '\n'; return 0; }
        if (response.status == 409) { last_error = response.body.dump(); continue; }
        // A timeout may already have committed. Never silently retry an ambiguous write.
        std::cerr << response.body.dump(2) << '\n';
        return 2;
      } catch (const std::exception& e) {
        last_error = e.what();
        // A transport failure cannot distinguish connect failure from lost acknowledgement.
        std::cerr << "Transport failure; operation outcome may be unknown: " << last_error << '\n';
        return 2;
      }
    }
    std::cerr << "No leader reached: " << last_error << '\n';
    return 2;
  } catch (const std::exception& e) {
    std::cerr << "shardkv-cli: " << e.what() << '\n';
    return 1;
  }
}
