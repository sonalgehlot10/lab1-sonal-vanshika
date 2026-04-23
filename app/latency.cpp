#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <format>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <numeric>
#include <string>
#include <unordered_map>
#include <vector>

#include "absl/flags/flag.h"
#include "absl/flags/parse.h"

#include "common/config.hpp"
#include "common/logger.hpp"
#include "kv/kv_client.hpp"
#include "toolings/config_gen.hpp"
#include "toolings/test_ctrl.hpp"


ABSL_FLAG(uint64_t, num, 3,         "Number of KV replicas to spawn (>= 3)");
ABSL_FLAG(std::string, bin, "./kv_node", "Path to the kv_node binary");
ABSL_FLAG(uint32_t, ops,  1000,     "Number of sequential operations to issue");
ABSL_FLAG(bool,     use_append, false,
          "Use Append instead of Put for each operation");


constexpr std::string_view ctrl_addr = "0.0.0.0:55000";

static std::unique_ptr<toolings::RaftTestCtrl> g_ctrl;
static std::atomic<bool>                       g_keep_running{true};

static void handle_sigint(int /*sig*/) {
  std::cout << "\nCaught SIGINT — cleaning up...\n";
  if (g_ctrl) {
    g_ctrl->kill();
    g_ctrl.reset();
  }
  g_keep_running.store(false, std::memory_order_seq_cst);
}

static int setup_signal() {
  struct sigaction sa{};
  sa.sa_handler = handle_sigint;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = 0;
  return (sigaction(SIGINT, &sa, nullptr) == -1) ? 1 : 0;
}

static double percentile(std::vector<double> v, double pct) {
  if (v.empty()) return 0.0;
  std::sort(v.begin(), v.end());
  size_t idx = static_cast<size_t>(std::ceil(pct / 100.0 * v.size())) - 1;
  idx = std::min(idx, v.size() - 1);
  return v[idx];
}


int main(int argc, char **argv) {
  if (setup_signal() != 0) return 1;

  absl::ParseCommandLine(argc, argv);
  rafty::utils::init_logger();

  const uint64_t    num         = absl::GetFlag(FLAGS_num);
  const std::string binary_path = absl::GetFlag(FLAGS_bin);
  const uint32_t    total_ops   = absl::GetFlag(FLAGS_ops);
  const bool        use_append  = absl::GetFlag(FLAGS_use_append);


  auto insts = toolings::ConfigGen::gen_local_instances(num, 50050);

  std::vector<rafty::Config>             configs;
  std::unordered_map<uint64_t, uint64_t> node_tester_ports;
  uint64_t tester_port = 55001;

  for (const auto &inst : insts) {
    std::map<uint64_t, std::string> peer_addrs;
    for (const auto &peer : insts) {
      if (peer.id == inst.id) continue;
      peer_addrs[peer.id] = peer.external_addr;
    }
    configs.push_back(rafty::Config{
        .id        = inst.id,
        .addr      = inst.listening_addr,
        .peer_addrs = peer_addrs,
    });
    node_tester_ports[inst.id] = tester_port++;
  }


  constexpr auto logger_name = "latency";
  auto logger = spdlog::get(logger_name);
  if (!logger) {
    logger = spdlog::basic_logger_mt(
        logger_name,
        std::format("logs/{}.log", logger_name),
        /*truncate=*/true);
  }

  g_ctrl = std::make_unique<toolings::RaftTestCtrl>(
      configs,
      node_tester_ports,
      binary_path,
      std::string(ctrl_addr),
      /*fail_type=*/0,
      /*verbosity=*/0,
      logger);

  g_ctrl->register_applier_handler([&](testerpb::ApplyResult m) {
    logger->debug("apply: id={} index={} data={}", m.id(), m.index(), m.data());
  });

  g_ctrl->run();


  std::vector<std::string> kv_addrs;
  for (const auto &inst : insts) {
    auto colon     = inst.external_addr.rfind(':');
    uint32_t rport = std::stoul(inst.external_addr.substr(colon + 1));
    kv_addrs.push_back(std::format("localhost:{}", rport + 1000));
  }

  kv::KvClient client(kv_addrs);

  std::cout << std::format(
      "Starting latency benchmark: {} {} ops against {}-replica cluster...\n",
      total_ops, use_append ? "Append" : "Put", num);

  std::vector<double> latencies_ms;
  latencies_ms.reserve(total_ops);

  uint32_t failures = 0;

  for (uint32_t i = 0; i < total_ops && g_keep_running.load(); ++i) {
    const std::string key   = std::format("bench_key_{}", i % 100);
    const std::string value = std::format("value_{:06d}", i);

    auto t0 = std::chrono::steady_clock::now();

    kvpb::KvStatus st;
    if (use_append) {
      st = client.append(key, value);
    } else {
      st = client.put(key, value);
    }

    auto t1 = std::chrono::steady_clock::now();

    double elapsed_ms =
        std::chrono::duration<double, std::milli>(t1 - t0).count();
    latencies_ms.push_back(elapsed_ms);

    if (st != kvpb::KV_SUCCESS) {
      ++failures;
      logger->warn("op {} returned non-success status {}", i,
                   static_cast<int>(st));
    }
  }

  const size_t n = latencies_ms.size();
  double avg = (n > 0)
      ? std::accumulate(latencies_ms.begin(), latencies_ms.end(), 0.0) / n
      : 0.0;
  double p50 = percentile(latencies_ms, 50.0);
  double p99 = percentile(latencies_ms, 99.0);


  std::cout << "\n######################################\n";
  std::cout << std::format("#    {:>10}   {:>10}   {:>10}\n",
                           "latAvg", "latP50", "latP99");
  std::cout << std::format("#    {:>10}   {:>10}   {:>10}\n",
                           "(ms)", "(ms)", "(ms)");
  std::cout << "--------------------------------------\n";
  std::cout << std::format("     {:>10.2f}   {:>10.2f}   {:>10.2f}\n",
                           avg, p50, p99);

  if (failures > 0) {
    std::cout << std::format("\nWarning: {}/{} operations failed (KV_TIMEOUT or "
                             "error).\n",
                             failures, total_ops);
  }

  if (g_ctrl) {
    g_ctrl->kill();
    g_ctrl.reset();
  }

  return 0;
}