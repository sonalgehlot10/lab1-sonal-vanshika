#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <format>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <random>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "common/config.hpp"
#include "common/logger.hpp"
#include "kv/kv_client.hpp"
#include "toolings/config_gen.hpp"
#include "toolings/test_ctrl.hpp"

static constexpr int      kNumReplicas   = 3;
static constexpr int      kBaseRaftPort  = 50050;   
static constexpr int      kKvPortOffset  = 1000;    
static constexpr int      kOpsPerThread  = 1000;   
static constexpr int      kKeyspaceSize  = 1000;    
static constexpr uint64_t kCtrlPort      = 55000;
static constexpr uint64_t kTesterPortBase = 55001;

static constexpr std::string_view kCtrlAddr = "0.0.0.0:55000";


static std::unique_ptr<toolings::RaftTestCtrl> g_ctrl;
static std::atomic<bool>                       g_interrupted{false};

static void handle_sigint(int /*sig*/) {
  g_interrupted.store(true, std::memory_order_seq_cst);
  std::cerr << "\nInterrupted — cleaning up...\n";
  if (g_ctrl) {
    g_ctrl->kill();
    g_ctrl.reset();
  }
  std::exit(1);
}

static double percentile(std::vector<double> v, double pct) {
  if (v.empty()) return 0.0;
  std::sort(v.begin(), v.end());
  size_t idx =
      static_cast<size_t>(std::ceil(pct / 100.0 * static_cast<double>(v.size()))) - 1;
  idx = std::min(idx, v.size() - 1);
  return v[idx];
}

static double mean(const std::vector<double> &v) {
  if (v.empty()) return 0.0;
  return std::accumulate(v.begin(), v.end(), 0.0) / static_cast<double>(v.size());
}


struct ThreadResult {
  std::vector<double> latencies_ms;
  uint32_t            failures{0};
};


static ThreadResult thread_worker(
    const std::vector<std::string> &kv_addrs,
    int                             put_ratio,       
    std::atomic<bool>              &go_flag,
    std::atomic<int>               &ready_count)
{
  ThreadResult res;
  res.latencies_ms.reserve(kOpsPerThread);


  std::mt19937 rng{std::random_device{}()};
  std::uniform_int_distribution<int> key_dist(1, kKeyspaceSize);
  std::uniform_int_distribution<int> op_dist(0, 99);

  kv::KvClient client(kv_addrs);

  ready_count.fetch_add(1, std::memory_order_release);
  while (!go_flag.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }

  for (int i = 0; i < kOpsPerThread; ++i) {
    const std::string key = std::format("key_{}", key_dist(rng));

    auto t0 = std::chrono::steady_clock::now();

    kvpb::KvStatus st;
    if (op_dist(rng) < put_ratio) {
      st = client.put(key, std::format("v{}", i));
    } else {
      auto [s, _] = client.get(key);
      st = s;
    }

    auto t1 = std::chrono::steady_clock::now();
    double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    res.latencies_ms.push_back(ms);

    if (st != kvpb::KV_SUCCESS) ++res.failures;
  }

  return res;
}


struct RoundResult {
  int    num_clients;
  double lat_avg_ms;
  double lat_p50_ms;
  double lat_p90_ms;
  double lat_p99_ms;
  double throughput_ops_sec;
  uint32_t total_failures;
};

static RoundResult run_round(
    int                        num_clients,
    int                        put_ratio,
    std::shared_ptr<spdlog::logger> logger)
{
  auto insts = toolings::ConfigGen::gen_local_instances(kNumReplicas, kBaseRaftPort);

  std::vector<rafty::Config>             configs;
  std::unordered_map<uint64_t, uint64_t> node_tester_ports;
  uint64_t tester_port = kTesterPortBase;

  for (const auto &inst : insts) {
    std::map<uint64_t, std::string> peer_addrs;
    for (const auto &peer : insts) {
      if (peer.id == inst.id) continue;
      peer_addrs[peer.id] = peer.external_addr;
    }
    configs.push_back(rafty::Config{
        .id         = inst.id,
        .addr       = inst.listening_addr,
        .peer_addrs = peer_addrs,
    });
    node_tester_ports[inst.id] = tester_port++;
  }

  std::vector<std::string> kv_addrs;
  for (const auto &inst : insts) {
    auto colon     = inst.external_addr.rfind(':');
    uint32_t rport = std::stoul(inst.external_addr.substr(colon + 1));
    kv_addrs.push_back(std::format("localhost:{}", rport + kKvPortOffset));
  }

  auto ctrl = std::make_unique<toolings::RaftTestCtrl>(
      configs,
      node_tester_ports,
      /*node_app_path=*/"./kv_node",
      std::string(kCtrlAddr),
      /*fail_type=*/0,
      /*verbosity=*/0,
      logger);

  ctrl->register_applier_handler([&](testerpb::ApplyResult m) {
    logger->debug("apply: id={} index={} data={}", m.id(), m.index(), m.data());
  });

  ctrl->run();

  g_ctrl = std::move(ctrl);


  {
    kv::KvClient seeder(kv_addrs);
    logger->info("[round n={}] pre-populating {} keys...", num_clients, kKeyspaceSize);
    for (int k = 1; k <= kKeyspaceSize; ++k) {
      auto st = seeder.put(std::format("key_{}", k), std::format("init_{}", k));
      if (st != kvpb::KV_SUCCESS) {
        logger->warn("pre-populate key_{} failed", k);
      }
    }
    logger->info("[round n={}] pre-population complete", num_clients);
  }

  std::atomic<bool> go_flag{false};
  std::atomic<int>  ready_count{0};

  std::vector<std::future<ThreadResult>> futures;
  futures.reserve(num_clients);

  for (int t = 0; t < num_clients; ++t) {
    futures.push_back(std::async(
        std::launch::async,
        thread_worker,
        std::cref(kv_addrs),
        put_ratio,
        std::ref(go_flag),
        std::ref(ready_count)));
  }

  while (ready_count.load(std::memory_order_acquire) < num_clients) {
    std::this_thread::yield();
  }

  auto wall_start = std::chrono::steady_clock::now();
  go_flag.store(true, std::memory_order_release);

  std::vector<double> all_latencies;
  all_latencies.reserve(static_cast<size_t>(num_clients) * kOpsPerThread);
  uint32_t total_failures = 0;

  for (auto &fut : futures) {
    auto res = fut.get();
    for (double ms : res.latencies_ms) all_latencies.push_back(ms);
    total_failures += res.failures;
  }

  auto wall_end  = std::chrono::steady_clock::now();
  double elapsed = std::chrono::duration<double>(wall_end - wall_start).count();

  RoundResult rr;
  rr.num_clients         = num_clients;
  rr.lat_avg_ms          = mean(all_latencies);
  rr.lat_p50_ms          = percentile(all_latencies, 50.0);
  rr.lat_p90_ms          = percentile(all_latencies, 90.0);
  rr.lat_p99_ms          = percentile(all_latencies, 99.0);
  rr.throughput_ops_sec  = static_cast<double>(all_latencies.size()) / elapsed;
  rr.total_failures      = total_failures;

  g_ctrl->kill();
  g_ctrl.reset();


  std::this_thread::sleep_for(std::chrono::seconds(3));

  return rr;
}


static constexpr std::string_view kHeader =
    "##################################################################################\n"
    "# clientCount      latAvg       latP50       latP90       latP99        throughput\n"
    "#                    (ms)         (ms)         (ms)         (ms)         (ops/sec)\n"
    "----------------------------------------------------------------------------------";

static std::string format_row(const RoundResult &r) {
  return std::format("{:>13}   {:>10.2f}   {:>10.2f}   {:>10.2f}   {:>10.2f}   {:>13.0f}",
                     r.num_clients,
                     r.lat_avg_ms,
                     r.lat_p50_ms,
                     r.lat_p90_ms,
                     r.lat_p99_ms,
                     r.throughput_ops_sec);
}

int main(int argc, char **argv) {
  if (argc != 3) {
    std::cerr << "Usage: " << argv[0] << " <MaxClientCount> <PutRatio>\n"
              << "  MaxClientCount  maximum number of concurrent clients\n"
              << "  PutRatio        percentage of Put operations (0-100)\n";
    return 1;
  }

  const int max_clients = std::atoi(argv[1]);
  const int put_ratio   = std::atoi(argv[2]);

  if (max_clients < 1) {
    std::cerr << "MaxClientCount must be >= 1\n";
    return 1;
  }
  if (put_ratio < 0 || put_ratio > 100) {
    std::cerr << "PutRatio must be between 0 and 100\n";
    return 1;
  }

  struct sigaction sa{};
  sa.sa_handler = handle_sigint;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = 0;
  sigaction(SIGINT, &sa, nullptr);

  rafty::utils::init_logger();
  auto logger = spdlog::get("tput");
  if (!logger) {
    logger = spdlog::basic_logger_mt("tput", "logs/tput.log", /*truncate=*/true);
  }
  logger->set_level(spdlog::level::info);

  std::cout << std::format(
      "Throughput benchmark: MaxClients={}, PutRatio={}% Put / {}% Get\n"
      "Ops per thread: {}, Keyspace: {}\n\n",
      max_clients, put_ratio, 100 - put_ratio,
      kOpsPerThread, kKeyspaceSize);

  std::ofstream out("result.txt");
  if (!out) {
    std::cerr << "Failed to open result.txt for writing\n";
    return 1;
  }

  std::cout  << kHeader << "\n";
  out        << kHeader << "\n";

  for (int n = 1; n <= max_clients; n *= 2) {
    std::cout << std::format("[round] n={} clients — starting...\n", n)
              << std::flush;
    logger->info("=== round n={} clients ===", n);

    RoundResult rr = run_round(n, put_ratio, logger);

    std::string row = format_row(rr);
    std::cout << row << "\n" << std::flush;
    out       << row << "\n";
    out.flush();

    if (rr.total_failures > 0) {
      auto warn = std::format(
          "  [warn] {} / {} ops failed (KV_TIMEOUT or error)",
          rr.total_failures,
          static_cast<long>(n) * kOpsPerThread);
      std::cout  << warn << "\n";
      logger->warn(warn);
    }

    if (n < max_clients && n * 2 > max_clients) {
      std::cout << std::format("[round] n={} clients — starting...\n", max_clients)
                << std::flush;
      logger->info("=== round n={} clients (MaxClientCount) ===", max_clients);

      RoundResult rr2 = run_round(max_clients, put_ratio, logger);
      std::string row2 = format_row(rr2);
      std::cout << row2 << "\n" << std::flush;
      out       << row2 << "\n";
      out.flush();

      if (rr2.total_failures > 0) {
        auto warn = std::format(
            "  [warn] {} / {} ops failed (KV_TIMEOUT or error)",
            rr2.total_failures,
            static_cast<long>(max_clients) * kOpsPerThread);
        std::cout  << warn << "\n";
        logger->warn(warn);
      }
      break;
    }
  }

  std::cout << "\nResults written to result.txt\n";
  logger->info("Benchmark complete.");
  return 0;
}