#include "common/utils/rand_gen.hpp"
#include "rafty/raft.hpp"
#ifdef TRACING
#include "common/utils/tracing.hpp"
#endif

namespace rafty {
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::experimental::ClientInterceptorFactoryInterface;
using grpc::experimental::CreateCustomChannelWithInterceptors;

Raft::Raft(const Config &config, MessageQueue<ApplyResult> &ready)
    : logger(utils::logger::get_logger(config.id)), id(config.id), listening_addr(config.addr),
      peer_addrs(config.peer_addrs), dead(false), ready_queue(ready)
  // TODO: add more field if desired
{
  // TODO: finish it
  this->service_ = std::make_unique<RaftServiceImpl>(this);
  last_heartbeat_ = std::chrono::steady_clock::now();
}

Raft::~Raft() { 
  running_.store(false);
  this->stop_server(); }

void Raft::run() {
  // TODO: kick off the raft instance
  // Note: this function should be non-blocking

  // lab 1
  logger->info("Starting Raft instance {}", id);
  running_.store(true);
  reset_election_timer();
  election_thread_ = std::thread(&Raft::election_timer_thread, this);
  heartbeat_thread_ = std::thread(&Raft::heartbeat_timer_thread, this);
}

State Raft::get_state() const {
  // TODO: lab 1
}

ProposalResult Raft::propose(const std::string &data) {
  // TODO: lab 2
  return {0,0,false};
}

ProposalResult Raft::propose_sync(const std::string &data) {
  // TODO: lab 3
  return {0,0,false};
}

// TODO: add more functions if desired.

void Raft::election_timer_thread() {
  logger->info("Election timer thread started for instance {}", id);
  
  while (running_.load()) {
    int timeout_ms = get_random_election_timeout();
    std::this_thread::sleep_for(std::chrono::milliseconds(timeout_ms));
    
    if (!running_.load()) break;
    if (is_dead()) continue;
    
    std::lock_guard<std::mutex> lock(mtx);
    auto now = std::chrono::steady_clock::now();
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        now - last_heartbeat_).count();
    
    if (role_ != Role::LEADER && elapsed >= timeout_ms) {
      logger->info("Election timeout elapsed ({} ms), starting election", elapsed);
      start_election();
    }
  }
  
  logger->info("Election timer thread stopped for instance {}", id);
}

void Raft::heartbeat_timer_thread() {
  logger->info("Heartbeat timer thread started for instance {}", id);
  
  const int heartbeat_interval_ms = 50;
  
  while (running_.load()) {
    std::this_thread::sleep_for(std::chrono::milliseconds(heartbeat_interval_ms));
    
    if (!running_.load()) break;
    if (is_dead()) continue;
    
    std::lock_guard<std::mutex> lock(mtx);
    
    if (role_ == Role::LEADER) {
      send_heartbeats();
    }
  }
  
  logger->info("Heartbeat timer thread stopped for instance {}", id);
}

} // namespace rafty
