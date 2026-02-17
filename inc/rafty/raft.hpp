#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <atomic>
#include <thread>
#include <condition_variable>
#include <chrono>
#include <vector>

#include <grpcpp/grpcpp.h>

#include "common/common.hpp"
#include "common/config.hpp"
#include "common/logger.hpp"
#include "toolings/msg_queue.hpp"

// it will pick up correct header
// when you generate the grpc proto files
#include "raft.grpc.pb.h"

using namespace toolings;

namespace rafty {

class Raft;

using RaftServiceStub = std::unique_ptr<raftpb::RaftService::Stub>;
using grpc::Server;

class RaftServiceImpl final : public raftpb::RaftService::Service {
public:
  explicit RaftServiceImpl(Raft* raft) : raft_(raft) {}

  grpc::Status RequestVote(
      grpc::ServerContext* context,
      const raftpb::RequestVoteRequest* request,
      raftpb::RequestVoteReply* reply) override;

  grpc::Status AppendEntries(
      grpc::ServerContext* context,
      const raftpb::AppendEntriesRequest* request,
      raftpb::AppendEntriesReply* reply) override;

private:
  Raft* raft_;
};

enum class Role {
  FOLLOWER,
  CANDIDATE,
  LEADER
};

class Raft {
public:
  Raft(const Config &config, MessageQueue<ApplyResult> &ready);
  ~Raft();

  // WARN: do not modify the signature
  // TODO: implement `run`, `propose` and `get_state`
  void run(); /* lab 1 */
  ProposalResult propose(const std::string &data); /* lab 1 */
  State get_state() const; /* lab 2 */

  // lab3: sync propose
  ProposalResult propose_sync(const std::string &data);

  // WARN: do not modify the signature
  void start_server();
  void stop_server();
  void connect_peers();
  bool is_dead() const;
  void kill();

  // RPC handler implementations (called by RaftServiceImpl)
  void handle_request_vote(const raftpb::RequestVoteRequest* request,
                          raftpb::RequestVoteReply* reply);
  void handle_append_entries(const raftpb::AppendEntriesRequest* request,
                            raftpb::AppendEntriesReply* reply);

private:
  // WARN: do not modify `create_context` and `apply`.

  // invoke `create_context` when creating context for rpc call.
  // args: the id of which raft instance the RPC will go to.
  std::unique_ptr<grpc::ClientContext> create_context(uint64_t to) const;
  void apply(const ApplyResult &result);

  // Helper functions for Raft algorithm
  void election_timer_thread();
  void heartbeat_timer_thread();
  void reset_election_timer();
  void become_follower(uint64_t new_term);
  void become_candidate();
  void become_leader();
  void start_election();
  void send_heartbeats();
  int get_random_election_timeout() const;


protected:
  // WARN: do not modify `mtx` and `logger`.
  mutable std::mutex mtx;
  std::unique_ptr<rafty::utils::logger> logger;

private:
  // WARN: do not modify the declaration of
  // `id`, `listening_addr`, `peer_addrs`,
  // `dead`, `ready_queue`, `peers_`, and `server_`.
  uint64_t id;
  std::string listening_addr;
  std::map<uint64_t, std::string> peer_addrs;

  std::atomic<bool> dead;
  MessageQueue<ApplyResult> &ready_queue;

  std::unordered_map<uint64_t, RaftServiceStub> peers_;
  std::unique_ptr<Server> server_;
  std::unique_ptr<RaftServiceImpl> service_;

  // Raft state variables
  uint64_t current_term_;
  uint64_t voted_for_;
  Role role_;
  uint64_t leader_id_;
  
  // Volatile state
  uint64_t commit_index_;
  uint64_t last_applied_;
  
  // Leader state (reinitialized after election)
  std::unordered_map<uint64_t, uint64_t> next_index_;
  std::unordered_map<uint64_t, uint64_t> match_index_;
  
  // Log entries
  std::vector<std::string> log_;  // Simplified log for lab 1
  
  // Timing
  std::chrono::steady_clock::time_point last_heartbeat_;
  std::atomic<bool> running_;
  
  // Threads
  std::thread election_thread_;
  std::thread heartbeat_thread_;
  
  // Synchronization
  std::condition_variable election_cv_;
  std::mutex election_mtx_;

};
} // namespace rafty

#include "rafty/impl/raft.ipp" // IWYU pragma: keep
