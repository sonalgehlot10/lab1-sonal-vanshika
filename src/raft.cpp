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

// RaftServiceImpl RPC handler implementations
grpc::Status RaftServiceImpl::RequestVote(
    grpc::ServerContext* context,
    const raftpb::RequestVoteRequest* request,
    raftpb::RequestVoteReply* reply) {
  raft_->handle_request_vote(request, reply);
  return grpc::Status::OK;
}

grpc::Status RaftServiceImpl::AppendEntries(
    grpc::ServerContext* context,
    const raftpb::AppendEntriesRequest* request,
    raftpb::AppendEntriesReply* reply) {
  raft_->handle_append_entries(request, reply);
  return grpc::Status::OK;
}

Raft::Raft(const Config &config, MessageQueue<ApplyResult> &ready)
    : logger(utils::logger::get_logger(config.id)), id(config.id), listening_addr(config.addr),
      peer_addrs(config.peer_addrs), dead(false), ready_queue(ready),
  // TODO: add more field if desired
      current_term_(0), voted_for_(0), role_(Role::FOLLOWER), leader_id_(0),
      commit_index_(0), last_applied_(0), running_(false)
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
  // Start election timer thread
  election_thread_ = std::thread(&Raft::election_timer_thread, this);
  // Start heartbeat timer thread (for when we become leader)
  heartbeat_thread_ = std::thread(&Raft::heartbeat_timer_thread, this);
}

State Raft::get_state() const {
  // TODO: lab 1
  std::lock_guard<std::mutex> lock(mtx);
  
  State state;
  state.term = current_term_;
  state.is_leader = (role_ == Role::LEADER);
  
  return state;
}

ProposalResult Raft::propose(const std::string &data) {
  // TODO: lab 2
  ProposalResult result;
  result.index = 0;
  result.term = 0;
  result.is_leader = false;
  return result;
}

ProposalResult Raft::propose_sync(const std::string &data) {
  // TODO: lab 3
  ProposalResult result;
  result.index = 0;
  result.term = 0;
  result.is_leader = false;
  return result;
}

// TODO: add more functions if desired.
// RPC Handler Implementations

void Raft::handle_request_vote(const raftpb::RequestVoteRequest* request,
                               raftpb::RequestVoteReply* reply) {
  std::lock_guard<std::mutex> lock(mtx);
  
  logger->debug("Received RequestVote from {} for term {}", 
               request->candidateid(), request->term());
  
  // Reply false if term < currentTerm (§5.1)
  if (request->term() < current_term_) {
    reply->set_term(current_term_);
    reply->set_votegranted(false);
    logger->debug("Rejected vote for {} - stale term {} < {}", 
                 request->candidateid(), request->term(), current_term_);
    return;
  }
  
  // If RPC request or response contains term T > currentTerm:
  // set currentTerm = T, convert to follower (§5.1)
  if (request->term() > current_term_) {
    logger->info("Discovered higher term {} from candidate {}, updating from term {}", 
                request->term(), request->candidateid(), current_term_);
    become_follower(request->term());
  }
  
  // Grant vote if:
  // 1. Haven't voted in this term (votedFor is null or candidateId)
  // 2. Candidate's log is at least as up-to-date as receiver's log
  bool vote_granted = false;
  
  if ((voted_for_ == 0 || voted_for_ == request->candidateid())) {
    // For lab 1, we don't have log entries yet, so always grant if term matches
    // and we haven't voted for someone else
    vote_granted = true;
    voted_for_ = request->candidateid();
    reset_election_timer();
    logger->info("Granted vote to {} for term {}", request->candidateid(), request->term());
  } else {
    logger->debug("Rejected vote for {} - already voted for {} in term {}", 
                 request->candidateid(), voted_for_, current_term_);
  }
  
  reply->set_term(current_term_);
  reply->set_votegranted(vote_granted);
}

void Raft::handle_append_entries(const raftpb::AppendEntriesRequest* request,
                                 raftpb::AppendEntriesReply* reply) {
  std::lock_guard<std::mutex> lock(mtx);
  
  logger->debug("Received AppendEntries from {} for term {} (heartbeat: {})", 
               request->leaderid(), request->term(), 
               request->entries_size() == 0);
  
  // Reply false if term < currentTerm (§5.1)
  if (request->term() < current_term_) {
    reply->set_term(current_term_);
    reply->set_success(false);
    logger->debug("Rejected AppendEntries from {} - stale term {} < {}", 
                 request->leaderid(), request->term(), current_term_);
    return;
  }
  
  // If RPC request or response contains term T > currentTerm:
  // set currentTerm = T, convert to follower (§5.1)
  if (request->term() > current_term_) {
    logger->info("Discovered higher term {} from leader {}, updating from term {}", 
                request->term(), request->leaderid(), current_term_);
    become_follower(request->term());
  }
  
  // Reset election timer - we heard from the leader
  reset_election_timer();
  
  // Update leader id
  leader_id_ = request->leaderid();
  
  // If we're a candidate and we receive AppendEntries from current term leader,
  // recognize the leader and become follower
  if (role_ == Role::CANDIDATE && request->term() == current_term_) {
    logger->info("Recognized leader {} in term {}, becoming follower", 
                request->leaderid(), current_term_);
    role_ = Role::FOLLOWER;
  }
  
  // For lab 1, just accept heartbeats
  reply->set_term(current_term_);
  reply->set_success(true);
}

// Helper function implementations

int Raft::get_random_election_timeout() const {
  // Election timeout between 150-300ms as recommended in the paper
  static thread_local std::mt19937 rng(std::random_device{}());
  std::uniform_int_distribution<int> dist(150, 300);
  return dist(rng);
}

void Raft::reset_election_timer() {
  // Note: caller must hold mtx lock
  last_heartbeat_ = std::chrono::steady_clock::now();
}

void Raft::election_timer_thread() {
  logger->info("Election timer thread started for instance {}", id);
  
  while (running_.load() && !is_dead()) {
    int timeout_ms = get_random_election_timeout();
    std::this_thread::sleep_for(std::chrono::milliseconds(timeout_ms));
    
    if (!running_.load() || is_dead()) {
      break;
    }
    
    // Check if election timeout has elapsed
    std::lock_guard<std::mutex> lock(mtx);
    auto now = std::chrono::steady_clock::now();
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        now - last_heartbeat_).count();
    
    // If we're not the leader and haven't heard from leader, start election
    if (role_ != Role::LEADER && elapsed >= timeout_ms) {
      logger->info("Election timeout elapsed ({} ms), starting election", elapsed);
      start_election();
    }
  }
  
  logger->info("Election timer thread stopped for instance {}", id);
}

void Raft::heartbeat_timer_thread() {
  logger->info("Heartbeat timer thread started for instance {}", id);
  
  const int heartbeat_interval_ms = 50; // Send heartbeats every 50ms
  
  while (running_.load() && !is_dead()) {
    std::this_thread::sleep_for(std::chrono::milliseconds(heartbeat_interval_ms));
    
    if (!running_.load() || is_dead()) {
      break;
    }
    
    std::lock_guard<std::mutex> lock(mtx);
    
    // Only send heartbeats if we're the leader
    if (role_ == Role::LEADER) {
      send_heartbeats();
    }
  }
  
  logger->info("Heartbeat timer thread stopped for instance {}", id);
}

void Raft::become_follower(uint64_t new_term) {
  // Note: caller must hold mtx lock
  logger->info("Instance {} becoming follower for term {}", id, new_term);
  
  current_term_ = new_term;
  role_ = Role::FOLLOWER;
  voted_for_ = 0;
  leader_id_ = 0;
  
  // Don't reset election timer here - let the caller decide
}

void Raft::become_candidate() {
  // Note: caller must hold mtx lock
  logger->info("Instance {} becoming candidate for term {}", id, current_term_ + 1);
  
  role_ = Role::CANDIDATE;
  current_term_++;
  voted_for_ = id; // Vote for self
  leader_id_ = 0;
  
  reset_election_timer();
}

void Raft::become_leader() {
  // Note: caller must hold mtx lock
  logger->info("Instance {} becoming leader for term {}", id, current_term_);
  
  role_ = Role::LEADER;
  leader_id_ = id;
  
  // Initialize leader state (for future labs)
  for (const auto& peer : peer_addrs) {
    next_index_[peer.first] = log_.size();
    match_index_[peer.first] = 0;
  }
  
  // Send initial heartbeat immediately
  send_heartbeats();
}

void Raft::start_election() {
  // Note: caller must hold mtx lock
  
  // Transition to candidate
  become_candidate();
  
  logger->info("Instance {} starting election for term {}", id, current_term_);
  
  uint64_t election_term = current_term_;
  int total_peers = peer_addrs.size() + 1; // Include self
  int votes_needed = total_peers / 2 + 1;
  
  // Use a shared counter for votes
  auto votes_received = std::make_shared<std::atomic<int>>(1); // Vote for self
  auto election_won = std::make_shared<std::atomic<bool>>(false);
  
  // Request votes from all peers
  for (const auto& peer : peer_addrs) {
    uint64_t peer_id = peer.first;
    
    std::thread([this, peer_id, election_term, votes_received, 
                 election_won, votes_needed]() {
      if (is_dead() || !running_.load()) {
        return;
      }
      
      raftpb::RequestVoteRequest request;
      request.set_term(election_term);
      request.set_candidateid(this->id);
      request.set_lastlogindex(0);  // Simplified for lab 1
      request.set_lastlogterm(0);
      
      raftpb::RequestVoteReply reply;
      auto context = create_context(peer_id);
      
      grpc::Status status;
      bool peer_exists = false;
      {
        std::lock_guard<std::mutex> lock(mtx);
        peer_exists = (peers_.find(peer_id) != peers_.end());
      }
      
      if (!peer_exists) {
        return;
      }
      status = peers_[peer_id]->RequestVote(context.get(), request, &reply);
      
      
      if (!status.ok()) {
        logger->debug("RequestVote to {} failed: {}", peer_id, status.error_message());
        return;
      }
      
      std::lock_guard<std::mutex> lock(mtx);
      
      // If we discover a higher term, become follower
      if (reply.term() > current_term_) {
        logger->info("Discovered higher term {} during election, stepping down", reply.term());
        become_follower(reply.term());
        return;
      }
      
      // Only count vote if we're still a candidate in the same term
      if (role_ != Role::CANDIDATE || current_term_ != election_term) {
        return;
      }
      
      if (reply.votegranted()) {
        int current_votes = votes_received->fetch_add(1) + 1;
        logger->info("Received vote from {} ({}/{})", peer_id, current_votes, votes_needed);
        
        // Check if we've won the election
        if (current_votes >= votes_needed && !election_won->exchange(true)) {
          logger->info("Won election with {} votes", current_votes);
          become_leader();
        }
      } else {
        logger->debug("Vote denied by {} for term {}", peer_id, election_term);
      }
    }).detach();
  }
}

void Raft::send_heartbeats() {
  // Note: caller must hold mtx lock
  
  logger->debug("Leader {} sending heartbeats for term {}", id, current_term_);
  
  uint64_t heartbeat_term = current_term_;
  
  // Send AppendEntries (heartbeat) to all peers
  for (const auto& peer : peer_addrs) {
    uint64_t peer_id = peer.first;
    
    std::thread([this, peer_id, heartbeat_term]() {
      if (is_dead() || !running_.load()) {
        return;
      }
      
      raftpb::AppendEntriesRequest request;
      request.set_term(heartbeat_term);
      request.set_leaderid(this->id);
      request.set_prevlogindex(0);  // Simplified for lab 1
      request.set_prevlogterm(0);
      request.set_leadercommit(0);
      // Empty entries for heartbeat
      
      raftpb::AppendEntriesReply reply;
      auto context = create_context(peer_id);
      
      grpc::Status status;
      bool peer_exists = false;
      {
        std::lock_guard<std::mutex> lock(mtx);
        peer_exists = (peers_.find(peer_id) != peers_.end());
      }
      
      if (!peer_exists) {
        return;
      }
      
      status = peers_[peer_id]->AppendEntries(context.get(), request, &reply);
      
      
      if (!status.ok()) {
        logger->debug("AppendEntries to {} failed: {}", peer_id, status.error_message());
        return;
      }
      
      std::lock_guard<std::mutex> lock(mtx);
      
      // If we discover a higher term, step down
      if (reply.term() > current_term_) {
        logger->info("Discovered higher term {} while sending heartbeat, stepping down", 
                    reply.term());
        become_follower(reply.term());
        reset_election_timer();
      }
    }).detach();
  }
}

} // namespace rafty
