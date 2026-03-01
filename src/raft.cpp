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

grpc::Status RaftServiceImpl::RequestVote(
    grpc::ServerContext* context,
    const raftpb::RequestVoteRequest* request,
    raftpb::RequestVoteReply* reply) {
  std::lock_guard<std::mutex> lock(raft_->mtx);

  raft_->logger->debug("Received RequestVote from {} for term {}",
                       request->candidateid(), request->term());

  if (request->term() < raft_->current_term_) {
    reply->set_term(raft_->current_term_);
    reply->set_votegranted(false);
    raft_->logger->debug("Rejected vote for {} – stale term {} < {}",
                         request->candidateid(), request->term(),
                         raft_->current_term_);
    return grpc::Status::OK;
  }

  if (request->term() > raft_->current_term_) {
    raft_->logger->info("Discovered higher term {} from candidate {}, stepping down",
                        request->term(), request->candidateid());
    raft_->become_follower(request->term());
    raft_->reset_election_timer();
  }

  bool vote_granted = false;
  if (raft_->voted_for_ == 0 || raft_->voted_for_ == request->candidateid()) {
    vote_granted = true;
    raft_->voted_for_ = request->candidateid();
    raft_->reset_election_timer();
    raft_->logger->info("Granted vote to {} for term {}",
                        request->candidateid(), raft_->current_term_);
  } else {
    raft_->logger->debug("Rejected vote for {} – already voted for {} in term {}",
                         request->candidateid(), raft_->voted_for_,
                         raft_->current_term_);
  }

  reply->set_term(raft_->current_term_);
  reply->set_votegranted(vote_granted);
  return grpc::Status::OK;
}

grpc::Status RaftServiceImpl::AppendEntries(
    grpc::ServerContext* context,
    const raftpb::AppendEntriesRequest* request,
    raftpb::AppendEntriesReply* reply) {
  std::lock_guard<std::mutex> lock(raft_->mtx);

  raft_->logger->debug("Received AppendEntries from {} for term {} (heartbeat: {})",
                       request->leaderid(), request->term(),
                       request->entries_size() == 0);

  if (request->term() < raft_->current_term_) {
    reply->set_term(raft_->current_term_);
    reply->set_success(false);
    raft_->logger->debug("Rejected AppendEntries from {} – stale term {} < {}",
                         request->leaderid(), request->term(),
                         raft_->current_term_);
    return grpc::Status::OK;
  }

  if (request->term() > raft_->current_term_) {
    raft_->logger->info("Discovered higher term {} from leader {}, stepping down",
                        request->term(), request->leaderid());
    raft_->become_follower(request->term());
  }

  raft_->reset_election_timer();
  raft_->leader_id_ = request->leaderid();

  if (raft_->role_ == Role::CANDIDATE) {
    raft_->logger->info("Recognized leader {} in term {}, reverting to follower",
                        request->leaderid(), raft_->current_term_);
    raft_->role_ = Role::FOLLOWER;
  }

  reply->set_term(raft_->current_term_);
  reply->set_success(true);
  return grpc::Status::OK;
}

Raft::Raft(const Config &config, MessageQueue<ApplyResult> &ready)
    : logger(utils::logger::get_logger(config.id)), id(config.id), listening_addr(config.addr),
      peer_addrs(config.peer_addrs), dead(false), ready_queue(ready),
  // TODO: add more field if desired
      current_term_(0), voted_for_(0), role_(Role::FOLLOWER), leader_id_(0), commit_index_(0), last_applied_(0), running_(false)
{
  // TODO: finish it
  
  LogEntry initial;
  initial.term  = 0;
  initial.index = 0;
  initial.data  = "";
  log_.push_back(initial);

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
  std::lock_guard<std::mutex> lock(mtx);
  
  State state;
  state.term = current_term_;
  state.is_leader = (role_ == Role::LEADER);
  
  return state;
}

ProposalResult Raft::propose(const std::string &data) {
  // TODO: lab 2
  std::lock_guard<std::mutex> lock(mtx);

  ProposalResult result;
  result.index=0;
  result.term=current_term_;
  result.is_leader= (role_ == Role::LEADER);

  if (!result.is_leader) return result;

  LogEntry entry;
  entry.term  = current_term_;
  entry.index = log_.size();
  entry.data  = data;
  log_.push_back(entry);

  result.index = entry.index;
  result.term  = entry.term;
  logger->info("Leader {} appended log entry index={} term={}", id, entry.index, entry.term);

  for (const auto& peer : peer_addrs) {
    uint64_t peer_id = peer.first;
    std::thread([this, peer_id]() {
      //helper function To DO
    }).detach();
  }

  return result;
}

ProposalResult Raft::propose_sync(const std::string &data) {
  // TODO: lab 3
  return {0,0,false};
}

// TODO: add more functions if desired.

int Raft::get_random_election_timeout() const {
  static thread_local std::mt19937 rng(std::random_device{}());
  std::uniform_int_distribution<int> dist(150, 300);
  return dist(rng);
}

void Raft::reset_election_timer() {
  last_heartbeat_ = std::chrono::steady_clock::now();
}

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

void Raft::become_follower(uint64_t new_term) {
  logger->info("Instance {} becoming follower for term {}", id, new_term);
  
  current_term_ = new_term;
  role_ = Role::FOLLOWER;
  voted_for_ = 0;
  leader_id_ = 0;
}

void Raft::become_candidate() {
  logger->info("Instance {} becoming candidate for term {}", id, current_term_ + 1);
  
  role_ = Role::CANDIDATE;
  current_term_++;
  voted_for_ = id;
  leader_id_ = 0;
  
  reset_election_timer();
}

void Raft::become_leader() {
  logger->info("Instance {} becoming leader for term {}", id, current_term_);
  
  role_ = Role::LEADER;
  leader_id_ = id;

  for (const auto& peer : peer_addrs) {
    uint64_t peer_id = peer.first;
    next_index_[peer_id] = log_.size();
    match_index_[peer_id] = 0;
  }
  
  send_heartbeats();
}

void Raft::start_election() {
  
  become_candidate();
  
  logger->info("Instance {} starting election for term {}", id, current_term_);
  
  uint64_t election_term = current_term_;
  int total_peers = peer_addrs.size() + 1;
  int votes_needed = total_peers / 2 + 1;
  
  auto votes_received = std::make_shared<std::atomic<int>>(1);
  auto election_won = std::make_shared<std::atomic<bool>>(false);
  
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
      request.set_lastlogindex(0);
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
      
      if (reply.term() > current_term_) {
        logger->info("Discovered higher term {} during election, stepping down", reply.term());
        become_follower(reply.term());
        reset_election_timer();
        return;
      }
      
      if (role_ != Role::CANDIDATE || current_term_ != election_term) {
        return;
      }
      
      if (reply.votegranted()) {
        int current_votes = votes_received->fetch_add(1) + 1;
        logger->info("Received vote from {} ({}/{})", peer_id, current_votes, votes_needed);
        
        if (current_votes >= votes_needed && !election_won->exchange(true)) {
          if (role_ == Role::CANDIDATE && current_term_ == election_term) {
            logger->info("Won election with {} votes", current_votes);
            become_leader();
          }
          
        }
      } else {
        logger->debug("Vote denied by {} for term {}", peer_id, election_term);
      }
    }).detach();
  }
}

void Raft::send_heartbeats() {
  
  logger->debug("Leader {} sending heartbeats for term {}", id, current_term_);
  
  uint64_t heartbeat_term = current_term_;
  
  for (const auto& peer : peer_addrs) {
    uint64_t peer_id = peer.first;
    
    std::thread([this, peer_id, heartbeat_term]() {
      if (is_dead() || !running_.load()) {
        return;
      }
      
      raftpb::AppendEntriesRequest request;
      request.set_term(heartbeat_term);
      request.set_leaderid(this->id);
      request.set_prevlogindex(0);
      request.set_prevlogterm(0);
      request.set_leadercommit(0);
      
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
