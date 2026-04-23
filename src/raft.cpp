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
    //raft_->reset_election_timer();
  }

  if (request->term() == raft_->current_term_ &&
      raft_->leader_id_ != 0 &&
      raft_->leader_id_ != request->candidateid()) {
    raft_->logger->debug("Rejected vote for {} – leader {} already known for term {}",
                         request->candidateid(), raft_->leader_id_,
                         raft_->current_term_);
    reply->set_term(raft_->current_term_);
    reply->set_votegranted(false);
    return grpc::Status::OK;
  }

  bool vote_granted = false;

  uint64_t my_last_index = raft_->log_.back().index;
  uint64_t my_last_term  = raft_->log_.back().term;
  bool log_ok = false;
  if (request->lastlogterm() > my_last_term) {
    log_ok = true;
  } else if (request->lastlogterm() == my_last_term &&
             request->lastlogindex() >= my_last_index) {
    log_ok = true;
  }

  if (!log_ok) {
    raft_->logger->debug("Rejected vote for {} – candidate log not up-to-date "
                         "(candidate term/index {}/{}, ours {}/{})",
                         request->candidateid(), request->lastlogterm(),
                         request->lastlogindex(), my_last_term, my_last_index);
  } else if (raft_->voted_for_ == 0 ||
             raft_->voted_for_ == request->candidateid()) {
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

  raft_->logger->debug("Received AppendEntries from {} for term {} (entries: {})",
                       request->leaderid(), request->term(), request->entries_size());

  if (request->term() < raft_->current_term_) {
    reply->set_term(raft_->current_term_);
    reply->set_success(false);
    return grpc::Status::OK;
  }

  if (request->term() > raft_->current_term_) {
    raft_->become_follower(request->term());
  } else if (request->term() == raft_->current_term_) {
    if (raft_->role_ == Role::LEADER && request->leaderid() != raft_->id) {
      raft_->logger->info("Discovered another leader {} in same term {}, "
                          "stepping down",
                          request->leaderid(), request->term());
      raft_->become_follower(request->term());
    }
  }

  raft_->reset_election_timer();
  raft_->leader_id_ = request->leaderid();
  //raft_->voted_for_ = request->leaderid();
  if (raft_->role_ == Role::CANDIDATE) {
    raft_->role_ = Role::FOLLOWER;
  }

  uint64_t prev_idx  = request->prevlogindex();
  uint64_t prev_term = request->prevlogterm();

  if (prev_idx >= raft_->log_.size() ||
      raft_->log_[prev_idx].term != prev_term) {
    reply->set_term(raft_->current_term_);
    reply->set_success(false);
    return grpc::Status::OK;
  }

  for (int i = 0; i < request->entries_size(); i++) {
    const auto& e = request->entries(i);
    uint64_t idx = e.index();

    if (idx < raft_->log_.size()) {
      if (raft_->log_[idx].term != e.term()) {
        raft_->log_.resize(idx);
      } else {
        continue;
      }
    }
    LogEntry entry;
    entry.term  = e.term();
    entry.index = e.index();
    entry.data  = e.data();
    raft_->log_.push_back(entry);
  }

  if (request->leadercommit() > raft_->commit_index_) {
    raft_->commit_index_ = std::min(
        request->leadercommit(),
        (uint64_t)raft_->log_.size() - 1
    );
    raft_->apply_committed_entries();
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

  uint64_t current_term_copy = current_term_;
  for (const auto& peer : peer_addrs) {
    uint64_t peer_id = peer.first;
    std::thread([this, peer_id, current_term_copy]() {
      replicate_to_peer(peer_id, current_term_copy);
    }).detach();
  }

  return result;
}

ProposalResult Raft::propose_sync(const std::string &data) {
  // TODO: lab 3
  ProposalResult result = propose(data);
  if (!result.is_leader) return result;

  const uint64_t target_index = result.index;
  const uint64_t propose_term = result.term;

  static constexpr auto kApplyTimeout = std::chrono::seconds(4);
  std::unique_lock<std::mutex> lock(mtx);

  bool applied = commit_cv_.wait_for(lock, kApplyTimeout, [&] {
    if (last_applied_ >= target_index) return true;
    if (role_ != Role::LEADER || current_term_ != propose_term) return true;
    if (!running_.load() || is_dead()) return true;
    return false;
  });

  bool still_leader = (role_ == Role::LEADER && current_term_ == propose_term);
  bool entry_applied = (last_applied_ >= target_index);

  if (!applied || !still_leader || !entry_applied) {
    result.is_leader = false;
  }
 
  return result;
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
    // bool is_leader = false;
    // {
    //   std::lock_guard<std::mutex> lock(mtx);
    //   is_leader = (role_ == Role::LEADER);
    // }

    // if (is_leader) {
    //   send_heartbeats();
    // }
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
    next_index_[peer.first] = log_.size();
    match_index_[peer.first] = 0;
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
      uint64_t last_idx, last_term;
      {
        std::lock_guard<std::mutex> lock(mtx);
        last_idx  = log_.back().index;
        last_term = log_.back().term;
      }
      request.set_lastlogindex(last_idx);
      request.set_lastlogterm(last_term);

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
      //status = peers_[peer_id]->RequestVote(context.get(), request, &reply);
      raftpb::RaftService::Stub* stub = nullptr;
      {
        std::lock_guard<std::mutex> lock(mtx);
        auto it = peers_.find(peer_id);
        if (it == peers_.end()) return;
        stub = it->second.get();
      }
      status = stub->RequestVote(context.get(), request, &reply);
      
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
      
      uint64_t ni, prev_idx, prev_term, leader_commit;
      std::vector<LogEntry> entries_to_send;
      {
        std::lock_guard<std::mutex> lock(mtx);
        if (role_ != Role::LEADER || current_term_ != heartbeat_term) return;
        ni          = next_index_.count(peer_id) ? next_index_[peer_id] : log_.size();
        prev_idx    = ni - 1;
        prev_term   = (prev_idx < log_.size()) ? log_[prev_idx].term : 0;
        leader_commit = commit_index_;

        for (uint64_t i = ni; i < log_.size(); i++) {
          entries_to_send.push_back(log_[i]);
        }
      }

      // Checking if peer exist
      // {
      //   std::lock_guard<std::mutex> lock(mtx);
      //   if (peers_.find(peer_id) == peers_.end()) return;
      // }

      raftpb::RaftService::Stub* stub = nullptr;
      {
        std::lock_guard<std::mutex> lock(mtx);
        auto it = peers_.find(peer_id);
        if (it == peers_.end()) return;
        stub = it->second.get();
      }

      raftpb::AppendEntriesRequest request;
      request.set_term(heartbeat_term);
      request.set_leaderid(this->id);
      request.set_prevlogindex(prev_idx);
      request.set_prevlogterm(prev_term);
      request.set_leadercommit(leader_commit);

      for (const auto& e : entries_to_send) {
        auto* pb = request.add_entries();
        pb->set_term(e.term);
        pb->set_index(e.index);
        pb->set_data(e.data);
      }
      
      raftpb::AppendEntriesReply reply;
      auto context = create_context(peer_id);
      //auto status  = peers_[peer_id]->AppendEntries(context.get(), request, &reply);
      auto status = stub->AppendEntries(context.get(), request, &reply);
      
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
        return;
      }

      if (role_ != Role::LEADER || current_term_ != heartbeat_term) return;

      if (reply.success()) {
        uint64_t new_match = prev_idx + entries_to_send.size();
        if (new_match > match_index_[peer_id]) {
          match_index_[peer_id] = new_match;
          next_index_[peer_id] = new_match + 1;
        }
        update_commit_index();
      } else {
        if (next_index_[peer_id] > 1) {
          next_index_[peer_id]--;
        }
      }


    }).detach();
  }
}

void Raft::replicate_to_peer(uint64_t peer_id, uint64_t term) {
  while (!is_dead() && running_.load()) {
    uint64_t ni, prev_idx, prev_term, leader_commit;
    std::vector<LogEntry> entries_to_send;

    {
      std::lock_guard<std::mutex> lock(mtx);
      if (role_ != Role::LEADER || current_term_ != term) return;
      ni            = next_index_[peer_id];
      prev_idx      = ni - 1;
      prev_term     = (prev_idx < log_.size()) ? log_[prev_idx].term : 0;
      leader_commit = commit_index_;
      for (uint64_t i = ni; i < log_.size(); i++) {
        entries_to_send.push_back(log_[i]);
      }
    }

    // {
    //   std::lock_guard<std::mutex> lock(mtx);
    //   if (peers_.find(peer_id) == peers_.end()) return;
    // }
    raftpb::RaftService::Stub* stub = nullptr;
    {
      std::lock_guard<std::mutex> lock(mtx);
      auto it = peers_.find(peer_id);
      if (it == peers_.end()) return;
      stub = it->second.get();
    }

    raftpb::AppendEntriesRequest request;
    request.set_term(term);
    request.set_leaderid(id);
    request.set_prevlogindex(prev_idx);
    request.set_prevlogterm(prev_term);
    request.set_leadercommit(leader_commit);
    for (const auto& e : entries_to_send) {
      auto* pb = request.add_entries();
      pb->set_term(e.term);
      pb->set_index(e.index);
      pb->set_data(e.data);
    }

    raftpb::AppendEntriesReply reply;
    auto context = create_context(peer_id);
    //auto status  = peers_[peer_id]->AppendEntries(context.get(), request, &reply);
    auto status = stub->AppendEntries(context.get(), request, &reply);
    
    if (!status.ok()) {
      logger->debug("replicate_to_peer: AppendEntries to {} failed", peer_id);
      return;
    }

    std::lock_guard<std::mutex> lock(mtx);

    if (reply.term() > current_term_) {
      become_follower(reply.term());
      reset_election_timer();
      return;
    }

    if (role_ != Role::LEADER || current_term_ != term) return;

    if (reply.success()) {
      uint64_t new_match = prev_idx + entries_to_send.size();
      if (new_match > match_index_[peer_id]) {
        match_index_[peer_id] = new_match;
      }
      next_index_[peer_id] = match_index_[peer_id] + 1;
      update_commit_index();
      return;
    } else {
      if (next_index_[peer_id] > 1) {
        next_index_[peer_id]--;
      }
    }
  }
}

void Raft::update_commit_index() {
  int total = (int)peer_addrs.size() + 1;
  int majority = total / 2 + 1;

  for (uint64_t n = log_.size() - 1; n > commit_index_; n--) {
    if (log_[n].term != current_term_) continue;

    int count = 1;
    for (const auto& peer : peer_addrs) {
      if (match_index_[peer.first] >= n) count++;
    }

    if (count >= majority) {
      commit_index_ = n;
      logger->info("Leader {} advancing commit_index to {}", id, commit_index_);
      apply_committed_entries();
      break;
    }
  }
}

void Raft::apply_committed_entries() {
  while (last_applied_ < commit_index_) {
    last_applied_++;
    ApplyResult result;
    result.valid = true;
    result.index = last_applied_;
    result.data  = log_[last_applied_].data;
    logger->info("Applying log entry index={} data={}", result.index, result.data);
    apply(result);
  }
  commit_cv_.notify_all();
}

} // namespace rafty
