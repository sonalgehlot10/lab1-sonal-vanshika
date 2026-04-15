#pragma once

#include <cstdint>
#include <future>
#include <mutex>
#include <string>
#include <sstream>
#include <unordered_map>

#include <grpcpp/grpcpp.h>

#include "common/common.hpp"
#include "kv.grpc.pb.h"
#include "rafty/raft.hpp"

namespace kv {

enum class OpType { PUT, GET, APPEND };

struct Op {
  OpType      type;
  std::string key;
  std::string value;
  uint64_t    client_id;
  uint64_t    seq_num;
};

struct ApplyNotification {
  bool        is_leader_mismatch; 
  std::string value;
};

static std::string serialize_op(OpType type, const std::string &key,
                                const std::string &value,
                                uint64_t client_id, uint64_t seq_num) {
  std::ostringstream oss;
  switch (type) {
    case OpType::PUT:    oss << "PUT ";    break;
    case OpType::GET:    oss << "GET ";    break;
    case OpType::APPEND: oss << "APPEND "; break;
  }
  oss << client_id << " " << seq_num << " "
      << key.size() << " " << key << " " << value;
  return oss.str();
}

static Op deserialize_op(const std::string &data) {
  std::istringstream iss(data);
  Op op;
  std::string type_str;
  iss >> type_str;
  if      (type_str == "PUT")    op.type = OpType::PUT;
  else if (type_str == "GET")    op.type = OpType::GET;
  else                           op.type = OpType::APPEND;

  size_t key_len;
  iss >> op.client_id >> op.seq_num >> key_len;
  iss.get();
  op.key.resize(key_len);
  iss.read(&op.key[0], static_cast<std::streamsize>(key_len));
  iss.get();
  std::getline(iss, op.value);
  return op;
}

class KvServer : public kvpb::KvService::Service {
public:
  explicit KvServer(rafty::Raft &raft) : raft_(raft), stopped_(false) {}

  ~KvServer() {
    std::lock_guard<std::mutex> lk(mu_);
    stopped_ = true;
    for (auto &[idx, entry] : pending_) {
      try {
        entry.promise.set_value(ApplyNotification{true, ""});
      } catch (...) {}
    }
    pending_.clear();
  }

  void on_apply(const rafty::ApplyResult &result) {
    if (!result.valid) return;

    Op op = deserialize_op(result.data);

    std::string result_value;
    bool is_duplicate = false;

    {
      std::lock_guard<std::mutex> lk(mu_);

      auto it = rifl_table_.find(op.client_id);
      if (it != rifl_table_.end() && it->second.seq_num >= op.seq_num) {
        result_value = it->second.value;
        is_duplicate = true;
      }

      if (!is_duplicate) {
        switch (op.type) {
          case OpType::PUT:
            store_[op.key] = op.value;
            result_value = "";
            break;
          case OpType::APPEND:
            store_[op.key] += op.value;
            result_value = "";
            break;
          case OpType::GET: {
            auto sit = store_.find(op.key);
            result_value = (sit != store_.end()) ? sit->second : "";
            break;
          }
        }
        rifl_table_[op.client_id] = {op.seq_num, result_value};
      }

      auto pit = pending_.find(result.index);
      if (pit != pending_.end()) {
        bool mismatch = (pit->second.client_id != op.client_id || pit->second.seq_num   != op.seq_num);
        try {
          pit->second.promise.set_value(ApplyNotification{mismatch, result_value});
        } catch (...) {}
        pending_.erase(pit);
      }
    }
  }

  grpc::Status Put(grpc::ServerContext *context,
                   const kvpb::PutRequest *request,
                   kvpb::KvResponse *response) override {
    (void)context;

    std::string data = serialize_op(OpType::PUT, request->key(),
                                    request->value(),
                                    request->client_id(), request->seq_num());

    auto [index, term, is_leader] = propose_op(data);
    (void)term;

    if (!is_leader) {
      response->set_status(kvpb::KV_NOTLEADER);
      return grpc::Status::OK;
    }

    auto notif = wait_for_index(index, request->client_id(), request->seq_num());
    if (!notif.has_value() || notif->is_leader_mismatch) {
      response->set_status(kvpb::KV_TIMEOUT);
    } else {
      response->set_status(kvpb::KV_SUCCESS);
    }
    return grpc::Status::OK;
  }


  grpc::Status Get(grpc::ServerContext *context,
                   const kvpb::GetRequest *request,
                   kvpb::GetResponse *response) override {
    (void)context;

    std::string data = serialize_op(OpType::GET, request->key(), "",
                                    request->client_id(), request->seq_num());

    auto [index, term, is_leader] = propose_op(data);
    (void)term;

    if (!is_leader) {
      response->set_status(kvpb::KV_NOTLEADER);
      return grpc::Status::OK;
    }

    auto notif = wait_for_index(index, request->client_id(), request->seq_num());
    if (!notif.has_value() || notif->is_leader_mismatch) {
      response->set_status(kvpb::KV_TIMEOUT);
    } else {
      response->set_status(kvpb::KV_SUCCESS);
      response->set_value(notif->value);
    }
    return grpc::Status::OK;
  }

  grpc::Status Append(grpc::ServerContext *context,
                      const kvpb::AppendRequest *request,
                      kvpb::KvResponse *response) override {
    (void)context;

    std::string data = serialize_op(OpType::APPEND, request->key(),
                                    request->value(),
                                    request->client_id(), request->seq_num());

    auto [index, term, is_leader] = propose_op(data);
    (void)term;

    if (!is_leader) {
      response->set_status(kvpb::KV_NOTLEADER);
      return grpc::Status::OK;
    }

    auto notif = wait_for_index(index, request->client_id(), request->seq_num());
    if (!notif.has_value() || notif->is_leader_mismatch) {
      response->set_status(kvpb::KV_TIMEOUT);
    } else {
      response->set_status(kvpb::KV_SUCCESS);
    }
    return grpc::Status::OK;
  }

private:

  struct ProposeResult { uint64_t index; uint64_t term; bool is_leader; };

  ProposeResult propose_op(const std::string &data) {
    auto pr = raft_.propose(data);
    return {pr.index, pr.term, pr.is_leader};
  }

  std::optional<ApplyNotification> wait_for_index(uint64_t index, uint64_t client_id, uint64_t seq_num) {
    std::future<ApplyNotification> fut;
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (stopped_) return std::nullopt;
      auto &entry    = pending_[index];
      entry.client_id = client_id;
      entry.seq_num   = seq_num;
      fut = entry.promise.get_future();
    }
 
    if (fut.wait_for(std::chrono::seconds(4)) == std::future_status::timeout) {
      std::lock_guard<std::mutex> lk(mu_);
      pending_.erase(index);
      return std::nullopt;
    }
    return fut.get();
  }

  struct RiflEntry {
    uint64_t    seq_num;
    std::string value;
  };

  struct PendingEntry {
    std::promise<ApplyNotification> promise;
    uint64_t client_id;
    uint64_t seq_num;
  };

  rafty::Raft &raft_;
  std::mutex   mu_;
  bool         stopped_;

  std::unordered_map<std::string, std::string> store_;

  std::unordered_map<uint64_t, RiflEntry> rifl_table_;
  
  std::unordered_map<uint64_t, PendingEntry> pending_;
};

} // namespace kv