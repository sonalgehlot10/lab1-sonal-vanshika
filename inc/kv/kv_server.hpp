#pragma once

#include <cstdint>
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
  explicit KvServer(rafty::Raft &raft) : raft_(raft) {}

  void on_apply(const rafty::ApplyResult &result) {
    if (!result.valid) return;

    Op op = deserialize_op(result.data);
    {
    std::lock_guard<std::mutex> lk(mu_);

    std::string result_value;
    auto it = rifl_table_.find(op.client_id);
    if (it != rifl_table_.end() && it->second.seq_num >= op.seq_num) {
      result_value = it->second.value;
    } else {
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

    applied_cache_[result.index] = {op.client_id, op.seq_num, result_value};
    apply_cv_.notify_all();
    }
    
  }

  grpc::Status Put(grpc::ServerContext *ctx,
                   const kvpb::PutRequest *request,
                   kvpb::KvResponse *response) override {
    (void)ctx;

    std::string data = serialize_op(OpType::PUT,
                                    request->key(), request->value(),
                                    request->client_id(), request->seq_num());

    auto pr = raft_.propose_sync(data);

    if (!pr.is_leader) {
      response->set_status(kvpb::KV_NOTLEADER);
      return grpc::Status::OK;
    }

    // {
    //   std::lock_guard<std::mutex> lk(mu_);
    //   applied_cache_.erase(pr.index);
    // }
    // response->set_status(kvpb::KV_SUCCESS);
    // return grpc::Status::OK;

    auto result = wait_for_applied(pr.index, request->client_id(),
                                   request->seq_num());
    if (!result.has_value()) {
      response->set_status(kvpb::KV_TIMEOUT);
      return grpc::Status::OK;
    }
    response->set_status(kvpb::KV_SUCCESS);
    return grpc::Status::OK;
  }

  grpc::Status Get(grpc::ServerContext *ctx,
                   const kvpb::GetRequest *request,
                   kvpb::GetResponse *response) override {
    (void)ctx;

    std::string data = serialize_op(OpType::GET,
                                    request->key(), "",
                                    request->client_id(), request->seq_num());

    auto pr = raft_.propose_sync(data);

    if (!pr.is_leader) {
      response->set_status(kvpb::KV_NOTLEADER);
      return grpc::Status::OK;
    }
    
    auto result = wait_for_applied(pr.index, request->client_id(),
                                   request->seq_num());
 
    if (!result.has_value()) {
      response->set_status(kvpb::KV_TIMEOUT);
      return grpc::Status::OK;
    }
    // std::string value;
    // {
    //   std::lock_guard<std::mutex> lk(mu_);
    //   auto cit = applied_cache_.find(pr.index);
    //   if (cit != applied_cache_.end()) {
    //     value = cit->second.value;
    //     applied_cache_.erase(cit);
    //   }
    // }
    response->set_status(kvpb::KV_SUCCESS);
    response->set_value(result.value());
    return grpc::Status::OK;
  }

  grpc::Status Append(grpc::ServerContext *ctx,
                      const kvpb::AppendRequest *request,
                      kvpb::KvResponse *response) override {
    (void)ctx;

    std::string data = serialize_op(OpType::APPEND,
                                    request->key(), request->value(),
                                    request->client_id(), request->seq_num());

    auto pr = raft_.propose_sync(data);

    if (!pr.is_leader) {
      response->set_status(kvpb::KV_NOTLEADER);
      return grpc::Status::OK;
    }

    // {
    //   std::lock_guard<std::mutex> lk(mu_);
    //   applied_cache_.erase(pr.index);
    // }
    // response->set_status(kvpb::KV_SUCCESS);
    // return grpc::Status::OK;
    auto result = wait_for_applied(pr.index, request->client_id(),
                                   request->seq_num());
    if (!result.has_value()) {
      response->set_status(kvpb::KV_TIMEOUT);
      return grpc::Status::OK;
    }
    response->set_status(kvpb::KV_SUCCESS);
    return grpc::Status::OK;
  }

private:

  std::optional<std::string> wait_for_applied(uint64_t index,
                                              uint64_t client_id,
                                              uint64_t seq_num) {
    std::unique_lock<std::mutex> lk(mu_);
    bool ok = apply_cv_.wait_for(lk, std::chrono::seconds(4),
        [&]() {
          auto it = applied_cache_.find(index);
          return it != applied_cache_.end()
              && it->second.client_id == client_id
              && it->second.seq_num   == seq_num;
        });
 
    if (!ok) return std::nullopt;
 
    auto it = applied_cache_.find(index);
    std::string value = it->second.value;
    applied_cache_.erase(it);
    return value;
  }

  struct RiflEntry {
    uint64_t    seq_num;
    std::string value;
  };

  struct CachedResult {
    uint64_t    client_id;
    uint64_t    seq_num;
    std::string value;
  };

  rafty::Raft &raft_;
  std::mutex   mu_;
  std::condition_variable apply_cv_;

  std::unordered_map<std::string, std::string> store_;

  std::unordered_map<uint64_t, RiflEntry> rifl_table_;

  std::unordered_map<uint64_t, CachedResult> applied_cache_;
};

} // namespace kv