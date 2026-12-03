/**
 * Broker's side of the controller:
 *      - registration
 *      - heartbeats
 *      - applying partition table
 *      - rebuilding replica fetchers
 *      - ISR changes
 *
 * One thread (TalkToController) handles all, meaning no locks are needed beyond
 * what is shared with Stop() and Metadata
 */

#include <algorithm>
#include <chrono>
#include <mutex>
#include <string>
#include <utility>

#include "broker/broker.h"
#include "common/log.h"
#include "net/connect.h"
#include "protocol/rpc.h"

namespace tributary {
namespace {

using Clock = std::chrono::steady_clock;

std::string Join(const std::vector<int32_t>& v) {
    std::string out;
    for (size_t i = 0; i < v.size(); i++) {
        out += (i ? "," : "") + std::to_string(v[i]);
    }
    return out;
}

}  // namespace

std::string Broker::fatal_error() const {
    std::lock_guard<std::mutex> lock(controller_mu_);
    return fatal_error_;
}

void Broker::WakeControllerThread() {
    std::lock_guard<std::mutex> lock(controller_mu_);
    controller_wake_ = true;
    controller_cv_.notify_all();
}

void Broker::TalkToController() {
    const NodeAddress& controller = config_.controller;
    const NodeAddress* self = config_.FindBroker(id_);
    const uint32_t fingerprint = ConfigFingerprint(config_);

    bool registered = false;
    int64_t broker_epoch = -1;
    int64_t known_version = -1;
    int32_t correlation_id = 0;
    bool reachable = true;  // last state logged, so changes are logged once
    Socket socket;

    auto drop_connection = [&](const std::string& why) {
        {
            std::lock_guard<std::mutex> lock(controller_mu_);
            controller_socket_ = nullptr;
        }
        socket.Close();
        if (reachable) {
            LogWarn("controller_unreachable", {{"error", why}});
            reachable = false;
        }
    };

    // check last time a heartbeat succeeded, fence if timed out
    Clock::time_point last_contact = Clock::now();
    bool fenced = true;

    bool first = true;
    while (!stopping_) {
        // Wait one heartbeat interval
        {
            std::unique_lock<std::mutex> lock(controller_mu_);
            if (!first) {
                controller_cv_.wait_for(
                    lock, options_.heartbeat_interval,
                    [this] { return stopping_.load() || controller_wake_; });
            }
            first = false;
            controller_wake_ = false;
            if (stopping_) break;
        }

        if (!fenced && Clock::now() - last_contact > options_.session_timeout) {
            FenceSelf("no heartbeat for a session timeout");
            fenced = true;
            known_version =
                -1;  // ask for the whole table on the next heartbeat
        }
        if (controller_paused_) continue;

        // Check if connected
        if (!socket.valid()) {
            std::string why;
            socket = ConnectTo(controller.host, controller.port,
                               std::max(options_.heartbeat_interval * 4,
                                        std::chrono::milliseconds(500)),
                               &why);
            if (!socket.valid()) {
                drop_connection(why);
                continue;
            }
            // A controller that stops answering mustn't hang this thread.
            socket.SetRecvTimeout(std::chrono::milliseconds(2000));
            std::lock_guard<std::mutex> lock(controller_mu_);
            if (stopping_) break;
            controller_socket_ = &socket;
        }

        // Check if registered
        if (!registered) {
            BrokerRegisterRequest req;
            req.broker_id = id_;
            req.host = self->host;
            req.port = self->port;
            req.config_fingerprint = fingerprint;
            BrokerRegisterResponse resp;
            if (Call(socket, ++correlation_id, req, &resp) != CallStatus::kOk) {
                drop_connection("register failed");
                continue;
            }
            if (resp.error == ErrorCode::kConfigMismatch ||
                resp.error == ErrorCode::kUnknownBroker) {
                // controller and this broker don't agree about the cluster
                const std::string why =
                    std::string("controller refused registration: ") +
                    ErrorName(resp.error) +
                    " (is every node using the same config?)";
                LogError("registration_refused",
                         {{"error", ErrorName(resp.error)}});
                {
                    std::lock_guard<std::mutex> lock(controller_mu_);
                    fatal_error_ = why;
                }
                Stop();
                break;
            }
            if (resp.error != ErrorCode::kNone) {
                drop_connection(ErrorName(resp.error));
                continue;
            }
            registered = true;
            broker_epoch = resp.broker_epoch;
            known_version = -1;  // ask for the whole table
            LogInfo("registered", {{"broker_epoch", broker_epoch}});
        }
        if (!reachable) {
            LogInfo("controller_reachable");
            reachable = true;
        }

        // Heartbeat + apply table
        BrokerHeartbeatRequest hb;
        hb.broker_id = id_;
        hb.broker_epoch = broker_epoch;
        hb.metadata_version = known_version;
        BrokerHeartbeatResponse table;
        if (Call(socket, ++correlation_id, hb, &table) != CallStatus::kOk) {
            drop_connection("heartbeat failed");
            continue;
        }

        if (table.error == ErrorCode::kUnknownBroker) {
            LogWarn("controller_forgot_broker",
                    {{"broker_epoch", broker_epoch}});
            if (!fenced) {
                FenceSelf("controller no longer knows this broker");
                fenced = true;
            }
            registered = false;
            WakeControllerThread();
            continue;
        }

        last_contact = Clock::now();
        fenced = false;
        if (table.has_state) {
            ApplyTable(table);
            known_version = table.metadata_version;
        }

        // ISR changes
        if (!ProposeIsrChanges(socket, broker_epoch, &correlation_id)) {
            registered = false;
            WakeControllerThread();
        }
    }

    std::lock_guard<std::mutex> lock(controller_mu_);
    controller_socket_ = nullptr;
}

void Broker::FenceSelf(const std::string& why) {
    int led = 0;
    for (auto& entry : partitions_) {
        Partition* p = entry.second.get();

        if (!p->is_leader()) continue;

        p->BecomeFollower(-1, p->leader_epoch());
        led++;
    }
    {
        // answer Metadata with no leaders so clients ask another broker
        std::lock_guard<std::mutex> lock(table_mu_);
        table_.clear();
        have_table_ = false;
    }
    LogWarn("fenced_self", {{"reason", why}, {"partitions_stepped_down", led}});
    RebuildFetchers();
    NotifyAppended();  // waiting acks=all producers learn they lost leadership
}

void Broker::ApplyTable(const BrokerHeartbeatResponse& table) {
    const Clock::time_point now = Clock::now();
    for (const LeaderAndIsr& row : table.partitions) {
        Partition* p = FindPartition(row.topic, row.partition);
        if (!p) continue;  // not a replica here

        if (row.leader_id == id_) {
            if (p->role() != Partition::Role::kLeader ||
                p->leader_epoch() != row.leader_epoch) {
                p->BecomeLeader(row.leader_epoch, row.isr, row.isr_version,
                                now);
                LogInfo("became_leader",
                        {{"topic", row.topic},
                         {"partition", row.partition},
                         {"leader_epoch", row.leader_epoch},
                         {"isr", Join(row.isr)},
                         {"log_end_offset", p->log_end_offset()},
                         {"high_watermark", p->high_watermark()}});
            } else {
                // Same term; the controller may have changed the ISR itself
                // (a follower died). Ignored if not newer than what we have.
                p->ApplyIsr(row.isr, row.isr_version);
            }
        } else if (p->role() != Partition::Role::kFollower ||
                   p->leader_id() != row.leader_id ||
                   p->leader_epoch() != row.leader_epoch) {
            const bool was_leader = p->role() == Partition::Role::kLeader;
            const int64_t removed =
                p->BecomeFollower(row.leader_id, row.leader_epoch);
            if (removed < 0) {
                LogError("become_follower_failed",
                         {{"topic", row.topic},
                          {"partition", row.partition},
                          {"errno", errno}});
                continue;
            }
            LogInfo(
                row.leader_id == -1 ? "partition_offline" : "became_follower",
                {{"topic", row.topic},
                 {"partition", row.partition},
                 {"leader", row.leader_id},
                 {"leader_epoch", row.leader_epoch},
                 {"was_leader", was_leader},
                 {"records_truncated", removed},
                 {"log_end_offset", p->log_end_offset()}});
        }
    }
    {
        std::lock_guard<std::mutex> lock(table_mu_);
        table_ = table.partitions;
        have_table_ = true;
    }
    RebuildFetchers();
    // Roles changed, so waiting fetches and acks=all produces should look
    // again (former leader's waiting producers get NOT_LEADER).
    NotifyAppended();
}

void Broker::RebuildFetchers() {
    // Which partitions each leader should be fetched for
    std::map<int32_t, std::vector<Partition*>> plan;
    for (auto& entry : partitions_) {
        Partition* p = entry.second.get();
        if (p->role() == Partition::Role::kFollower && p->leader_id() >= 0) {
            plan[p->leader_id()].push_back(p);
        }
    }

    std::lock_guard<std::mutex> lock(fetchers_mu_);
    if (stopping_) return;
    // replace the fetchers whose partition set changed, keep the rest
    std::vector<int32_t> gone;
    for (auto& entry : fetchers_) {
        const auto it = plan.find(entry.first);
        if (it == plan.end() || it->second != fetcher_plan_[entry.first]) {
            entry.second->RequestStop();
            gone.push_back(entry.first);
        }
    }
    for (int32_t leader : gone) {
        fetchers_[leader]->Join();
        fetchers_.erase(leader);
        fetcher_plan_.erase(leader);
    }
    for (auto& entry : plan) {
        if (fetchers_.count(entry.first) != 0) continue;
        const NodeAddress* leader = config_.FindBroker(entry.first);
        if (!leader) continue;
        auto fetcher = std::make_unique<ReplicaFetcher>(
            id_, *leader, entry.second, options_.fetcher);
        fetcher->Start();
        fetchers_[entry.first] = std::move(fetcher);
        fetcher_plan_[entry.first] = entry.second;
    }
}

bool Broker::ProposeIsrChanges(Socket& socket, int64_t broker_epoch,
                               int32_t* correlation_id) {
    const Clock::time_point now = Clock::now();
    bool hw_advanced = false;
    for (auto& entry : partitions_) {
        Partition* p = entry.second.get();
        std::vector<int32_t> wanted;
        if (!p->ProposedIsr(now, options_.replica_lag_max, &wanted)) continue;

        AlterIsrRequest req;
        req.broker_id = id_;
        req.broker_epoch = broker_epoch;
        req.topic = p->topic();
        req.partition = p->index();
        req.leader_epoch = p->leader_epoch();
        req.isr_version = p->isr_version();
        req.isr = wanted;
        const std::vector<int32_t> before = p->isr();
        AlterIsrResponse resp;
        if (Call(socket, ++*correlation_id, req, &resp) != CallStatus::kOk)
            return true;
        if (resp.error == ErrorCode::kUnknownBroker) return false;
        if (resp.error != ErrorCode::kNone) {
            LogDebug("alter_isr_refused", {{"topic", req.topic},
                                           {"partition", req.partition},
                                           {"error", ErrorName(resp.error)}});
            continue;
        }
        hw_advanced |= p->ApplyIsr(resp.state.isr, resp.state.isr_version);
        const bool shrank = resp.state.isr.size() < before.size();
        LogInfo(shrank ? "isr_shrunk" : "isr_expanded",
                {{"topic", req.topic},
                 {"partition", req.partition},
                 {"isr", Join(resp.state.isr)},
                 {"previous_isr", Join(before)}});
    }
    // A dropped follower may have been holding back the HW
    if (hw_advanced) NotifyAppended();
    return true;
}

}  // namespace tributary
