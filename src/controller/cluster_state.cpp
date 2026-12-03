#include "cluster_state.h"

#include <algorithm>
#include <charconv>
#include <set>
#include <sstream>

#include "common/assignment.h"

namespace tributary {
namespace {

/**
 * Whether input vector has the provided value (broker id).
 */
bool Contains(const std::vector<int32_t>& v, int32_t x) {
    return std::find(v.begin(), v.end(), x) != v.end();
}

/**
 * Checks if a string is a valid integer, and stores it in *out if so.
 */
bool ParseInt(const std::string& s, int64_t* out) {
    const char* end = s.data() + s.size();
    const auto r = std::from_chars(s.data(), end, *out);
    return !s.empty() && r.ec == std::errc() && r.ptr == end;
}

/**
 * Join integers into a single comma separated string.
 */
std::string JoinInts(const std::vector<int32_t>& v) {
    std::string out;
    for (size_t i = 0; i < v.size(); i++) {
        out += (i ? "," : "") + std::to_string(v[i]);
    }
    return out;
}

bool SplitInts(const std::string& s, std::vector<int32_t>* out) {
    out->clear();
    std::stringstream in(s);
    std::string item;
    while (std::getline(in, item, ',')) {
        int64_t x = 0;
        if (!ParseInt(item, &x)) return false;

        out->push_back(static_cast<int32_t>(x));
    }
    return !out->empty();
}

constexpr const char* kStateHeader = "tributary-controller-state 1";

}  // namespace

ClusterState::ClusterState(const ClusterConfig& config, Clock::time_point now)
    : config_(config) {
    for (const TopicConfig& t : config_.topics) {
        for (int32_t part = 0; part < t.partitions; part++) {
            LeaderAndIsr s;
            s.topic = t.name;
            s.partition = part;
            s.replicas = ReplicasFor(config_, t.name, part);
            s.isr = s.replicas;
            s.leader_id = s.replicas.front();
            partitions_[{t.name, part}] = s;
        }
    }

    for (const NodeAddress& b : config_.brokers) {
        BrokerStatus status;
        status.last_seen = now;  // grace period starts now
        brokers_[b.id] = status;
    }
}

void ClusterState::SortLikeReplicas(LeaderAndIsr* row) {
    std::vector<int32_t> sorted;
    for (int32_t rep : row->replicas) {
        if (Contains(row->isr, rep)) {
            sorted.push_back(rep);
        }
    }
    row->isr = sorted;
}

bool ClusterState::IsLive(int32_t id) const {
    const auto it = brokers_.find(id);
    return it != brokers_.end() && it->second.liveness != Liveness::kDead;
}

int32_t ClusterState::PickLeader(const LeaderAndIsr& row) const {
    for (int32_t rep : row.replicas) {
        if (Contains(row.isr, rep) && IsLive(rep)) {
            return rep;
        }
    }
    return -1;
}

void ClusterState::OnDeaths(const std::vector<int32_t>& ids,
                            std::vector<Change>* changes) {
    // Mark all given brokers as dead
    for (int32_t id : ids) {
        brokers_[id].liveness = Liveness::kDead;
    }

    // Fix each partition
    for (auto& entry : partitions_) {
        LeaderAndIsr& p = entry.second;
        const LeaderAndIsr before = p;

        // get ISR's living members
        std::vector<int32_t> live_isr;
        for (int32_t rep : p.isr) {
            if (IsLive(rep)) {
                live_isr.push_back(rep);
            }
        }
        // shrink the ISR unless it would be left empty
        if (!live_isr.empty()) {
            p.isr = live_isr;
        }

        // If leader died, elect a new one or go offline
        if (p.leader_id != -1 && !IsLive(p.leader_id)) {
            p.leader_id = PickLeader(p);
            p.leader_epoch++;
        }

        // If anything changed, bump ISR version
        if (p.isr != before.isr || p.leader_id != before.leader_id) {
            p.isr_version++;
            changes->push_back(
                {before, p, "broker_died", ids.size() == 1 ? ids[0] : -1});
        }
    }
    // Bump partition table version
    version_++;
}

void ClusterState::ElectOffline(std::vector<Change>* changes,
                                int32_t registered) {
    for (auto& entry : partitions_) {
        LeaderAndIsr& p = entry.second;
        if (p.leader_id != -1) continue;

        const int32_t leader = PickLeader(p);
        if (leader == -1) continue;

        const LeaderAndIsr before = p;
        p.leader_id = leader;
        p.leader_epoch++;
        p.isr_version++;
        changes->push_back({before, p, "broker_registered", registered});
    }
}

ErrorCode ClusterState::Register(int32_t id, Clock::time_point now,
                                 int64_t* broker_epoch,
                                 std::vector<Change>* changes) {
    const auto it = brokers_.find(id);
    if (it == brokers_.end()) return ErrorCode::kUnknownBroker;

    // Re-registration means broker restarted or lost its session, and its prior
    // role has to be filled
    if (it->second.liveness == Liveness::kRegistered ||
        (it->second.liveness == Liveness::kGrace &&
         it->second.broker_epoch >= 0)) {
        OnDeaths({id}, changes);
    }

    version_++;
    BrokerStatus& status = brokers_[id];
    status.liveness = Liveness::kRegistered;
    status.broker_epoch = version_;
    status.last_seen = now;
    *broker_epoch = status.broker_epoch;
    ElectOffline(changes, id);
    return ErrorCode::kNone;
}

bool ClusterState::Authenticate(int32_t id, int64_t broker_epoch) {
    const auto it = brokers_.find(id);
    if (it == brokers_.end() || broker_epoch < 0 ||
        it->second.broker_epoch != broker_epoch) {
        return false;
    }
    if (it->second.liveness == Liveness::kRegistered) return true;
    // In its grace period with the epoch from the state file, broker is
    // registered before a controller restart and still the same life
    if (it->second.liveness == Liveness::kGrace) {
        it->second.liveness = Liveness::kRegistered;
        return true;
    }
    return false;  // declared dead
}

ErrorCode ClusterState::Heartbeat(int32_t id, int64_t broker_epoch,
                                  Clock::time_point now) {
    if (!Authenticate(id, broker_epoch)) return ErrorCode::kUnknownBroker;
    brokers_[id].last_seen = now;
    return ErrorCode::kNone;
}

std::vector<int32_t> ClusterState::ExpireSessions(
    Clock::time_point now, std::chrono::milliseconds timeout,
    std::vector<Change>* changes) {
    std::vector<int32_t> expired;
    for (const auto& entry : brokers_) {
        if (entry.second.liveness != Liveness::kDead &&
            now - entry.second.last_seen > timeout) {
            expired.push_back(entry.first);
        }
    }
    if (!expired.empty()) {
        OnDeaths(expired, changes);
    }

    return expired;
}

ErrorCode ClusterState::AlterIsr(const AlterIsrRequest& request,
                                 LeaderAndIsr* state,
                                 std::vector<Change>* changes) {
    // Error handling
    const auto b = brokers_.find(request.broker_id);
    const auto it = partitions_.find({request.topic, request.partition});
    if (it != partitions_.end()) {
        *state = it->second;
    }

    if (b == brokers_.end() ||
        !Authenticate(request.broker_id, request.broker_epoch)) {
        return ErrorCode::kUnknownBroker;
    }

    if (it == partitions_.end()) {
        return ErrorCode::kUnknownTopicOrPartition;
    }

    LeaderAndIsr& p = it->second;

    if (p.leader_id != request.broker_id) {
        return ErrorCode::kNotLeader;
    }
    if (p.leader_epoch != request.leader_epoch ||
        p.isr_version != request.isr_version) {
        return ErrorCode::kFencedEpoch;
    }

    // Proposed ISR: leader, replicas, no repeasts, no new dead brokers
    const std::set<int32_t> proposed(request.isr.begin(), request.isr.end());
    if (proposed.size() != request.isr.size() ||
        proposed.count(p.leader_id) == 0) {
        return ErrorCode::kInvalidRequest;
    }

    for (int32_t row : proposed) {
        if (!Contains(p.replicas, row)) return ErrorCode::kInvalidRequest;
        if (!Contains(p.isr, row) && !IsLive(row))
            return ErrorCode::kInvalidRequest;
    }

    LeaderAndIsr next = p;
    next.isr = request.isr;
    SortLikeReplicas(&next);
    if (next.isr == p.isr) return ErrorCode::kNone;  // Nothing to do

    next.isr_version++;
    changes->push_back({p, next, "alter_isr", request.broker_id});
    p = next;
    *state = p;
    version_++;
    return ErrorCode::kNone;
}

std::vector<LeaderAndIsr> ClusterState::Partitions() const {
    std::vector<LeaderAndIsr> out;
    // In config order
    for (const TopicConfig& t : config_.topics) {
        for (int32_t p = 0; p < t.partitions; p++) {
            out.push_back(partitions_.at({t.name, p}));
        }
    }
    return out;
}

const LeaderAndIsr* ClusterState::Find(const std::string& topic,
                                       int32_t partition) const {
    const auto it = partitions_.find({topic, partition});
    return it == partitions_.end() ? nullptr : &it->second;
}

std::vector<int32_t> ClusterState::LiveBrokers() const {
    std::vector<int32_t> out;
    for (const auto& entry : brokers_) {
        if (entry.second.liveness != Liveness::kDead) {
            out.push_back(entry.first);
        }
    }
    return out;
}

std::string ClusterState::Serialize() const {
    std::string out = std::string(kStateHeader) + "\n";
    out += "version " + std::to_string(version_) + "\n";

    // Live broker epochs, so that after a controller restart they can carry on
    // without requiring re-registration
    for (const auto& entry : brokers_) {
        if (entry.second.liveness == Liveness::kRegistered) {
            out += "broker " + std::to_string(entry.first) + " " +
                   std::to_string(entry.second.broker_epoch) + "\n";
        }
    }

    for (const LeaderAndIsr& p : Partitions()) {
        out += "partition " + p.topic + " " + std::to_string(p.partition) +
               " " + std::to_string(p.leader_id) + " " +
               std::to_string(p.leader_epoch) + " " +
               std::to_string(p.isr_version) + " " + JoinInts(p.isr) + "\n";
    }
    return out;
}

bool ClusterState::Restore(const std::string& text, std::string* error) {
    auto fail = [error](const std::string& why) {
        if (error) {
            *error = why;
        }
        return false;
    };

    std::istringstream in(text);
    std::string line;
    if (!std::getline(in, line) || line != kStateHeader) {
        return fail("not a controller state file");
    }

    std::map<Key, LeaderAndIsr> restored = partitions_;
    std::map<int32_t, int64_t> epochs;
    int64_t version = -1;
    int line_number = 1;

    while (std::getline(in, line)) {
        line_number++;
        if (line.empty()) continue;

        // pull ot the next word
        std::istringstream words(line);
        std::string type;
        words >> type;

        const std::string where = "line " + std::to_string(line_number) + ": ";
        if (type == "version") {
            std::string v;
            if (!(words >> v) || !ParseInt(v, &version) || version < 0) {
                return fail(where + "bad version");
            }
        } else if (type == "broker") {
            std::string id, epoch;
            int64_t id_i = 0, epoch_i = 0;
            if (!(words >> id >> epoch) || !ParseInt(id, &id_i) ||
                !ParseInt(epoch, &epoch_i) || epoch_i < 0 ||
                brokers_.count(static_cast<int32_t>(id_i)) == 0) {
                return fail(where + "bad broker line");
            }
            epochs[static_cast<int32_t>(id_i)] = epoch_i;
        } else if (type == "partition") {
            std::string topic, p, leader, epoch, isr_version, isr;
            int64_t p_i = 0, leader_i = 0, epoch_i = 0, version_i = 0;
            if (!(words >> topic >> p >> leader >> epoch >> isr_version >>
                  isr) ||
                !ParseInt(p, &p_i) || !ParseInt(leader, &leader_i) ||
                !ParseInt(epoch, &epoch_i) ||
                !ParseInt(isr_version, &version_i) || epoch_i < 0 ||
                version_i < 0) {
                return fail(where + "malformed partition line");
            }

            const auto it = restored.find({topic, static_cast<int32_t>(p_i)});
            if (it == restored.end()) {
                return fail(where + topic + "-" + p + " is not in the config");
            }

            LeaderAndIsr s = it->second;
            if (!SplitInts(isr, &s.isr)) {
                return fail(where + "bad ISR");
            }

            for (int32_t rep : s.isr) {
                if (!Contains(s.replicas, rep)) {
                    return fail(where + "ISR contains a non-replica");
                }
            }
            s.leader_id = static_cast<int32_t>(leader_i);
            if (s.leader_id != -1 && !Contains(s.isr, s.leader_id)) {
                return fail(where + "leader not in the ISR");
            }
            s.leader_epoch = static_cast<int32_t>(epoch_i);
            s.isr_version = static_cast<int32_t>(version_i);
            SortLikeReplicas(&s);
            it->second = s;
        } else {
            return fail(where + "unknown line");
        }
    }

    if (version < 0) {
        return fail("no version line");
    }

    partitions_ = std::move(restored);
    for (const auto& entry : epochs) {
        brokers_[entry.first].broker_epoch = entry.second;  // still in grace
    }

    // Bump past anything from before the restart
    version_ = version + 1;
    return true;
}

}  // namespace tributary
