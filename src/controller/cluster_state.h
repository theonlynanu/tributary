/**
 * The controller's model of the cluster, namely brokers and the partition
 * table.
 *
 * Not thread-safe, the controller server holds a lock around its state.
 */
#pragma once

#include <chrono>
#include <cstdint>
#include <map>
#include <string>
#include <utility>
#include <vector>

#include "common/config.h"
#include "protocol/messages.h"

namespace tributary {

/**
 * The controller's internal model of the cluster state.
 */
class ClusterState {
   public:
    using Clock = std::chrono::steady_clock;

    /**
     * A partition's leader and ISR before and after. Primarily for logging.
     */
    struct Change {
        LeaderAndIsr before;
        LeaderAndIsr after;
        std::string reason;   // "broker_died", "broker_registered", "alter_isr"
        int32_t broker = -1;  // broker in question
    };

    /**
     * Initial table. Every partition defaults to preferred leader, leader epoch
     * 0, and all replicas in-sync.
     */
    ClusterState(const ClusterConfig& config, Clock::time_point now);

    /**
     * Registers a broker with the controller.
     *
     * Returns kUnknownBroker if the config doesn't include the given broker id.
     */
    ErrorCode Register(int32_t id, Clock::time_point now, int64_t* broker_epoch,
                       std::vector<Change>* changes);

    /**
     * Heartbeat signal for broker with id.
     *
     * Returns kUnknownBroker if the broker is not registered or has an outdated
     * broker epoch.
     */
    ErrorCode Heartbeat(int32_t id, int64_t broker_epoch,
                        Clock::time_point now);

    /**
     * Declares all live brokers as dead if last_heard was more than timeout.
     *
     * Returns the broker ids declared dead.
     */
    std::vector<int32_t> ExpireSessions(Clock::time_point now,
                                        std::chrono::milliseconds timeout,
                                        std::vector<Change>* changes);

    /**
     * Applies an ISR alteration request if allowed. *state receives the updated
     * row.
     *
     * Gives *state the current row if there is an error (return value is not
     * kNone).
     */
    ErrorCode AlterIsr(const AlterIsrRequest& request, LeaderAndIsr* state,
                       std::vector<Change>* changes);

    int64_t version() const { return version_; }

    /**
     * Gets the partitions in the table in config order.
     */
    std::vector<LeaderAndIsr> Partitions() const;
    const LeaderAndIsr* Find(const std::string& topic, int32_t partition) const;
    // Returns a sorted list of registered/in-grace broker ids
    std::vector<int32_t> LiveBrokers() const;
    bool IsLive(int32_t id) const;

    /**
     * Gets the partition table as text, including the ISR and epochs of live
     * brokers
     *
     * Primarily for controller's state file.
     */
    std::string Serialize() const;

    /**
     * Restores/replaces the partition table with a Serialize()'d one.
     * Partitions without entries in the input text are left unchanged.
     *
     * Returns false if the text is malformed or doesn't fit the config, and
     * leaves the partition table unchanged.
     */
    bool Restore(const std::string& text, std::string* error);

   private:
    enum class Liveness {
        kGrace,  // grace period at controller start for brokers to connect
        kRegistered,
        kDead,
    };

    struct BrokerStatus {
        Liveness liveness = Liveness::kGrace;
        int64_t broker_epoch = -1;
        Clock::time_point last_seen;
    };

    using Key = std::pair<std::string, int32_t>;

    /**
     * Handling of broker deaths. Takes a list of dead brokers and updates the
     * partition table.
     *
     * A partition with all dead brokers will be marked offline (leader = -1).
     */
    void OnDeaths(const std::vector<int32_t>& ids,
                  std::vector<Change>* changes);

    /**
     * Returns whether broker with id is alive with this epoch. Promotes a
     * broker restored from state file to registered.
     */
    bool Authenticate(int32_t id, int64_t broker_epoch);

    /**
     * Brings back partitions when a broker returns. Gives each offline
     * partition a leader if one is possible.
     */
    void ElectOffline(std::vector<Change>* changes, int32_t registered);

    /**
     * Returns the first live ISR member in replica order, or -1.
     */
    int32_t PickLeader(const LeaderAndIsr& row) const;

    /**
     * Sorts ISR into replica order.
     */
    static void SortLikeReplicas(LeaderAndIsr* row);

    ClusterConfig config_;
    std::map<Key, LeaderAndIsr> partitions_;
    std::map<int32_t, BrokerStatus> brokers_;

    // Current version of the partition table, used for heartbeat checks
    int64_t version_ = 0;
};

}  // namespace tributary
