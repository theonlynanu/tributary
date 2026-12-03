#pragma once

// A whole cluster in one process, for tests: a controller and three
// brokers, each on its own thread and port, each with its own data
// directory, talking over TCP on localhost. Stopping a broker looks to the
// others exactly like a crash: its connections close and its heartbeats
// stop. Timeouts are short so tests run in seconds:
//
//   session timeout 600 ms, heartbeat 50 ms, follower lag limit 400 ms,
//   follower fetch wait 100 ms
//
// Topic "orders" has 3 partitions on all 3 brokers. By the assignment
// rotation, partition 0's preferred leader is broker 1, partition 1's is
// broker 2 and partition 2's is broker 3. Topic "solo" has one partition
// with one replica, on broker 1.

#include <chrono>
#include <functional>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "broker/broker.h"
#include "controller/controller.h"
#include "net/listener.h"
#include "test_util.h"

namespace tributary {

inline const std::chrono::milliseconds kTestLag(400);
inline const std::chrono::milliseconds kTestSession(600);

// Ports nobody is using right now: bind port 0, note what the kernel
// chose, and let go. (Another program could grab one before a broker binds
// it, but on a test machine that's vanishingly unlikely.)
inline std::vector<uint16_t> FreePorts(int n) {
    std::vector<std::unique_ptr<Listener>> held;
    std::vector<uint16_t> ports;
    for (int i = 0; i < n; ++i) {
        held.push_back(Listener::Listen(0));
        ports.push_back(held.back()->port());
    }
    return ports;
}

// Polls `cond` every 10 ms for up to `limit`.
inline bool WaitUntil(
    const std::function<bool()>& cond,
    std::chrono::milliseconds limit = std::chrono::milliseconds(5000)) {
    const auto deadline = std::chrono::steady_clock::now() + limit;
    while (std::chrono::steady_clock::now() < deadline) {
        if (cond()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return cond();
}

inline Record Rec(const std::string& value) {
    Record r;
    r.value = value;
    return r;
}

class TestCluster {
   public:
    TestCluster() {
        // Every node must have the same config (the controller checks), so
        // choose all the ports first.
        const std::vector<uint16_t> ports = FreePorts(4);
        config_.controller = {0, "127.0.0.1", ports[0]};
        for (int i = 0; i < 3; ++i)
            config_.brokers.push_back({i + 1, "127.0.0.1", ports[i + 1]});
        config_.data_dir = dir_.path();
        config_.topics = {{"orders", 3, 3}, {"solo", 1, 1}};
        StartController();
        for (int id = 1; id <= 3; ++id) StartBroker(id);
        // Ready once every partition's preferred leader leads.
        WaitUntil([this] {
            for (int32_t p = 0; p < 3; ++p) {
                Partition* x = P(p + 1, p);
                if (!x || !x->is_leader()) return false;
            }
            return true;
        });
    }
    ~TestCluster() {
        StopController();
        for (int id = 1; id <= 3; ++id) StopBroker(id);
    }

    void StartController() {
        ControllerOptions o;
        o.session_timeout = kTestSession;
        controller_ = std::make_unique<Controller>(config_, o);
        std::string error;
        if (!controller_->Start(&error)) {
            std::cout << "  controller failed to start: " << error << "\n";
            controller_.reset();
            return;
        }
        Controller* c = controller_.get();
        controller_thread_ = std::thread([c] { c->Run(); });
    }

    void StopController() {
        if (!controller_) return;
        controller_->Stop();
        controller_thread_.join();
        controller_.reset();
    }

    void StartBroker(int id) {
        BrokerOptions o;
        o.min_insync_replicas = 2;
        o.replica_lag_max = kTestLag;
        o.hw_checkpoint_interval = std::chrono::milliseconds(100);
        o.heartbeat_interval = std::chrono::milliseconds(50);
        o.session_timeout = kTestSession;
        o.fetcher.max_wait = std::chrono::milliseconds(100);
        o.fetcher.retry_backoff = std::chrono::milliseconds(50);
        o.fetcher.connect_timeout = std::chrono::milliseconds(500);
        Slot& s = slots_[id - 1];
        s.broker = std::make_unique<Broker>(config_, id, o);
        std::string error;
        if (!s.broker->Start(&error)) {
            std::cout << "  broker " << id << " failed to start: " << error
                      << "\n";
            s.broker.reset();
            return;
        }
        Broker* b = s.broker.get();
        s.thread = std::thread([b] { b->Run(); });
    }

    void StopBroker(int id) {
        Slot& s = slots_[id - 1];
        if (!s.broker) return;
        s.broker->Stop();
        s.thread.join();
        s.broker.reset();
    }

    Broker* B(int id) { return slots_[id - 1].broker.get(); }
    Controller* C() { return controller_.get(); }

    Partition* P(int broker_id, int32_t partition,
                 const std::string& topic = "orders") {
        Broker* b = B(broker_id);
        return b ? b->FindPartition(topic, partition) : nullptr;
    }

    // The broker that leads `partition` now, by the controller's table.
    int32_t LeaderOf(int32_t partition, const std::string& topic = "orders") {
        if (!controller_) return -1;
        for (const LeaderAndIsr& row : controller_->Partitions()) {
            if (row.topic == topic && row.partition == partition)
                return row.leader_id;
        }
        return -1;
    }

    std::string SegmentPath(int broker_id, int32_t partition) const {
        return config_.PartitionDir(broker_id, "orders", partition) +
               "/00000000000000000000.log";
    }

    const ClusterConfig& config() const { return config_; }

   private:
    struct Slot {
        std::unique_ptr<Broker> broker;
        std::thread thread;
    };
    TempDir dir_;
    ClusterConfig config_;
    std::unique_ptr<Controller> controller_;
    std::thread controller_thread_;
    Slot slots_[3];
};

}  // namespace tributary
