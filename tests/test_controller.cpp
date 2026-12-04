// Tests of the controller process over TCP. The "brokers" here are just
// sockets sending the controller's requests by hand, so each test controls
// exactly when heartbeats stop.
//
// Topic "t": 3 partitions on brokers 1-3; t-0's replicas are [1,2,3].

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <ostream>
#include <string>
#include <thread>
#include <vector>

#include "common/log.h"
#include "controller/controller.h"
#include "net/connect.h"
#include "protocol/rpc.h"
#include "test.h"
#include "test_util.h"

namespace tributary {

std::ostream& operator<<(std::ostream& os, ErrorCode e) {
    return os << ErrorName(e);
}

namespace {

using std::chrono::milliseconds;
using Clock = std::chrono::steady_clock;
using V = std::vector<int32_t>;

const milliseconds kSession(600);

ClusterConfig config(const std::string& dir) {
    ClusterConfig c;
    c.controller = {0, "127.0.0.1", 1};
    for (int i = 1; i <= 3; ++i)
        c.brokers.push_back({i, "127.0.0.1", static_cast<uint16_t>(41100 + i)});
    c.data_dir = dir;
    c.topics = {{"t", 3, 3}};
    return c;
}

class RunningController {
   public:
    explicit RunningController(const ClusterConfig& c) {
        ControllerOptions o;
        o.listen_port = 0;
        o.session_timeout = kSession;
        controller_ = std::make_unique<Controller>(c, o);
        std::string error;
        ok_ = controller_->Start(&error);
        if (!ok_) {
            std::cout << "  controller failed to start: " << error << "\n";
            return;
        }
        thread_ = std::thread([this] { controller_->Run(); });
    }
    ~RunningController() {
        controller_->Stop();
        if (thread_.joinable()) thread_.join();
    }
    bool ok() const { return ok_; }
    uint16_t port() const { return controller_->port(); }
    Controller& get() { return *controller_; }

   private:
    std::unique_ptr<Controller> controller_;
    std::thread thread_;
    bool ok_ = false;
};

// A broker, as far as the controller can tell.
class FakeBroker {
   public:
    FakeBroker(int32_t id, uint16_t controller_port, uint32_t fingerprint)
        : id_(id), fingerprint_(fingerprint) {
        socket_ = ConnectTo("127.0.0.1", controller_port, milliseconds(2000));
    }
    ErrorCode Register() {
        BrokerRegisterRequest req;
        req.broker_id = id_;
        req.host = "127.0.0.1";
        req.port = static_cast<uint16_t>(41100 + id_);
        req.config_fingerprint = fingerprint_;
        BrokerRegisterResponse resp;
        if (Call(socket_, ++cid_, req, &resp) != CallStatus::kOk)
            return ErrorCode::kUnknownServerError;
        if (resp.error == ErrorCode::kNone) epoch = resp.broker_epoch;
        return resp.error;
    }
    BrokerHeartbeatResponse Heartbeat(int64_t known_version = -1) {
        BrokerHeartbeatRequest req;
        req.broker_id = id_;
        req.broker_epoch = epoch;
        req.metadata_version = known_version;
        BrokerHeartbeatResponse resp;
        if (Call(socket_, ++cid_, req, &resp) != CallStatus::kOk) {
            resp.error = ErrorCode::kUnknownServerError;
        }
        return resp;
    }
    AlterIsrResponse Alter(const LeaderAndIsr& row, V isr) {
        AlterIsrRequest req;
        req.broker_id = id_;
        req.broker_epoch = epoch;
        req.topic = row.topic;
        req.partition = row.partition;
        req.leader_epoch = row.leader_epoch;
        req.isr_version = row.isr_version;
        req.isr = isr;
        AlterIsrResponse resp;
        if (Call(socket_, ++cid_, req, &resp) != CallStatus::kOk) {
            resp.error = ErrorCode::kUnknownServerError;
        }
        return resp;
    }
    Socket& socket() { return socket_; }
    int64_t epoch = -1;

   private:
    int32_t id_;
    uint32_t fingerprint_;
    Socket socket_;
    int32_t cid_ = 0;
};

// Heartbeats for some brokers every 100 ms, on a thread, until destroyed.
class Heartbeater {
   public:
    explicit Heartbeater(std::vector<FakeBroker*> brokers)
        : brokers_(std::move(brokers)) {
        thread_ = std::thread([this] {
            while (!stop_) {
                for (FakeBroker* b : brokers_) b->Heartbeat();
                std::this_thread::sleep_for(milliseconds(100));
            }
        });
    }
    ~Heartbeater() {
        stop_ = true;
        thread_.join();
    }

   private:
    std::vector<FakeBroker*> brokers_;
    std::atomic<bool> stop_{false};
    std::thread thread_;
};

LeaderAndIsr row(Controller& c, int32_t partition) {
    for (const LeaderAndIsr& p : c.Partitions()) {
        if (p.partition == partition) return p;
    }
    return LeaderAndIsr{};
}

bool wait_until(const std::function<bool()>& cond,
                milliseconds limit = milliseconds(5000)) {
    const Clock::time_point deadline = Clock::now() + limit;
    while (Clock::now() < deadline) {
        if (cond()) return true;
        std::this_thread::sleep_for(milliseconds(10));
    }
    return cond();
}

// ---------------------------------------------------------------------------

void test_register_checks_the_config() {
    TempDir dir;
    const ClusterConfig c = config(dir.path());
    RunningController rc(c);
    CHECK(rc.ok());

    FakeBroker stranger(1, rc.port(), ConfigFingerprint(c) ^ 1);
    CHECK_EQ(stranger.Register(), ErrorCode::kConfigMismatch);
    FakeBroker unknown(9, rc.port(), ConfigFingerprint(c));
    CHECK_EQ(unknown.Register(), ErrorCode::kUnknownBroker);
    FakeBroker b1(1, rc.port(), ConfigFingerprint(c));
    CHECK_EQ(b1.Register(), ErrorCode::kNone);
    CHECK(b1.epoch > 0);

    // Any difference in brokers or topics changes the fingerprint.
    ClusterConfig other = c;
    other.topics[0].partitions = 4;
    CHECK(ConfigFingerprint(other) != ConfigFingerprint(c));
    other = c;
    other.brokers[2].host = "elsewhere";
    CHECK(ConfigFingerprint(other) != ConfigFingerprint(c));
    other = c;
    other.data_dir = "/tmp/somewhere-else";  // may differ per host
    CHECK_EQ(ConfigFingerprint(other), ConfigFingerprint(c));
}

void test_heartbeat_carries_table_only_when_changed() {
    TempDir dir;
    const ClusterConfig c = config(dir.path());
    RunningController rc(c);
    FakeBroker b1(1, rc.port(), ConfigFingerprint(c));
    CHECK_EQ(b1.Register(), ErrorCode::kNone);

    const BrokerHeartbeatResponse first = b1.Heartbeat(-1);
    CHECK_EQ(first.error, ErrorCode::kNone);
    CHECK(first.has_state);
    CHECK_EQ(first.partitions.size(), size_t{3});
    CHECK_EQ(first.live_brokers.size(),
             size_t{3});  // 2 and 3 are in their grace period
    if (first.partitions.size() == 3) {
        CHECK_EQ(first.partitions[0].leader_id, 1);
        CHECK(first.partitions[0].isr == V({1, 2, 3}));
    }
    const BrokerHeartbeatResponse second = b1.Heartbeat(first.metadata_version);
    CHECK(!second.has_state);
    CHECK(second.partitions.empty());

    // Not registered: told to register.
    FakeBroker b2(2, rc.port(), ConfigFingerprint(c));
    CHECK_EQ(b2.Heartbeat().error, ErrorCode::kUnknownBroker);
}

void test_silent_leader_is_replaced() {
    TempDir dir;
    const ClusterConfig c = config(dir.path());
    RunningController rc(c);
    FakeBroker b1(1, rc.port(), ConfigFingerprint(c));
    FakeBroker b2(2, rc.port(), ConfigFingerprint(c));
    FakeBroker b3(3, rc.port(), ConfigFingerprint(c));
    CHECK_EQ(b1.Register(), ErrorCode::kNone);
    CHECK_EQ(b2.Register(), ErrorCode::kNone);
    CHECK_EQ(b3.Register(), ErrorCode::kNone);

    // 2 and 3 keep beating; 1 goes quiet.
    Heartbeater beats({&b2, &b3});
    const Clock::time_point start = Clock::now();
    CHECK(wait_until([&] { return row(rc.get(), 0).leader_id == 2; }));
    const auto took =
        std::chrono::duration_cast<milliseconds>(Clock::now() - start);
    CHECK(took >= kSession / 2);  // not before the session ran out...
    CHECK(took < kSession + milliseconds(500));  // ...and soon after

    const LeaderAndIsr p0 = row(rc.get(), 0);
    CHECK_EQ(p0.leader_epoch, 1);
    CHECK(p0.isr == V({2, 3}));
    // Broker 2 hears about it in its next heartbeat. (Sent on a second
    // connection: b2's own belongs to the heartbeat thread.)
    FakeBroker b2_again(2, rc.port(), ConfigFingerprint(c));
    b2_again.epoch = b2.epoch;
    const BrokerHeartbeatResponse hb = b2_again.Heartbeat(-1);
    CHECK(hb.has_state);
    CHECK_EQ(hb.live_brokers.size(), size_t{2});
    if (!hb.partitions.empty()) CHECK_EQ(hb.partitions[0].leader_id, 2);

    // Broker 1 is told it's unknown, registers again, and is a follower now.
    CHECK_EQ(b1.Heartbeat().error, ErrorCode::kUnknownBroker);
    CHECK_EQ(b1.Register(), ErrorCode::kNone);
    CHECK_EQ(row(rc.get(), 0).leader_id, 2);
}

void test_alter_isr_over_the_wire() {
    TempDir dir;
    const ClusterConfig c = config(dir.path());
    RunningController rc(c);
    FakeBroker b1(1, rc.port(), ConfigFingerprint(c));
    CHECK_EQ(b1.Register(), ErrorCode::kNone);

    const LeaderAndIsr before = row(rc.get(), 0);
    AlterIsrResponse r = b1.Alter(before, {1, 3});
    CHECK_EQ(r.error, ErrorCode::kNone);
    CHECK(r.state.isr == V({1, 3}));
    CHECK_EQ(r.state.isr_version, before.isr_version + 1);
    CHECK(row(rc.get(), 0).isr == V({1, 3}));

    // The same request again is now stale.
    r = b1.Alter(before, {1});
    CHECK_EQ(r.error, ErrorCode::kFencedEpoch);
    CHECK(r.state.isr == V({1, 3}));
}

void test_metadata_from_the_controller() {
    TempDir dir;
    const ClusterConfig c = config(dir.path());
    RunningController rc(c);
    Socket s = ConnectTo("127.0.0.1", rc.port(), milliseconds(2000));
    MetadataRequest req;
    MetadataResponse resp;
    CHECK(Call(s, 1, req, &resp) == CallStatus::kOk);
    CHECK_EQ(resp.brokers.size(), size_t{3});
    CHECK_EQ(resp.topics.size(), size_t{1});
    if (resp.topics.size() == 1 && resp.topics[0].partitions.size() == 3) {
        const PartitionMetadata& p1 = resp.topics[0].partitions[1];
        CHECK_EQ(p1.leader_id, 2);
        // Replicas and ISR come with it: every replica, preferred leader
        // first, and at the start every replica is in sync.
        CHECK_EQ(p1.replicas.size(), size_t{3});
        if (!p1.replicas.empty()) CHECK_EQ(p1.replicas[0], 2);
        CHECK_EQ(p1.isr.size(), size_t{3});
    }
    // Every broker is presumed alive during its startup grace.
    CHECK(resp.live_brokers == std::vector<int32_t>({1, 2, 3}));
    req.topics = {"nope"};
    CHECK(Call(s, 2, req, &resp) == CallStatus::kOk);
    if (resp.topics.size() == 1)
        CHECK_EQ(resp.topics[0].error, ErrorCode::kUnknownTopicOrPartition);
}

void test_table_survives_controller_restart() {
    TempDir dir;
    const ClusterConfig c = config(dir.path());
    int64_t version_before = 0;
    {
        RunningController rc(c);
        FakeBroker b1(1, rc.port(), ConfigFingerprint(c));
        FakeBroker b2(2, rc.port(), ConfigFingerprint(c));
        CHECK_EQ(b1.Register(), ErrorCode::kNone);
        CHECK_EQ(b2.Register(), ErrorCode::kNone);
        Heartbeater beats({&b1, &b2});
        // Broker 3 never registers: after its grace, t-2 ([3,1,2]) moves to 1.
        CHECK(wait_until([&] { return row(rc.get(), 2).leader_id == 1; }));
        version_before = rc.get().version();
    }
    CHECK(FileExists(dir.path() + "/controller/controller.state"));

    RunningController again(c);
    CHECK(again.ok());
    const LeaderAndIsr p2 = row(again.get(), 2);
    CHECK_EQ(p2.leader_id, 1);
    CHECK_EQ(p2.leader_epoch, 1);
    CHECK(p2.isr == V({1, 2}));
    CHECK(again.get().version() > version_before);

    // A broker registering now gets an epoch it has never had before.
    FakeBroker b1(1, again.port(), ConfigFingerprint(c));
    CHECK_EQ(b1.Register(), ErrorCode::kNone);
    CHECK(b1.epoch > version_before);
}

void test_corrupt_state_file_refuses_to_start() {
    TempDir dir;
    const ClusterConfig c = config(dir.path());
    {
        RunningController rc(c);
    }
    WriteFileBytes(dir.path() + "/controller/controller.state",
                   {'j', 'u', 'n', 'k'});
    ControllerOptions o;
    o.listen_port = 0;
    Controller controller(c, o);
    std::string error;
    CHECK(!controller.Start(&error));
    CHECK(error.find("controller.state") != std::string::npos);
}

void test_stop_is_prompt_with_idle_connections() {
    TempDir dir;
    const ClusterConfig c = config(dir.path());
    auto rc = std::make_unique<RunningController>(c);
    FakeBroker b1(1, rc->port(), ConfigFingerprint(c));
    CHECK_EQ(b1.Register(), ErrorCode::kNone);
    const Clock::time_point start = Clock::now();
    rc.reset();
    CHECK(Clock::now() - start < milliseconds(2000));
    std::vector<uint8_t> reply;
    CHECK(RecvFrame(b1.socket(), &reply) == IoStatus::kClosed);
}

}  // namespace
}  // namespace tributary

int main() {
    tributary::InitLogging("test", "/dev/null");
    tributary::test_register_checks_the_config();
    tributary::test_heartbeat_carries_table_only_when_changed();
    tributary::test_silent_leader_is_replaced();
    tributary::test_alter_isr_over_the_wire();
    tributary::test_metadata_from_the_controller();
    tributary::test_table_survives_controller_restart();
    tributary::test_corrupt_state_file_refuses_to_start();
    tributary::test_stop_is_prompt_with_idle_connections();
    return tributary::ReportResults();
}
