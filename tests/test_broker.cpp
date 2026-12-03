// End-to-end tests of the broker and the client library, in one process:
// a real Broker listening on a free port, real TCP connections, real logs on
// disk. The client half of each test is exactly what produce/consume do.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <ostream>
#include <string>
#include <thread>
#include <vector>

#include "broker/broker.h"
#include "client/client.h"
#include "cluster_util.h"
#include "common/assignment.h"
#include "common/hash.h"
#include "common/log.h"
#include "net/connect.h"
#include "net/frame.h"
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

// A cluster config for tests: a controller and brokers 1..n on localhost,
// on ports free right now, data in `dir`.
ClusterConfig test_config(const std::string& dir, int brokers,
                          std::vector<TopicConfig> topics) {
    const std::vector<uint16_t> ports = FreePorts(brokers + 1);
    ClusterConfig cfg;
    cfg.controller = {0, "127.0.0.1", ports[0]};
    for (int i = 1; i <= brokers; ++i) {
        cfg.brokers.push_back({i, "127.0.0.1", ports[static_cast<size_t>(i)]});
    }
    cfg.data_dir = dir;
    cfg.topics = std::move(topics);
    return cfg;
}

// A broker running on its own thread, with a controller to give it its
// roles, both stopped and joined on destruction. Ready once every partition
// it holds has a role.
class RunningBroker {
   public:
    RunningBroker(const ClusterConfig& cfg, int32_t id) {
        ControllerOptions co;
        co.session_timeout = std::chrono::milliseconds(3000);
        controller_ = std::make_unique<Controller>(cfg, co);
        std::string error;
        if (!controller_->Start(&error)) {
            std::cout << "  controller Start failed: " << error << "\n";
            return;
        }
        controller_thread_ = std::thread([this] { controller_->Run(); });

        BrokerOptions opts;
        opts.heartbeat_interval = milliseconds(50);
        broker_ = std::make_unique<Broker>(cfg, id, opts);
        ok_ = broker_->Start(&error);
        if (!ok_) {
            std::cout << "  Start failed: " << error << "\n";
            return;
        }
        thread_ = std::thread([this] { broker_->Run(); });
        Broker* b = broker_.get();
        WaitUntil([&cfg, b] {
            for (const TopicConfig& t : cfg.topics) {
                for (int32_t p = 0; p < t.partitions; ++p) {
                    Partition* x = b->FindPartition(t.name, p);
                    if (x && x->role() == Partition::Role::kNone) return false;
                }
            }
            return true;
        });
    }
    ~RunningBroker() {
        if (broker_) broker_->Stop();
        if (thread_.joinable()) thread_.join();
        if (controller_) controller_->Stop();
        if (controller_thread_.joinable()) controller_thread_.join();
    }
    bool ok() const { return ok_; }
    Broker& broker() { return *broker_; }
    uint16_t port() const { return broker_->port(); }

   private:
    std::unique_ptr<Controller> controller_;
    std::thread controller_thread_;
    std::unique_ptr<Broker> broker_;
    std::thread thread_;
    bool ok_ = false;
};

// The same config with every broker's port set to where the test brokers
// actually listen, as a client would see it.
ClusterConfig client_view(ClusterConfig cfg,
                          const std::vector<uint16_t>& ports) {
    for (size_t i = 0; i < cfg.brokers.size() && i < ports.size(); ++i) {
        cfg.brokers[i].port = ports[i];
    }
    return cfg;
}

Record rec(const std::string& key, const std::string& value) {
    Record r;
    r.key = key;
    r.value = value;
    return r;
}

std::vector<std::string> values_of(const std::vector<Record>& records) {
    std::vector<std::string> v;
    for (const Record& r : records) v.push_back(r.value);
    return v;
}

// ---------------------------------------------------------------------------
// Building blocks

void test_fnv1a_known_values() {
    CHECK_EQ_HEX(Fnv1a32(""), 0x811c9dc5u);
    CHECK_EQ_HEX(Fnv1a32("a"), 0xe40c292cu);
    CHECK_EQ_HEX(Fnv1a32("foobar"), 0xbf9cf968u);
}

void test_replica_assignment() {
    ClusterConfig cfg =
        test_config("/unused", 3, {{"orders", 6, 3}, {"clicks", 3, 2}});

    // orders is topic 0: partition p starts at broker index p.
    CHECK(ReplicasFor(cfg, "orders", 0) == std::vector<int32_t>({1, 2, 3}));
    CHECK(ReplicasFor(cfg, "orders", 1) == std::vector<int32_t>({2, 3, 1}));
    CHECK(ReplicasFor(cfg, "orders", 5) == std::vector<int32_t>({3, 1, 2}));
    // clicks is topic 1: shifted by one, so partition 0 isn't led by broker 1
    // too.
    CHECK(ReplicasFor(cfg, "clicks", 0) == std::vector<int32_t>({2, 3}));
    // Out of range.
    CHECK(ReplicasFor(cfg, "orders", 6).empty());
    CHECK(ReplicasFor(cfg, "nope", 0).empty());

    // Leadership is spread evenly: each broker leads 2 of orders' 6.
    std::vector<int> leads(4, 0);
    for (int32_t p = 0; p < 6; ++p)
        ++leads[static_cast<size_t>(ReplicasFor(cfg, "orders", p)[0])];
    CHECK(leads[1] == 2 && leads[2] == 2 && leads[3] == 2);
}

// ---------------------------------------------------------------------------
// Produce and fetch through the client

void test_produce_then_fetch() {
    TempDir dir;
    const ClusterConfig cfg = test_config(dir.path(), 1, {{"orders", 3, 1}});
    RunningBroker b(cfg, 1);
    CHECK(b.ok());
    Client client(client_view(cfg, {b.port()}));

    CHECK_EQ(client.PartitionCount("orders"), 3);
    CHECK_EQ(client.PartitionCount("missing"), -1);

    ProduceResult r1 =
        client.Produce("orders", 1, {rec("k", "a"), rec("k", "b")});
    CHECK_EQ(r1.error, ErrorCode::kNone);
    CHECK_EQ(r1.base_offset, int64_t{0});
    ProduceResult r2 = client.Produce("orders", 1, {rec("", "c")});
    CHECK_EQ(r2.base_offset, int64_t{2});

    std::vector<Record> got;
    const FetchResult f = client.Fetch("orders", 1, 0, &got, milliseconds(0));
    CHECK_EQ(f.error, ErrorCode::kNone);
    CHECK_EQ(f.high_watermark, int64_t{3});
    CHECK(values_of(got) == std::vector<std::string>({"a", "b", "c"}));
    if (got.size() == 3) {
        CHECK_EQ(got[0].key, std::string("k"));
        CHECK_EQ(got[2].offset, int64_t{2});
    }

    // Starting mid-batch skips the earlier records of that batch.
    got.clear();
    client.Fetch("orders", 1, 1, &got, milliseconds(0));
    CHECK(values_of(got) == std::vector<std::string>({"b", "c"}));

    // At the end: nothing, but no error.
    got.clear();
    CHECK_EQ(client.Fetch("orders", 1, 3, &got, milliseconds(0)).error,
             ErrorCode::kNone);
    CHECK(got.empty());

    // Other partitions are separate logs.
    got.clear();
    client.Fetch("orders", 0, 0, &got, milliseconds(0));
    CHECK(got.empty());
}

void test_same_key_same_partition() {
    TempDir dir;
    const ClusterConfig cfg = test_config(dir.path(), 1, {{"orders", 6, 1}});
    RunningBroker b(cfg, 1);
    Client client(client_view(cfg, {b.port()}));

    const int32_t p = client.PartitionFor("orders", "alice");
    CHECK(p >= 0 && p < 6);
    for (int i = 0; i < 20; ++i)
        CHECK_EQ(client.PartitionFor("orders", "alice"), p);
    CHECK_EQ(p, static_cast<int32_t>(Fnv1a32("alice") % 6));

    // No key: round-robin over every partition.
    std::vector<int32_t> seen;
    for (int i = 0; i < 6; ++i)
        seen.push_back(client.PartitionFor("orders", ""));
    std::sort(seen.begin(), seen.end());
    CHECK(seen == std::vector<int32_t>({0, 1, 2, 3, 4, 5}));
}

void test_errors_reported() {
    TempDir dir;
    const ClusterConfig cfg = test_config(dir.path(), 1, {{"orders", 2, 1}});
    RunningBroker b(cfg, 1);
    Client client(client_view(cfg, {b.port()}));

    std::vector<Record> got;
    CHECK_EQ(client.Produce("orders", 7, {rec("", "x")}).error,
             ErrorCode::kUnknownTopicOrPartition);
    CHECK_EQ(client.Produce("nope", 0, {rec("", "x")}).error,
             ErrorCode::kUnknownTopicOrPartition);
    CHECK_EQ(client.Produce("orders", 0, {}).error, ErrorCode::kInvalidRequest);
    CHECK_EQ(client.Fetch("orders", 0, 5, &got, milliseconds(0)).error,
             ErrorCode::kOffsetOutOfRange);
}

// ---------------------------------------------------------------------------
// Raw protocol: things a well-behaved client never sends

void test_broker_rejects_bad_input() {
    TempDir dir;
    const ClusterConfig cfg = test_config(dir.path(), 1, {{"orders", 1, 1}});
    RunningBroker b(cfg, 1);
    Socket s = ConnectTo("127.0.0.1", b.port(), milliseconds(2000));

    // A corrupt batch is refused and nothing is written.
    std::vector<Record> one = {rec("", "x")};
    ProduceRequest req;
    req.entries.push_back({"orders", 0, EncodeBatch(one)});
    req.entries[0].batch.back() ^= 0x01;
    ProduceResponse resp;
    CHECK(Call(s, 1, req, &resp) == CallStatus::kOk);
    if (resp.results.size() == 1)
        CHECK_EQ(resp.results[0].error, ErrorCode::kCorruptMessage);
    CHECK_EQ(b.broker().FindPartition("orders", 0)->log_end_offset(),
             int64_t{0});

    // A bad acks value.
    req.entries[0].batch = EncodeBatch(one);
    req.acks = 7;
    CHECK(Call(s, 2, req, &resp) == CallStatus::kOk);
    if (resp.results.size() == 1)
        CHECK_EQ(resp.results[0].error, ErrorCode::kInvalidRequest);

    // Garbage instead of a request: the broker closes the connection.
    const std::vector<uint8_t> junk = {0x7F, 0x7F, 0, 0, 0, 1};
    CHECK(SendFrame(s, junk) == IoStatus::kOk);
    std::vector<uint8_t> reply;
    CHECK(RecvFrame(s, &reply) == IoStatus::kClosed);
}

void test_follower_replica_says_not_leader() {
    // Two brokers, replication factor 2: broker 2 holds orders-0 but broker
    // 1 leads it. Ask broker 2 directly.
    TempDir dir;
    const ClusterConfig cfg = test_config(dir.path(), 2, {{"orders", 1, 2}});
    RunningBroker b2(cfg, 2);
    CHECK(b2.broker().FindPartition("orders", 0) != nullptr);
    CHECK(!b2.broker().FindPartition("orders", 0)->is_leader());

    Socket s = ConnectTo("127.0.0.1", b2.port(), milliseconds(2000));
    ProduceRequest req;
    req.entries.push_back({"orders", 0, EncodeBatch({rec("", "x")})});
    ProduceResponse resp;
    CHECK(Call(s, 1, req, &resp) == CallStatus::kOk);
    if (resp.results.size() == 1)
        CHECK_EQ(resp.results[0].error, ErrorCode::kNotLeader);
}

// ---------------------------------------------------------------------------
// Long polling

void test_fetch_waits_for_data() {
    TempDir dir;
    const ClusterConfig cfg = test_config(dir.path(), 1, {{"orders", 1, 1}});
    RunningBroker b(cfg, 1);
    const ClusterConfig view = client_view(cfg, {b.port()});

    // A producer appends 150 ms from now, on its own connection.
    std::thread producer([&] {
        std::this_thread::sleep_for(milliseconds(150));
        Client c(view);
        c.Produce("orders", 0, {rec("", "late")});
    });

    Client consumer(view);
    std::vector<Record> got;
    const auto start = Clock::now();
    consumer.Fetch("orders", 0, 0, &got, milliseconds(3000));
    const auto waited =
        std::chrono::duration_cast<milliseconds>(Clock::now() - start).count();
    producer.join();

    CHECK(values_of(got) == std::vector<std::string>({"late"}));
    CHECK(waited >= 100);  // it really waited for the append...
    CHECK(waited < 2000);  // ...and answered as soon as it came
}

void test_fetch_times_out_empty() {
    TempDir dir;
    const ClusterConfig cfg = test_config(dir.path(), 1, {{"orders", 1, 1}});
    RunningBroker b(cfg, 1);
    Client client(client_view(cfg, {b.port()}));

    std::vector<Record> got;
    const auto start = Clock::now();
    const FetchResult f = client.Fetch("orders", 0, 0, &got, milliseconds(200));
    const auto waited =
        std::chrono::duration_cast<milliseconds>(Clock::now() - start).count();
    CHECK_EQ(f.error, ErrorCode::kNone);
    CHECK(got.empty());
    CHECK(waited >= 180);
}

// ---------------------------------------------------------------------------
// Restarts and shutdown

void test_data_survives_restart() {
    TempDir dir;
    const ClusterConfig cfg = test_config(dir.path(), 1, {{"orders", 1, 1}});
    {
        RunningBroker b(cfg, 1);
        Client c(client_view(cfg, {b.port()}));
        c.Produce("orders", 0, {rec("", "one"), rec("", "two")});
    }
    RunningBroker b(cfg, 1);
    Client c(client_view(cfg, {b.port()}));
    CHECK_EQ(c.Produce("orders", 0, {rec("", "three")}).base_offset,
             int64_t{2});

    std::vector<Record> got;
    c.Fetch("orders", 0, 0, &got, milliseconds(0));
    CHECK(values_of(got) == std::vector<std::string>({"one", "two", "three"}));
}

void test_stop_ends_idle_and_waiting_connections() {
    TempDir dir;
    const ClusterConfig cfg = test_config(dir.path(), 1, {{"orders", 1, 1}});
    auto b = std::make_unique<RunningBroker>(cfg, 1);
    // Read the port here, not inside the thread: the thread may still be
    // running when b.reset() destroys the broker below.
    const ClusterConfig view = client_view(cfg, {b->port()});

    // One idle connection, and one fetch waiting up to 30 s for data.
    Socket idle = ConnectTo("127.0.0.1", b->port(), milliseconds(2000));
    std::atomic<bool> fetch_returned{false};
    std::thread waiter([&] {
        // A 1 s client timeout: once the broker is gone the client retries
        // (it can't tell a stop from a failover) until its timeout.
        Client c(view, milliseconds(1000));
        std::vector<Record> got;
        c.Fetch("orders", 0, 0, &got, milliseconds(30000));
        fetch_returned = true;
    });
    std::this_thread::sleep_for(milliseconds(100));

    const auto start = Clock::now();
    b.reset();  // Stop() and join Run()
    waiter.join();
    const auto took =
        std::chrono::duration_cast<milliseconds>(Clock::now() - start).count();

    CHECK(fetch_returned.load());
    CHECK(took < 2500);  // the stop interrupted the 30 s wait
    std::vector<uint8_t> reply;
    CHECK(RecvFrame(idle, &reply) == IoStatus::kClosed);
}

void test_many_clients_at_once() {
    TempDir dir;
    const ClusterConfig cfg = test_config(dir.path(), 1, {{"orders", 4, 1}});
    RunningBroker b(cfg, 1);
    const ClusterConfig view = client_view(cfg, {b.port()});

    constexpr int kClients = 8;
    constexpr int kEach = 50;
    std::atomic<int> failures{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < kClients; ++t) {
        threads.emplace_back([&, t] {
            Client c(view);
            for (int i = 0; i < kEach; ++i) {
                const ProduceResult r =
                    c.Produce("orders", t % 4, {rec("", std::to_string(i))});
                if (r.error != ErrorCode::kNone) ++failures;
            }
        });
    }
    for (std::thread& th : threads) th.join();
    CHECK_EQ(failures.load(), 0);

    // Every record landed exactly once, with no gaps in any partition.
    int64_t total = 0;
    for (int32_t p = 0; p < 4; ++p) {
        total += b.broker().FindPartition("orders", p)->log_end_offset();
    }
    CHECK_EQ(total, int64_t{kClients * kEach});
}

}  // namespace
}  // namespace tributary

int main() {
    // Keep test output readable: broker logs go nowhere.
    tributary::InitLogging("test", "/dev/null");

    tributary::test_fnv1a_known_values();
    tributary::test_replica_assignment();
    tributary::test_produce_then_fetch();
    tributary::test_same_key_same_partition();
    tributary::test_errors_reported();
    tributary::test_broker_rejects_bad_input();
    tributary::test_follower_replica_says_not_leader();
    tributary::test_fetch_waits_for_data();
    tributary::test_fetch_times_out_empty();
    tributary::test_data_survives_restart();
    tributary::test_stop_ends_idle_and_waiting_connections();
    tributary::test_many_clients_at_once();
    return tributary::ReportResults();
}
