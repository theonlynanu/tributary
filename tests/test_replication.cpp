// End-to-end replication tests: three real brokers in one process, talking
// over TCP on localhost, each with its own data directory. Stopping a
// broker here looks to the others exactly like a crash: its connections
// close and it stops fetching.
//
// Topic "orders" has 3 partitions on all 3 brokers. By the assignment
// rotation, partition 0 is led by broker 1, partition 1 by broker 2, and
// partition 2 by broker 3. Timeouts are short (lag 400 ms) to keep the
// tests quick.

#include <chrono>
#include <functional>
#include <memory>
#include <ostream>
#include <string>
#include <thread>
#include <vector>

#include "broker/broker.h"
#include "client/client.h"
#include "common/log.h"
#include "net/listener.h"
#include "storage/file_io.h"
#include "test.h"
#include "test_util.h"

namespace tributary {

std::ostream& operator<<(std::ostream& os, ErrorCode e) {
    return os << ErrorName(e);
}

namespace {

using std::chrono::milliseconds;
using Clock = std::chrono::steady_clock;

const milliseconds kLag(400);

// Ports nobody is using right now: bind port 0, note what the kernel
// chose, and let go. (Another program could grab one before a broker
// binds it, but on a test machine that's vanishingly unlikely.)
std::vector<uint16_t> free_ports(int n) {
    std::vector<std::unique_ptr<Listener>> held;
    std::vector<uint16_t> ports;
    for (int i = 0; i < n; ++i) {
        held.push_back(Listener::Listen(0));
        ports.push_back(held.back()->port());
    }
    return ports;
}

// Polls `cond` every 10 ms for up to `limit`.
bool wait_until(const std::function<bool()>& cond,
                milliseconds limit = milliseconds(5000)) {
    const Clock::time_point deadline = Clock::now() + limit;
    while (Clock::now() < deadline) {
        if (cond()) return true;
        std::this_thread::sleep_for(milliseconds(10));
    }
    return cond();
}

Record rec(const std::string& value) {
    Record r;
    r.value = value;
    return r;
}

// Three brokers sharing one config, each startable and stoppable.
class Cluster {
   public:
    Cluster() {
        const std::vector<uint16_t> ports = free_ports(3);
        config_.controller = {0, "127.0.0.1", 1};
        for (int i = 0; i < 3; ++i)
            config_.brokers.push_back({i + 1, "127.0.0.1", ports[i]});
        config_.data_dir = dir_.path();
        config_.topics = {{"orders", 3, 3}, {"solo", 1, 1}};
        for (int id = 1; id <= 3; ++id) StartBroker(id);
    }
    ~Cluster() {
        for (int id = 1; id <= 3; ++id) StopBroker(id);
    }

    void StartBroker(int id) {
        BrokerOptions o;
        o.min_insync_replicas = 2;
        o.replica_lag_max = kLag;
        o.hw_checkpoint_interval = milliseconds(100);
        o.fetcher.max_wait = milliseconds(100);
        o.fetcher.retry_backoff = milliseconds(50);
        o.fetcher.connect_timeout = milliseconds(500);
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

    Partition* P(int broker_id, int32_t partition,
                 const std::string& topic = "orders") {
        Broker* b = slots_[broker_id - 1].broker.get();
        return b ? b->FindPartition(topic, partition) : nullptr;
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
    Slot slots_[3];
};

// ---------------------------------------------------------------------------

void test_acks_all_reaches_every_replica() {
    Cluster c;
    Client client(c.config());

    for (int32_t p = 0; p < 3; ++p) {
        const int leader = p + 1;
        CHECK(c.P(leader, p)->is_leader());
        const ProduceResult r =
            client.Produce("orders", p, {rec("a"), rec("b"), rec("c")});
        CHECK_EQ(r.error, ErrorCode::kNone);
        CHECK_EQ(r.base_offset, int64_t{0});

        // An acks=all reply means the HW has passed the batch, which means
        // every in-sync replica has it, already.
        CHECK_EQ(c.P(leader, p)->high_watermark(), int64_t{3});
        for (int id = 1; id <= 3; ++id)
            CHECK_EQ(c.P(id, p)->log_end_offset(), int64_t{3});
        CHECK_EQ(c.P(leader, p)->isr_size(), size_t{3});

        // Followers hear about the new HW on their next fetch response.
        for (int id = 1; id <= 3; ++id) {
            CHECK(
                wait_until([&] { return c.P(id, p)->high_watermark() == 3; }));
        }

        // Byte-for-byte copies.
        std::vector<uint8_t> a, b;
        CHECK(ReadWholeFile(c.SegmentPath(leader, p), &a));
        for (int id = 1; id <= 3; ++id) {
            CHECK(ReadWholeFile(c.SegmentPath(id, p), &b));
            CHECK(a == b);
        }

        std::vector<Record> got;
        client.Fetch("orders", p, 0, &got, milliseconds(0));
        CHECK_EQ(got.size(), size_t{3});
    }
}

void test_single_replica_topic_accepts_acks_all() {
    // min_insync_replicas (2) is capped at the replication factor (1).
    Cluster c;
    Client client(c.config());
    CHECK_EQ(client.Produce("solo", 0, {rec("x")}).error, ErrorCode::kNone);
}

void test_dead_follower_leaves_isr_and_comes_back() {
    Cluster c;
    Client client(c.config());
    CHECK_EQ(client.Produce("orders", 0, {rec("1")}).error, ErrorCode::kNone);

    c.StopBroker(3);
    // acks=all still succeeds once broker 3 is dropped from the ISR, which
    // takes about one lag period: until then the HW waits for it.
    const Clock::time_point start = Clock::now();
    const ProduceResult r = client.Produce("orders", 0, {rec("2")});
    const auto took =
        std::chrono::duration_cast<milliseconds>(Clock::now() - start);
    CHECK_EQ(r.error, ErrorCode::kNone);
    CHECK(took >= kLag / 2);
    CHECK(c.P(1, 0)->isr() == std::vector<int32_t>({1, 2}));
    CHECK_EQ(c.P(1, 0)->high_watermark(), int64_t{2});

    // While it's down, writes go on with two replicas.
    for (int i = 0; i < 5; ++i)
        CHECK_EQ(client.Produce("orders", 0, {rec("x")}).error,
                 ErrorCode::kNone);
    CHECK_EQ(c.P(1, 0)->log_end_offset(), int64_t{7});

    // Back up: it catches up from the leader and rejoins the ISR.
    c.StartBroker(3);
    CHECK(wait_until([&] { return c.P(1, 0)->isr_size() == 3; }));
    CHECK_EQ(c.P(3, 0)->log_end_offset(), int64_t{7});
    std::vector<uint8_t> a, b;
    CHECK(ReadWholeFile(c.SegmentPath(1, 0), &a));
    CHECK(ReadWholeFile(c.SegmentPath(3, 0), &b));
    CHECK(a == b);
}

void test_too_few_replicas_refuses_acks_all() {
    Cluster c;
    Client client(c.config());
    CHECK_EQ(client.Produce("orders", 0, {rec("1")}).error, ErrorCode::kNone);

    c.StopBroker(2);
    c.StopBroker(3);
    CHECK(wait_until([&] { return c.P(1, 0)->isr_size() == 1; }));

    // acks=all is refused before anything is written...
    CHECK_EQ(client.Produce("orders", 0, {rec("no")}).error,
             ErrorCode::kNotEnoughReplicas);
    CHECK_EQ(c.P(1, 0)->log_end_offset(), int64_t{1});
    // ...but acks=1 only needs the leader.
    CHECK_EQ(client.Produce("orders", 0, {rec("yes")}, 1).error,
             ErrorCode::kNone);
    CHECK_EQ(c.P(1, 0)->log_end_offset(), int64_t{2});
    // Alone in the ISR, the leader's HW follows its log.
    CHECK_EQ(c.P(1, 0)->high_watermark(), int64_t{2});

    c.StartBroker(2);
    CHECK(wait_until([&] { return c.P(1, 0)->isr_size() == 2; }));
    CHECK_EQ(client.Produce("orders", 0, {rec("again")}).error,
             ErrorCode::kNone);
}

void test_acks_all_times_out_while_follower_still_in_isr() {
    Cluster c;
    Client fast(c.config(), milliseconds(100));  // the produce timeout too
    CHECK_EQ(fast.Produce("orders", 0, {rec("1")}).error, ErrorCode::kNone);

    // Broker 3 dies but stays in the ISR for up to 400 ms, so the HW can't
    // pass a new batch within the 100 ms timeout.
    c.StopBroker(3);
    const ProduceResult r = fast.Produce("orders", 0, {rec("2")});
    CHECK_EQ(r.error, ErrorCode::kRequestTimedOut);

    // The batch was written, though, and is committed once broker 3 is
    // dropped: a timeout means "unknown", not "failed".
    CHECK_EQ(c.P(1, 0)->log_end_offset(), int64_t{2});
    CHECK(wait_until([&] { return c.P(1, 0)->high_watermark() == 2; }));
}

void test_follower_partitions_refuse_clients() {
    Cluster c;
    Client client(c.config());
    CHECK_EQ(client.Produce("orders", 0, {rec("1")}).error, ErrorCode::kNone);
    CHECK(!c.P(2, 0)->is_leader());
    std::vector<uint8_t> b = EncodeBatch({rec("x")});
    CHECK_EQ(c.P(2, 0)->Append(&b).error, ErrorCode::kNotLeader);
    CHECK_EQ(c.P(2, 0)->Read(0, 1024).error, ErrorCode::kNotLeader);
}

void test_high_watermarks_survive_restart() {
    Cluster c;
    Client client(c.config());
    for (int i = 0; i < 4; ++i)
        CHECK_EQ(client.Produce("orders", 1, {rec("x")}).error,
                 ErrorCode::kNone);
    CHECK(wait_until([&] { return c.P(3, 1)->high_watermark() == 4; }));

    c.StopBroker(3);  // a follower of partition 1 (led by broker 2)
    c.StartBroker(3);
    CHECK_EQ(c.P(3, 1)->high_watermark(), int64_t{4});
    CHECK_EQ(c.P(3, 1)->log_end_offset(), int64_t{4});
    CHECK_EQ(c.P(3, 1)->open_info().truncated_to_hw_records, int64_t{0});
}

void test_stop_is_prompt_with_fetchers_running() {
    auto c = std::make_unique<Cluster>();
    const Clock::time_point start = Clock::now();
    c.reset();
    const auto took =
        std::chrono::duration_cast<milliseconds>(Clock::now() - start);
    CHECK(took < milliseconds(2000));
}

}  // namespace
}  // namespace tributary

int main() {
    tributary::InitLogging("test", "/dev/null");
    tributary::test_acks_all_reaches_every_replica();
    tributary::test_single_replica_topic_accepts_acks_all();
    tributary::test_dead_follower_leaves_isr_and_comes_back();
    tributary::test_too_few_replicas_refuses_acks_all();
    tributary::test_acks_all_times_out_while_follower_still_in_isr();
    tributary::test_follower_partitions_refuse_clients();
    tributary::test_high_watermarks_survive_restart();
    tributary::test_stop_is_prompt_with_fetchers_running();
    return tributary::ReportResults();
}
