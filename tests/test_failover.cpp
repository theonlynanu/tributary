// Failover tests (milestone 3): a controller and three brokers in one
// process (tests/cluster_util.h). Leaders are killed under load, come back,
// and get cut off from the controller; afterwards every acknowledged record
// must still be there (checked with src/verify, as the checker app does).
//
// "orders" partition 0's preferred leader is broker 1, with replicas
// [1, 2, 3]: when broker 1 dies, broker 2 should take over.

#include <atomic>
#include <chrono>
#include <ostream>
#include <string>
#include <thread>
#include <vector>

#include "client/client.h"
#include "cluster_util.h"
#include "common/log.h"
#include "net/connect.h"
#include "protocol/rpc.h"
#include "storage/file_io.h"
#include "test.h"
#include "test_util.h"
#include "verify/verify.h"

namespace tributary {

std::ostream& operator<<(std::ostream& os, ErrorCode e) {
    return os << ErrorName(e);
}

namespace {

using std::chrono::milliseconds;
using Clock = std::chrono::steady_clock;
using V = std::vector<int32_t>;

int64_t ms_since(Clock::time_point t) {
    return std::chrono::duration_cast<milliseconds>(Clock::now() - t).count();
}

// Reads every committed record of "orders" and holds it against `acks`.
VerifyReport verify(TestCluster& c, const std::vector<AckedBatch>& acks) {
    Verifier v;
    for (const AckedBatch& a : acks) v.AddAck(a);
    Client reader(c.config());
    for (int32_t p = 0; p < 3; ++p) {
        int64_t offset = 0;
        while (true) {
            std::vector<Record> records;
            const FetchResult r =
                reader.Fetch("orders", p, offset, &records, milliseconds(0));
            if (r.error != ErrorCode::kNone) break;
            for (const Record& rec : records) {
                v.AddRecord(p, rec.offset, rec.value);
                offset = rec.offset + 1;
            }
            if (records.empty() || offset >= r.high_watermark) break;
        }
    }
    return v.Finish();
}

// Producers sending acks=all batches round-robin over the three partitions
// until stopped, recording what was acknowledged.
class Load {
   public:
    Load(const ClusterConfig& config, int threads) {
        for (int t = 0; t < threads; ++t) {
            threads_.emplace_back([this, config, t] {
                Client client(config);
                const std::string producer = "p" + std::to_string(t);
                int64_t seq = 0;
                int32_t partition = t % 3;
                while (!stop_) {
                    std::vector<Record> records;
                    for (int i = 0; i < 5; ++i)
                        records.push_back(
                            Rec(MakeValue(producer, seq + i, 20)));
                    const ProduceResult r =
                        client.Produce("orders", partition, records);
                    std::lock_guard<std::mutex> lock(mu_);
                    if (r.error == ErrorCode::kNone) {
                        acks_.push_back(
                            {partition, r.base_offset, 5, producer, seq});
                    } else {
                        ++failures_;
                    }
                    seq += 5;
                    partition = (partition + 1) % 3;
                }
            });
        }
    }
    std::vector<AckedBatch> Stop() {
        stop_ = true;
        for (std::thread& t : threads_) t.join();
        return acks_;
    }
    size_t acked() {
        std::lock_guard<std::mutex> lock(mu_);
        return acks_.size();
    }
    int failures() {
        std::lock_guard<std::mutex> lock(mu_);
        return failures_;
    }

   private:
    std::atomic<bool> stop_{false};
    std::vector<std::thread> threads_;
    std::mutex mu_;
    std::vector<AckedBatch> acks_;
    int failures_ = 0;
};

// ---------------------------------------------------------------------------

void test_leader_death_elects_a_follower() {
    TestCluster c;
    Client client(c.config());
    CHECK_EQ(client.Produce("orders", 0, {Rec("before")}).error,
             ErrorCode::kNone);
    CHECK_EQ(c.LeaderOf(0), 1);

    const Clock::time_point killed = Clock::now();
    c.StopBroker(1);
    CHECK(WaitUntil([&] { return c.LeaderOf(0) == 2; }));
    const int64_t elected_ms = ms_since(killed);
    CHECK(WaitUntil([&] { return c.P(2, 0)->is_leader(); }));
    CHECK_EQ(c.P(2, 0)->leader_epoch(), 1);
    CHECK(c.P(3, 0)->role() == Partition::Role::kFollower);
    CHECK(WaitUntil([&] { return c.P(3, 0)->leader_id() == 2; }));
    std::cout << "  leader elected " << elected_ms << " ms after the kill\n";
    CHECK(elected_ms >= kTestSession.count() / 2);
    CHECK(elected_ms < kTestSession.count() + 1000);

    // The same client carries on: its metadata refresh finds broker 2.
    CHECK_EQ(client.Produce("orders", 0, {Rec("after")}).error,
             ErrorCode::kNone);
    std::vector<Record> got;
    client.Fetch("orders", 0, 0, &got, milliseconds(0));
    CHECK_EQ(got.size(), size_t{2});
    if (got.size() == 2) {
        CHECK_EQ(got[0].value, std::string("before"));
        CHECK_EQ(got[1].value, std::string("after"));
    }
}

void test_old_leader_returns_as_follower() {
    TestCluster c;
    Client client(c.config());
    for (int i = 0; i < 5; ++i)
        CHECK_EQ(client.Produce("orders", 0, {Rec("a")}).error,
                 ErrorCode::kNone);
    c.StopBroker(1);
    CHECK(WaitUntil([&] { return c.P(2, 0)->is_leader(); }));
    for (int i = 0; i < 5; ++i)
        CHECK_EQ(client.Produce("orders", 0, {Rec("b")}).error,
                 ErrorCode::kNone);

    c.StartBroker(1);
    // It follows broker 2 now, catches up, and is let back into the ISR.
    CHECK(WaitUntil(
        [&] { return c.P(1, 0)->role() == Partition::Role::kFollower; }));
    CHECK_EQ(c.P(1, 0)->leader_id(), 2);
    CHECK(WaitUntil([&] { return c.P(2, 0)->isr() == V({1, 2, 3}); }));
    CHECK_EQ(c.P(1, 0)->log_end_offset(), int64_t{10});
    std::vector<uint8_t> a, b;
    CHECK(ReadWholeFile(c.SegmentPath(1, 0), &a));
    CHECK(ReadWholeFile(c.SegmentPath(2, 0), &b));
    CHECK(a == b);
    // Leadership doesn't move back on its own (no preferred-leader election).
    CHECK_EQ(c.LeaderOf(0), 2);
}

void test_no_acknowledged_write_lost_across_failovers() {
    TestCluster c;
    Load load(c.config(), 4);
    CHECK(WaitUntil([&] { return load.acked() > 50; }));

    // Kill each partition's leader in turn, bringing each back.
    for (int round = 0; round < 2; ++round) {
        const int32_t victim = c.LeaderOf(round % 3);
        const size_t before = load.acked();
        c.StopBroker(victim);
        CHECK(WaitUntil([&] {
            return c.LeaderOf(round % 3) != victim &&
                   c.LeaderOf(round % 3) != -1;
        }));
        CHECK(WaitUntil(
            [&] { return load.acked() > before + 50; }));  // writes resume
        c.StartBroker(victim);
        CHECK(WaitUntil([&] { return load.acked() > before + 150; }));
    }
    const std::vector<AckedBatch> acks = load.Stop();
    // Let followers catch up so the HWs cover everything.
    CHECK(WaitUntil([&] {
        for (int32_t p = 0; p < 3; ++p) {
            Partition* leader = c.P(c.LeaderOf(p), p);
            if (!leader || leader->isr_size() != 3) return false;
        }
        return true;
    }));

    const VerifyReport r = verify(c, acks);
    std::cout << "  " << acks.size() << " batches acknowledged, "
              << load.failures() << " failed; read " << r.records_read
              << ", lost " << r.lost << ", duplicates " << r.duplicates
              << ", unacknowledged " << r.unacknowledged << "\n";
    for (const std::string& e : r.examples) std::cout << "    " << e << "\n";
    CHECK(r.ok());
    CHECK_EQ(r.lost, int64_t{0});
    CHECK_EQ(r.acked, static_cast<int64_t>(acks.size()) * 5);
}

void test_cut_off_leader_cannot_commit() {
    // Broker 1 leads partition 0, then loses contact with the controller
    // while still running. The controller gives the partition to broker 2,
    // and brokers 2 and 3 follow the new table. Broker 1 still thinks it
    // leads: a write sent to it directly must not be acknowledged with
    // acks=all, because its followers have left and it can't shrink its
    // ISR without the controller.
    TestCluster c;
    Client client(c.config());
    CHECK_EQ(client.Produce("orders", 0, {Rec("committed")}).error,
             ErrorCode::kNone);

    c.B(1)->PauseControllerLinkForTest(true);
    CHECK(WaitUntil(
        [&] { return c.LeaderOf(0) == 2 && c.P(2, 0)->is_leader(); }));
    // It hasn't heard, but it knows it has been out of touch too long.

    Socket s =
        ConnectTo("127.0.0.1", c.config().brokers[0].port, milliseconds(2000));
    ProduceRequest req;
    req.timeout_ms =
        1500;  // longer than the lag limit: it would shrink, if it could
    req.entries.push_back({"orders", 0, EncodeBatch({Rec("zombie-all")})});
    ProduceResponse resp;
    CHECK(Call(s, 1, req, &resp) == CallStatus::kOk);
    if (resp.results.size() == 1)
        CHECK(resp.results[0].error != ErrorCode::kNone);
    CHECK_EQ(c.P(1, 0)->high_watermark(), int64_t{1});  // nothing new committed

    // By now (a session timeout without the controller) it has fenced
    // itself: even acks=1, which needs only the leader, is refused. Had the
    // write come a moment earlier, it would have been accepted, and lost
    // below: the window in which acks=1 can lose data.
    req.acks = 1;
    req.entries[0].batch = EncodeBatch({Rec("zombie-one")});
    CHECK(Call(s, 2, req, &resp) == CallStatus::kOk);
    if (resp.results.size() == 1)
        CHECK_EQ(resp.results[0].error, ErrorCode::kNotLeader);
    CHECK(!c.P(1, 0)->is_leader());

    // Meanwhile the real leader takes writes.
    CHECK_EQ(client.Produce("orders", 0, {Rec("new-leader")}).error,
             ErrorCode::kNone);

    // Reconnected: broker 1 registers again, follows broker 2, and its
    // divergent record (the zombie write) is gone.
    c.B(1)->PauseControllerLinkForTest(false);
    CHECK(WaitUntil(
        [&] { return c.P(1, 0)->role() == Partition::Role::kFollower; }));
    CHECK(WaitUntil([&] { return c.P(2, 0)->isr_size() == 3; }));
    std::vector<uint8_t> a, b;
    CHECK(ReadWholeFile(c.SegmentPath(1, 0), &a));
    CHECK(ReadWholeFile(c.SegmentPath(2, 0), &b));
    CHECK(a == b);

    std::vector<Record> got;
    client.Fetch("orders", 0, 0, &got, milliseconds(0));
    std::vector<std::string> values;
    for (const Record& r : got) values.push_back(r.value);
    CHECK(values == std::vector<std::string>({"committed", "new-leader"}));
}

void test_controller_restart_changes_nothing() {
    TestCluster c;
    Client client(c.config());
    CHECK_EQ(client.Produce("orders", 1, {Rec("x")}).error, ErrorCode::kNone);
    const int32_t epoch = c.P(2, 1)->leader_epoch();

    c.StopController();
    // Brokers carry on without it: writes still commit (no ISR change needed).
    CHECK_EQ(client.Produce("orders", 1, {Rec("y")}).error, ErrorCode::kNone);
    c.StartController();
    std::this_thread::sleep_for(kTestSession +
                                milliseconds(300));  // past the grace period

    CHECK_EQ(c.LeaderOf(1), 2);
    CHECK_EQ(c.P(2, 1)->leader_epoch(), epoch);  // no failover happened
    CHECK_EQ(client.Produce("orders", 1, {Rec("z")}).error, ErrorCode::kNone);
}

void test_long_controller_outage_recovers() {
    // The controller is gone for longer than the session timeout: every
    // broker fences itself (writes stop), and when it returns with nothing
    // changed they take their partitions back, in the same epochs.
    TestCluster c;
    Client client(c.config());
    CHECK_EQ(client.Produce("orders", 0, {Rec("before")}).error,
             ErrorCode::kNone);
    c.StopController();
    CHECK(WaitUntil([&] { return !c.P(1, 0)->is_leader(); }, kTestSession * 3));
    c.StartController();
    CHECK(WaitUntil([&] { return c.P(1, 0)->is_leader(); }));
    CHECK_EQ(c.P(1, 0)->leader_epoch(), 0);
    CHECK_EQ(client.Produce("orders", 0, {Rec("after")}).error,
             ErrorCode::kNone);
    std::vector<Record> got;
    client.Fetch("orders", 0, 0, &got, milliseconds(0));
    CHECK_EQ(got.size(), size_t{2});
}

void test_config_mismatch_stops_the_broker() {
    TestCluster c;
    ClusterConfig other = c.config();
    other.topics.push_back({"extra", 1, 1});
    BrokerOptions o;
    o.listen_port = 0;
    o.heartbeat_interval = milliseconds(50);
    Broker stranger(other, 3, o);
    std::string error;
    CHECK(stranger.Start(&error));
    std::thread run([&] { stranger.Run(); });  // returns when it stops itself
    run.join();
    CHECK(stranger.fatal_error().find("CONFIG_MISMATCH") != std::string::npos);
}

}  // namespace
}  // namespace tributary

int main() {
    tributary::InitLogging("test", "/dev/null");
    tributary::test_leader_death_elects_a_follower();
    tributary::test_old_leader_returns_as_follower();
    tributary::test_no_acknowledged_write_lost_across_failovers();
    tributary::test_cut_off_leader_cannot_commit();
    tributary::test_controller_restart_changes_nothing();
    tributary::test_long_controller_outage_recovers();
    tributary::test_config_mismatch_stops_the_broker();
    return tributary::ReportResults();
}
