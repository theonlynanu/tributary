// Tests of the controller's rules (src/controller/cluster_state.h): liveness,
// leader election, ISR changes, fencing, and the state file.
//
// Topic "t" has 3 partitions on brokers 1-3. By the assignment rotation,
// t-0's replicas are [1,2,3], t-1's [2,3,1] and t-2's [3,1,2]; the first is
// the preferred leader.

#include <chrono>
#include <ostream>
#include <string>
#include <vector>

#include "controller/cluster_state.h"
#include "test.h"

namespace tributary {

std::ostream& operator<<(std::ostream& os, ErrorCode e) {
    return os << ErrorName(e);
}

namespace {

using std::chrono::milliseconds;
using Clock = ClusterState::Clock;
using V = std::vector<int32_t>;

const milliseconds kSession(3000);

ClusterConfig config() {
    ClusterConfig c;
    c.controller = {0, "c", 41100};
    for (int i = 1; i <= 3; ++i)
        c.brokers.push_back(
            {i, "h" + std::to_string(i), static_cast<uint16_t>(41100 + i)});
    c.data_dir = "/tmp/unused";
    c.topics = {{"t", 3, 3}};
    return c;
}

// A cluster where all three brokers registered at t0.
struct Fixture {
    Clock::time_point t0 = Clock::now();
    ClusterState s{config(), t0};
    int64_t epoch[4] = {0, 0, 0, 0};
    std::vector<ClusterState::Change> changes;

    Fixture() {
        for (int id = 1; id <= 3; ++id)
            s.Register(id, t0, &epoch[id], &changes);
        changes.clear();
    }
    const LeaderAndIsr& P(int32_t p) const { return *s.Find("t", p); }
    void beat(int id, milliseconds at) { s.Heartbeat(id, epoch[id], t0 + at); }
    std::vector<int32_t> expire(milliseconds at) {
        return s.ExpireSessions(t0 + at, kSession, &changes);
    }
    AlterIsrRequest alter(int32_t broker, int32_t p, V isr) const {
        AlterIsrRequest r;
        r.broker_id = broker;
        r.broker_epoch = epoch[broker];
        r.topic = "t";
        r.partition = p;
        r.leader_epoch = P(p).leader_epoch;
        r.isr_version = P(p).isr_version;
        r.isr = isr;
        return r;
    }
};

void test_initial_table() {
    const Clock::time_point now = Clock::now();
    ClusterState s(config(), now);
    CHECK_EQ(s.Partitions().size(), size_t{3});
    CHECK_EQ(s.Find("t", 0)->leader_id, 1);
    CHECK_EQ(s.Find("t", 1)->leader_id, 2);
    CHECK(s.Find("t", 2)->replicas == V({3, 1, 2}));
    CHECK(s.Find("t", 2)->isr == V({3, 1, 2}));
    CHECK_EQ(s.Find("t", 0)->leader_epoch, 0);
    CHECK(s.Find("t", 9) == nullptr);
    // Everyone is presumed alive during the grace period.
    CHECK(s.LiveBrokers() == V({1, 2, 3}));
}

void test_register_and_heartbeat() {
    Fixture f;
    CHECK(f.epoch[1] < f.epoch[2] &&
          f.epoch[2] < f.epoch[3]);  // unique, increasing
    CHECK_EQ(f.s.Heartbeat(1, f.epoch[1], f.t0), ErrorCode::kNone);
    CHECK_EQ(f.s.Heartbeat(1, f.epoch[2], f.t0),
             ErrorCode::kUnknownBroker);  // wrong epoch
    CHECK_EQ(f.s.Heartbeat(7, 1, f.t0), ErrorCode::kUnknownBroker);
    int64_t e = 0;
    CHECK_EQ(f.s.Register(7, f.t0, &e, &f.changes), ErrorCode::kUnknownBroker);

    // Unregistered brokers can't heartbeat, even in their grace period.
    ClusterState fresh(config(), f.t0);
    CHECK_EQ(fresh.Heartbeat(1, 0, f.t0), ErrorCode::kUnknownBroker);
}

void test_leader_dies_next_isr_member_takes_over() {
    Fixture f;
    const int64_t v = f.s.version();
    f.beat(2, milliseconds(2000));
    f.beat(3, milliseconds(2000));
    CHECK(f.expire(milliseconds(2500)).empty());
    CHECK(f.expire(milliseconds(3500)) == V({1}));  // 1 last heard at t0

    // t-0: [1,2,3] led by 1 -> 2 takes over; 1 leaves the ISR.
    CHECK_EQ(f.P(0).leader_id, 2);
    CHECK_EQ(f.P(0).leader_epoch, 1);
    CHECK(f.P(0).isr == V({2, 3}));
    CHECK_EQ(f.P(0).isr_version, 1);
    // t-1 ([2,3,1], led by 2): leader stays, epoch stays, 1 leaves the ISR.
    CHECK_EQ(f.P(1).leader_id, 2);
    CHECK_EQ(f.P(1).leader_epoch, 0);
    CHECK(f.P(1).isr == V({2, 3}));
    CHECK_EQ(f.P(1).isr_version, 1);

    CHECK_EQ(f.changes.size(), size_t{3});  // every partition changed
    if (!f.changes.empty()) {
        CHECK_EQ(f.changes[0].reason, std::string("broker_died"));
        CHECK_EQ(f.changes[0].broker, 1);
    }
    CHECK(f.s.version() > v);
    CHECK(f.s.LiveBrokers() == V({2, 3}));
    CHECK_EQ(f.s.Heartbeat(1, f.epoch[1], f.t0 + milliseconds(3600)),
             ErrorCode::kUnknownBroker);
}

void test_grace_period_for_unregistered_brokers() {
    const Clock::time_point t0 = Clock::now();
    ClusterState s(config(), t0);
    std::vector<ClusterState::Change> changes;
    int64_t e2 = 0;
    s.Register(2, t0 + milliseconds(1000), &e2, &changes);
    CHECK(
        s.ExpireSessions(t0 + milliseconds(2900), kSession, &changes).empty());
    // 1 and 3 never registered: their grace runs out at t0 + 3 s.
    CHECK(s.ExpireSessions(t0 + milliseconds(3100), kSession, &changes) ==
          V({1, 3}));
    CHECK(s.LiveBrokers() == V({2}));
    CHECK_EQ(s.Find("t", 0)->leader_id, 2);
    CHECK_EQ(s.Find("t", 2)->leader_id, 2);
    CHECK(s.Find("t", 2)->isr == V({2}));
}

void test_everyone_dies_at_once() {
    // A controller started with no brokers running: every grace period runs
    // out in the same check. Nobody is handled "first": the ISRs stay whole
    // and every partition waits, offline, for any of its replicas.
    const Clock::time_point t0 = Clock::now();
    ClusterState s(config(), t0);
    std::vector<ClusterState::Change> changes;
    CHECK(s.ExpireSessions(t0 + milliseconds(3100), kSession, &changes) ==
          V({1, 2, 3}));
    for (int32_t p = 0; p < 3; ++p) {
        CHECK_EQ(s.Find("t", p)->leader_id, -1);
        CHECK(s.Find("t", p)->isr == s.Find("t", p)->replicas);
        CHECK_EQ(s.Find("t", p)->leader_epoch, 1);
    }
    CHECK_EQ(changes.size(), size_t{3});
    if (!changes.empty())
        CHECK_EQ(changes[0].broker, -1);  // not one broker's doing

    // Any of them coming back leads every partition.
    int64_t e = 0;
    s.Register(2, t0 + milliseconds(4000), &e, &changes);
    for (int32_t p = 0; p < 3; ++p) CHECK_EQ(s.Find("t", p)->leader_id, 2);
}

void test_no_unclean_election() {
    Fixture f;
    std::vector<ClusterState::Change> ch;
    LeaderAndIsr out;
    // t-0's ISR shrinks to just its leader, broker 1.
    CHECK_EQ(f.s.AlterIsr(f.alter(1, 0, {1}), &out, &ch), ErrorCode::kNone);
    CHECK(f.P(0).isr == V({1}));

    // Broker 1 dies: nobody else in the ISR, so t-0 goes offline and 1
    // stays in its ISR.
    f.beat(2, milliseconds(3000));
    f.beat(3, milliseconds(3000));
    CHECK(f.expire(milliseconds(3500)) == V({1}));
    CHECK_EQ(f.P(0).leader_id, -1);
    CHECK(f.P(0).isr == V({1}));
    CHECK_EQ(f.P(0).leader_epoch, 1);  // the old leader is fenced all the same

    // Broker 2 re-registering doesn't bring it back: 2 may lack records.
    int64_t e = 0;
    f.s.Register(2, f.t0 + milliseconds(3600), &e, &ch);
    CHECK_EQ(f.P(0).leader_id, -1);

    // Broker 1 coming back does.
    f.changes.clear();
    f.s.Register(1, f.t0 + milliseconds(3700), &f.epoch[1], &f.changes);
    CHECK_EQ(f.P(0).leader_id, 1);
    CHECK_EQ(f.P(0).leader_epoch, 2);
    bool saw = false;
    for (const auto& c : f.changes)
        saw |= c.reason == "broker_registered" && c.after.partition == 0;
    CHECK(saw);
}

void test_reregistering_counts_as_a_restart() {
    // A broker that restarts faster than its session timeout registers
    // again while still "alive". Its previous life led t-0; that must move.
    Fixture f;
    const int64_t old_epoch = f.epoch[1];
    CHECK_EQ(f.s.Register(1, f.t0 + milliseconds(500), &f.epoch[1], &f.changes),
             ErrorCode::kNone);
    CHECK(f.epoch[1] > old_epoch);
    CHECK_EQ(f.P(0).leader_id, 2);
    CHECK_EQ(f.P(0).leader_epoch, 1);
    CHECK(f.P(0).isr == V({2, 3}));  // 1 must catch up and rejoin
    CHECK(f.s.IsLive(1));
}

void test_alter_isr_rules() {
    Fixture f;
    std::vector<ClusterState::Change> ch;
    LeaderAndIsr out;

    AlterIsrRequest r = f.alter(1, 0, {1, 2});
    r.broker_epoch = f.epoch[1] - 1;
    CHECK_EQ(f.s.AlterIsr(r, &out, &ch), ErrorCode::kUnknownBroker);
    CHECK_EQ(f.s.AlterIsr(f.alter(2, 0, {1, 2}), &out, &ch),
             ErrorCode::kNotLeader);
    r = f.alter(1, 0, {1, 2});
    r.leader_epoch = 5;
    CHECK_EQ(f.s.AlterIsr(r, &out, &ch), ErrorCode::kFencedEpoch);
    r = f.alter(1, 0, {1, 2});
    r.isr_version = 7;
    CHECK_EQ(f.s.AlterIsr(r, &out, &ch), ErrorCode::kFencedEpoch);
    CHECK_EQ(f.s.AlterIsr(f.alter(1, 0, {2, 3}), &out, &ch),
             ErrorCode::kInvalidRequest);  // no leader
    CHECK_EQ(f.s.AlterIsr(f.alter(1, 0, {1, 4}), &out, &ch),
             ErrorCode::kInvalidRequest);  // not a replica
    CHECK_EQ(f.s.AlterIsr(f.alter(1, 0, {1, 1}), &out, &ch),
             ErrorCode::kInvalidRequest);  // repeat
    AlterIsrRequest unknown = f.alter(1, 0, {1});
    unknown.partition = 9;
    CHECK_EQ(f.s.AlterIsr(unknown, &out, &ch),
             ErrorCode::kUnknownTopicOrPartition);
    CHECK(ch.empty());

    // A good shrink, in any order: stored in replica order, version bumped.
    const int64_t v = f.s.version();
    CHECK_EQ(f.s.AlterIsr(f.alter(1, 0, {3, 1}), &out, &ch), ErrorCode::kNone);
    CHECK(out.isr == V({1, 3}));
    CHECK_EQ(out.isr_version, 1);
    CHECK(f.P(0).isr == V({1, 3}));
    CHECK(f.s.version() > v);
    CHECK_EQ(ch.size(), size_t{1});

    // The same ISR again changes nothing.
    ch.clear();
    CHECK_EQ(f.s.AlterIsr(f.alter(1, 0, {1, 3}), &out, &ch), ErrorCode::kNone);
    CHECK(ch.empty());
    CHECK_EQ(f.P(0).isr_version, 1);

    // A request built on the old ISR version is fenced.
    AlterIsrRequest stale = f.alter(1, 0, {1, 2, 3});
    stale.isr_version = 0;
    CHECK_EQ(f.s.AlterIsr(stale, &out, &ch), ErrorCode::kFencedEpoch);
    CHECK_EQ(out.isr_version, 1);  // the current row comes back with the error

    // Expanding to a dead broker is refused; to a live one, allowed.
    f.beat(1, milliseconds(3000));
    f.beat(3, milliseconds(3000));
    f.expire(milliseconds(3500));  // broker 2 dies
    CHECK_EQ(f.s.AlterIsr(f.alter(1, 0, {1, 2, 3}), &out, &ch),
             ErrorCode::kInvalidRequest);
    int64_t e2 = 0;
    f.s.Register(2, f.t0 + milliseconds(3600), &e2, &ch);
    CHECK_EQ(f.s.AlterIsr(f.alter(1, 0, {1, 2, 3}), &out, &ch),
             ErrorCode::kNone);
}

void test_deposed_leader_cannot_change_isr() {
    // The fencing that matters: broker 1 led t-0, lost its session (it may
    // still be running and think it leads), and 2 took over. 1's attempt to
    // shrink the ISR to itself, so it could commit alone, must fail.
    Fixture f;
    const AlterIsrRequest from_old_leader = f.alter(1, 0, {1});
    f.beat(2, milliseconds(3000));
    f.beat(3, milliseconds(3000));
    f.expire(milliseconds(3500));
    LeaderAndIsr out;
    std::vector<ClusterState::Change> ch;
    CHECK_EQ(f.s.AlterIsr(from_old_leader, &out, &ch),
             ErrorCode::kUnknownBroker);

    // Even after it registers again, its old epoch is no good.
    AlterIsrRequest retry = from_old_leader;
    f.s.Register(1, f.t0 + milliseconds(3600), &retry.broker_epoch, &ch);
    CHECK_EQ(f.s.AlterIsr(retry, &out, &ch), ErrorCode::kNotLeader);
    CHECK_EQ(f.P(0).leader_id, 2);
}

void test_state_file_round_trip() {
    Fixture f;
    f.beat(2, milliseconds(3000));
    f.beat(3, milliseconds(3000));
    f.expire(milliseconds(3500));
    const std::string text = f.s.Serialize();
    CHECK_EQ(text.substr(0, 28), std::string("tributary-controller-state 1"));

    ClusterState restored(config(), Clock::now());
    std::string error;
    CHECK(restored.Restore(text, &error));
    for (int32_t p = 0; p < 3; ++p) {
        CHECK_EQ(restored.Find("t", p)->leader_id, f.P(p).leader_id);
        CHECK_EQ(restored.Find("t", p)->leader_epoch, f.P(p).leader_epoch);
        CHECK_EQ(restored.Find("t", p)->isr_version, f.P(p).isr_version);
        CHECK(restored.Find("t", p)->isr == f.P(p).isr);
    }
    CHECK(restored.version() > f.s.version());  // keeps increasing
    // Liveness isn't restored: everyone is in their grace period again.
    CHECK(restored.LiveBrokers() == V({1, 2, 3}));
}

void test_live_brokers_survive_controller_restart() {
    // Brokers 1-3 registered; the controller restarts. Brokers 1 and 2
    // heartbeat with the epochs they had: accepted, nothing changes. Broker
    // 3 restarted meanwhile and registers again: treated as a restart, so
    // its old leadership (t-2) moves on.
    Fixture f;
    const std::string text = f.s.Serialize();
    CHECK(text.find("broker 1 " + std::to_string(f.epoch[1])) !=
          std::string::npos);

    const Clock::time_point t1 = f.t0 + milliseconds(100);
    ClusterState restored(config(), t1);
    std::string error;
    CHECK(restored.Restore(text, &error));
    const int64_t v = restored.version();
    CHECK_EQ(restored.Heartbeat(1, f.epoch[1], t1), ErrorCode::kNone);
    CHECK_EQ(restored.Heartbeat(2, f.epoch[2], t1), ErrorCode::kNone);
    CHECK_EQ(restored.Heartbeat(2, f.epoch[1], t1),
             ErrorCode::kUnknownBroker);  // not its epoch
    CHECK_EQ(restored.version(), v);      // nothing changed
    CHECK_EQ(restored.Find("t", 0)->leader_id, 1);

    std::vector<ClusterState::Change> ch;
    int64_t e3 = 0;
    CHECK_EQ(restored.Register(3, t1, &e3, &ch), ErrorCode::kNone);
    CHECK_EQ(restored.Find("t", 2)->leader_id, 1);  // [3,1,2]: 1 takes over
    CHECK_EQ(restored.Find("t", 2)->leader_epoch, 1);
    CHECK_EQ(restored.Heartbeat(3, f.epoch[3], t1),
             ErrorCode::kUnknownBroker);  // old life

    // A restored broker that never comes back still expires.
    ClusterState again(config(), t1);
    CHECK(again.Restore(text, &error));
    std::vector<int32_t> dead =
        again.ExpireSessions(t1 + milliseconds(3100), kSession, &ch);
    CHECK(dead == V({1, 2, 3}));
}

void test_state_file_rejects_bad_text() {
    ClusterState s(config(), Clock::now());
    const int64_t v = s.version();
    std::string error;
    CHECK(!s.Restore("", &error));
    CHECK(!s.Restore("something else\nversion 3\n", &error));
    CHECK(!s.Restore("tributary-controller-state 1\n", &error));  // no version
    CHECK(!s.Restore(
        "tributary-controller-state 1\nversion 3\npartition t 9 1 0 0 1\n",
        &error));
    CHECK(!s.Restore(
        "tributary-controller-state 1\nversion 3\npartition t 0 1 0 0 2,4\n",
        &error));
    CHECK(!s.Restore(
        "tributary-controller-state 1\nversion 3\npartition t 0 1 0 0 2,3\n",
        &error));
    CHECK(!s.Restore(
        "tributary-controller-state 1\nversion 3\npartition t 0 x 0 0 1\n",
        &error));
    CHECK(!s.Restore("tributary-controller-state 1\nversion 3\nbroker 9 4\n",
                     &error));
    CHECK(
        !s.Restore("tributary-controller-state 1\nversion 3\nbogus\n", &error));
    CHECK_EQ(error, std::string("line 3: unknown line"));
    // A failed restore changes nothing.
    CHECK_EQ(s.version(), v);
    CHECK_EQ(s.Find("t", 0)->leader_id, 1);
    // An offline partition is fine.
    CHECK(s.Restore(
        "tributary-controller-state 1\nversion 3\npartition t 0 -1 4 9 1\n",
        &error));
    CHECK_EQ(s.Find("t", 0)->leader_id, -1);
    CHECK_EQ(s.Find("t", 1)->leader_id, 2);  // not mentioned: initial row
}

}  // namespace
}  // namespace tributary

int main() {
    tributary::test_initial_table();
    tributary::test_register_and_heartbeat();
    tributary::test_leader_dies_next_isr_member_takes_over();
    tributary::test_grace_period_for_unregistered_brokers();
    tributary::test_everyone_dies_at_once();
    tributary::test_no_unclean_election();
    tributary::test_reregistering_counts_as_a_restart();
    tributary::test_alter_isr_rules();
    tributary::test_deposed_leader_cannot_change_isr();
    tributary::test_state_file_round_trip();
    tributary::test_live_brokers_survive_controller_restart();
    tributary::test_state_file_rejects_bad_text();
    return tributary::ReportResults();
}
