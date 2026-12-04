/**
 * Tributary status. Shows what the cluster looks like right now: which
 * brokers are up, and for every partition its leader, leader epoch,
 * replicas, in-sync replicas and high watermark.
 *
 * ./build/bin/status --config config/local.conf [--topic T] [--watch [SECONDS]]
 *
 * With --watch, redraws every SECONDS (default 1) until Ctrl-C, so a broker
 * being killed or restarted in another terminal can be followed live: it
 * disappears from the live set when the controller's session timeout
 * expires, its partitions get new leaders at a higher epoch, ISRs shrink,
 * and on restart the broker catches up and rejoins the ISRs.
 *
 * Where each column comes from:
 *   alive (controller)  brokers the controller has heard from within the
 *                       session timeout
 *   port open           whether this program could connect to the broker
 *   leader, epoch, ISR  the controller's table (Metadata)
 *   high watermark      asked of the partition's leader (a Fetch that reads
 *                       nothing): records below it are committed
 */

#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <ctime>
#include <map>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "common/args.h"
#include "common/config.h"
#include "net/connect.h"
#include "protocol/messages.h"
#include "protocol/rpc.h"

using namespace tributary;

namespace {

constexpr std::chrono::milliseconds kConnectTimeout(300);
constexpr std::chrono::milliseconds kReplyTimeout(1000);

struct PartitionView {
    PartitionMetadata meta;
    bool have_hw = false;
    int64_t high_watermark = 0;
    std::string hw_error;  // why there's no high watermark
};

std::string Join(const std::vector<int32_t>& ids) {
    if (ids.empty()) return "-";
    std::string s;
    for (size_t i = 0; i < ids.size(); ++i) {
        if (i) s += ",";
        s += std::to_string(ids[i]);
    }
    return s;
}

std::string Now() {
    char buf[32];
    const std::time_t t = std::time(nullptr);
    std::strftime(buf, sizeof buf, "%H:%M:%S", std::localtime(&t));
    return buf;
}

std::string WithCommas(int64_t n) {
    std::string digits = std::to_string(n < 0 ? -n : n);
    std::string out;
    for (size_t i = 0; i < digits.size(); ++i) {
        if (i && (digits.size() - i) % 3 == 0) out += ",";
        out += digits[i];
    }
    return n < 0 ? "-" + out : out;
}

/**
 * Prints one look at the cluster.
 *
 * Returns false if the controller couldn't be reached.
 */
bool Snapshot(const ClusterConfig& config, const std::string& config_path,
              const std::string& only_topic, const bool show_help) {
    int32_t correlation = 1;
    std::printf("Tributary status   %s   %s\n\n", config_path.c_str(),
                Now().c_str());

    // Get metadata with the ISR and live brokers.
    MetadataResponse meta;
    std::string why;
    bool have_meta = false;
    {
        Socket s = ConnectTo(config.controller.host, config.controller.port,
                             kConnectTimeout, &why);
        if (s.valid()) {
            s.SetRecvTimeout(kReplyTimeout);
            MetadataRequest req;
            if (!only_topic.empty()) req.topics = {only_topic};
            have_meta = Call(s, correlation++, req, &meta) == CallStatus::kOk;
            if (!have_meta) why = "no answer";
        }
    }
    std::printf("controller  %s:%u   %s\n\n", config.controller.host.c_str(),
                static_cast<unsigned>(config.controller.port),
                have_meta ? "up" : ("UNREACHABLE (" + why + ")").c_str());

    // Check each broker has port open, and that controller knows it is alive
    const std::set<int32_t> live(meta.live_brokers.begin(),
                                 meta.live_brokers.end());
    std::map<int32_t, Socket> sockets;
    std::printf("%-9s %-28s %-10s %s\n", "BROKER", "ADDRESS", "PORT",
                "CONTROLLER SAYS");
    for (const NodeAddress& b : config.brokers) {
        Socket s = ConnectTo(b.host, b.port, kConnectTimeout);
        const bool open = s.valid();
        if (open) {
            s.SetRecvTimeout(kReplyTimeout);
            sockets.emplace(b.id, std::move(s));
        }
        const std::string address = b.host + ":" + std::to_string(b.port);
        const char* verdict = !have_meta         ? "?"
                              : live.count(b.id) ? "alive"
                                                 : "DEAD";
        std::printf("broker %-2d %-28s %-10s %s\n", b.id, address.c_str(),
                    open ? "open" : "closed", verdict);
    }
    std::printf("\n");
    if (!have_meta) {
        std::printf("(no partition table without the controller)\n");
        return false;
    }

    // Get high watermarks (one Fetch per leader, no actual read) for every
    // partition it leads.
    std::map<std::pair<std::string, int32_t>, PartitionView> views;
    std::map<int32_t, std::vector<std::pair<std::string, int32_t>>> by_leader;
    for (const TopicMetadata& t : meta.topics) {
        for (const PartitionMetadata& p : t.partitions) {
            PartitionView& v = views[{t.name, p.partition}];
            v.meta = p;
            if (p.leader_id >= 0)
                by_leader[p.leader_id].push_back({t.name, p.partition});
        }
    }
    for (const auto& entry : by_leader) {
        const auto sock = sockets.find(entry.first);
        if (sock == sockets.end()) {
            for (const auto& key : entry.second)
                views[key].hw_error = "leader unreachable";
            continue;
        }
        FetchRequest req;
        req.max_wait_ms = 0;
        req.min_bytes = 0;
        for (const auto& key : entry.second)
            req.entries.push_back({key.first, key.second, 0, -1, 1});
        FetchResponse resp;
        if (Call(sock->second, correlation++, req, &resp) != CallStatus::kOk ||
            resp.results.size() != entry.second.size()) {
            for (const auto& key : entry.second)
                views[key].hw_error = "no answer";
            continue;
        }
        for (size_t i = 0; i < entry.second.size(); ++i) {
            PartitionView& v = views[entry.second[i]];
            const FetchResult& r = resp.results[i];
            if (r.error == ErrorCode::kNone ||
                r.error == ErrorCode::kOffsetOutOfRange) {
                v.have_hw = true;
                v.high_watermark = r.high_watermark;
            } else {
                v.hw_error = ErrorName(
                    r.error);  // e.g. NOT_LEADER while a change propagates
            }
        }
    }

    // 4. The table.
    for (const TopicMetadata& t : meta.topics) {
        if (t.error != ErrorCode::kNone) {
            std::printf("topic %s: %s\n\n", t.name.c_str(), ErrorName(t.error));
            continue;
        }
        int64_t total = 0;
        std::printf("topic %s\n", t.name.c_str());
        std::printf("  %-12s %-7s %-6s %-10s %-10s %-15s %s\n", "PARTITION",
                    "LEADER", "EPOCH", "REPLICAS", "ISR", "HIGH WATERMARK",
                    "NOTE");
        for (const PartitionMetadata& p : t.partitions) {
            const PartitionView& v = views[{t.name, p.partition}];
            std::string note;
            if (p.leader_id < 0) {
                note = "OFFLINE: no in-sync replica alive";
            } else {
                std::vector<int32_t> missing;
                for (int32_t r : p.replicas) {
                    if (std::find(p.isr.begin(), p.isr.end(), r) == p.isr.end())
                        missing.push_back(r);
                }
                if (!missing.empty())
                    note =
                        "under-replicated: " + Join(missing) + " not in sync";
                if (!v.have_hw && !v.hw_error.empty()) {
                    note += (note.empty() ? "" : "; ") + v.hw_error;
                }
            }
            if (v.have_hw) total += v.high_watermark;
            const std::string name = t.name + "-" + std::to_string(p.partition);
            const std::string leader =
                p.leader_id < 0 ? "none" : std::to_string(p.leader_id);
            const std::string hw =
                v.have_hw ? WithCommas(v.high_watermark) : "-";
            std::printf("  %-12s %-7s %-6d %-10s %-10s %-15s %s\n",
                        name.c_str(), leader.c_str(), p.leader_epoch,
                        Join(p.replicas).c_str(), Join(p.isr).c_str(),
                        hw.c_str(), note.c_str());
        }
        std::printf("  committed records in %s: %s\n\n", t.name.c_str(),
                    WithCommas(total).c_str());
    }
    if (show_help) {
        std::printf(
            "EPOCH goes up at every leader change. ISR: replicas with every "
            "committed record; a\n"
            "partition's leader is always one of them. HIGH WATERMARK: records "
            "below it are\n"
            "committed (on every in-sync replica) and visible to consumers.\n");
    }
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    const Args args(argc, argv);
    if (!args.Has("--config") || !args.unexpected().empty()) {
        std::fprintf(
            stderr,
            "usage: status --config FILE [--topic T] [--watch [SECONDS]]\n");
        return 2;
    }
    ClusterConfig config;
    std::string error;
    if (!LoadClusterConfig(args.Get("--config"), &config, &error)) {
        std::fprintf(stderr, "status: %s\n", error.c_str());
        return 1;
    }
    const std::string topic = args.Get("--topic");

    if (!args.Has("--watch")) {
        return Snapshot(config, args.Get("--config"), topic,
                        args.Has("--show-help"))
                   ? 0
                   : 1;
    }
    int64_t seconds = 1;
    if (!args.Get("--watch").empty() &&
        (!args.GetInt("--watch", 1, &seconds) || seconds < 1)) {
        std::fprintf(stderr,
                     "status: --watch takes a whole number of seconds\n");
        return 2;
    }
    const bool tty = ::isatty(STDOUT_FILENO);
    while (true) {
        if (tty) std::printf("\x1b[H\x1b[2J");  // clear the screen
        Snapshot(config, args.Get("--config"), topic, args.Has("--show-help"));
        std::printf("\n(refreshing every %llds; Ctrl-C to stop)\n",
                    static_cast<long long>(seconds));
        std::fflush(stdout);
        std::this_thread::sleep_for(std::chrono::seconds(seconds));
    }
}
