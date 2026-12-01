/**
 * Tributary Load Generator. Writes self-identifying records at a set rate, and
 * logs what brokers acknowledged.
 *
 *      ./build/bin/loadgen --config FILE --topic T [--threads 1] [--batch 1]
 *          [--rate 0] [--duration 10 | --records N] [--acks all|1|0]
 *          [--partition N] [--timeout-ms 10000] [--name NAME] [--acks-out FILE]
 *          [--latency-out FILE]
 *
 * Each thread is one producer ("NAME-<thread>") with its own connections.
 * Threads send batches of records one request at a time, cycling through
 * partitions (or only one partition if specified). Values are assembled such
 * that the checker can tell which producer sent each one and in what order.
 *
 * --rate is the total target in records-per-second (0 = as fast as possible).
 * Threads wait for each reply before sending a batch, rather than using a
 * request queue, so slow behavior lowers the rate. Latency is measured from a
 * batch being sent to receiving a reply.
 *
 * Output:
 *      --acks-out      one "ack ..." line per acknowledged batch, for checker
 *      --latency-out   CSV with one line per batch (acknowledged or not).
 *                          Contains: send_us, latency_us, thread, partition,
 *                          count, error
 *      stdout          one JSON line summarizing the run
 *      stderr          same summary, with more readable output
 */

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "client/client.h"
#include "common/args.h"
#include "common/config.h"
#include "verify/verify.h"

using namespace tributary;
using Clock = std::chrono::steady_clock;

namespace {
std::atomic<bool> g_stop{false};

void OnSignal(int) { g_stop = true; }

/**
 * Current wall clock epoch time in microseconds.
 */
int64_t WallMicroSec() {
    return std::chrono::duration_cast<std::chrono::microseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

/**
 * Lines written by multiple threads, buffered per thread and appended to the
 * file in chunks so they don't contend on every new line.
 */
class SharedFile {
   public:
    bool Open(const std::string& path) {
        if (path.empty()) return true;

        file_ = std::fopen(path.c_str(), "w");
        return file_ != nullptr;
    }

    ~SharedFile() {
        if (file_) {
            std::fclose(file_);
        }
    }

    bool enabled() const { return file_ != nullptr; }

    void Write(const std::string& chunk) {
        if (!file_ || chunk.empty()) return;
        std::lock_guard<std::mutex> lock(mu_);
        std::fwrite(chunk.data(), 1, chunk.size(), file_);
        std::fflush(file_);
    }

   private:
    std::FILE* file_ = nullptr;
    std::mutex mu_;
};

struct Settings {
    ClusterConfig config;
    std::string topic;
    std::string name;
    int64_t threads = 1;
    int64_t batch = 1;
    int64_t size = 100;
    double rate = 0;  // records per second (across all threads)
    int64_t duration_s = 10;
    int64_t records = 0;  // 0 = run for full duration_s
    int16_t acks = kAcksAll;
    int64_t partition = -1;  // -1 = go through all partitions
    std::chrono::milliseconds timeout{10000};
};

struct ThreadResult {
    int64_t sent = 0;   // records
    int64_t acked = 0;  // records
    int64_t batches = 0;
    std::map<std::string, int64_t> errors;  // by error name, in batches
    std::vector<int64_t> latencies_us;      // acknowledged batches only
    int64_t max_any_us = 0;  // slowest batch, failed ones included
    std::string fatal;       // couldn't start
};

/**
 * Main thread procedure
 */
void RunThread(const Settings& s, int64_t index, int64_t my_records,
               Clock::time_point end, SharedFile* acks_out,
               SharedFile* latency_out, ThreadResult* out) {
    const std::string producer = s.name + "-" + std::to_string(index);
    Client client(s.config, s.timeout);
    const int32_t partitions = client.PartitionCount(s.topic);

    if (partitions <= 0) {
        out->fatal = "unknown topic " + s.topic + " (is the cluster running?)";
        return;
    }
    if (s.partition >= partitions) {
        out->fatal = "no partition " + std::to_string(s.partition);
        return;
    }

    // Start threads on different partitions so they don't all hit one leader at
    // the same time
    int32_t partition = static_cast<int32_t>(index % partitions);
    const double my_rate =
        s.rate > 0 ? s.rate / static_cast<double>(s.threads) : 0;
    Clock::time_point next_send = Clock::now();
    int64_t seq = 0;
    std::string ack_lines, latency_lines;

    auto flush = [&] {
        acks_out->Write(ack_lines);
        latency_out->Write(latency_lines);
        ack_lines.clear();
        latency_lines.clear();
    };

    while (!g_stop) {
        if (my_records > 0 ? out->sent >= my_records : Clock::now() >= end) {
            break;
        }

        const int64_t n = my_records > 0
                              ? std::min(s.batch, my_records - out->sent)
                              : s.batch;

        if (my_rate > 0) {
            // Pace by schedule instead of using a fixed time after reply, so
            // that variable reply times don't affect the overall rate
            std::this_thread::sleep_until(next_send);
            next_send += std::chrono::duration_cast<Clock::duration>(
                std::chrono::duration<double>(static_cast<double>(n) /
                                              my_rate));
        }

        const int32_t p =
            s.partition >= 0 ? static_cast<int32_t>(s.partition) : partition;
        std::vector<Record> records(static_cast<size_t>(n));

        for (int64_t i = 0; i < n; i++) {
            records[static_cast<size_t>(i)].value =
                MakeValue(producer, seq + i, static_cast<size_t>(s.size));
        }

        const int64_t send_us = WallMicroSec();
        const Clock::time_point t0 = Clock::now();
        const ProduceResult r = client.Produce(s.topic, p, records, s.acks);
        const int64_t latency_us =
            std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() -
                                                                  t0)
                .count();

        out->sent += n;
        out->batches++;
        out->max_any_us = std::max(out->max_any_us, latency_us);

        const char* error = ErrorName(r.error);
        if (r.error == ErrorCode::kNone) {
            out->acked += n;
            out->latencies_us.push_back(latency_us);

            if (acks_out->enabled()) {
                AckedBatch b;
                b.partition = p;
                b.base_offset = r.base_offset;
                b.count = static_cast<int32_t>(n);
                b.producer = producer;
                b.first_seq = seq;
                ack_lines += FormatAck(b) + "\n";
            }
        } else {
            out->errors[error]++;
        }

        if (latency_out->enabled()) {
            latency_lines += std::to_string(send_us) + "," +
                             std::to_string(latency_us) + "," +
                             std::to_string(index) + "," + std::to_string(p) +
                             "," + std::to_string(n) + "," + error + "\n";
        }

        if (ack_lines.size() + latency_lines.size() > 64 * 1024) {
            flush();
        }

        seq += n;
        partition = (partition + 1) % partitions;

        // Failing cluster answers fast, so we can avoid spinning while it
        // recovers
        if (r.error != ErrorCode::kNone) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }

    flush();
}

/**
 * Gets the smallest value with p% of values at or below it
 */
int64_t Percentile(const std::vector<int64_t>& sorted, double p) {
    if (sorted.empty()) return 0;

    size_t rank = static_cast<size_t>(
        p / 100.0 * static_cast<double>(sorted.size()) + 0.999999);
    rank = std::clamp<size_t>(rank, 1, sorted.size());
    return sorted[rank - 1];
}

int Usage() {
    std::fprintf(
        stderr,
        "usage: loadgen --config FILE --topic T [--threads 1] [--batch 1]\n"
        "    [--size 100] [--rate 0] [--duration 10 | --records N]\n"
        "    [--acks all|1|0] [--partition N] [--timeout-ms 10000]\n"
        "    [--name NAME] [--acks-out FILE] [--latency-out FILE]\n");

    return 2;
}

}  // namespace

int main(int argc, char** argv) {
    // Argument parsing (this was exhausting)
    const Args args(argc, argv);
    if (!args.Has("--config") || !args.Has("--topic") ||
        !args.unexpected().empty()) {
        return Usage();
    }

    Settings s;
    std::string error;
    if (!LoadClusterConfig(args.Get("--config"), &s.config, &error)) {
        std::fprintf(stderr, "loadgen: %s\n", error.c_str());
        return 1;
    }
    s.topic = args.Get("--topic");
    s.name = args.Get("--name", "lg" + std::to_string(::getpid()));

    int64_t rate = 0, timeout_ms = 0;
    const std::string acks = args.Get("--acks", "all");
    s.acks = acks == "all" ? kAcksAll
             : acks == "1" ? 1
             : acks == "0" ? 0
                           : int16_t{99};
    if (s.acks == 99 || !args.GetInt("--threads", 1, &s.threads) ||
        !args.GetInt("--batch", 1, &s.batch) ||
        !args.GetInt("--size", 100, &s.size) ||
        !args.GetInt("--rate", 0, &rate) ||
        !args.GetInt("--duration", 10, &s.duration_s) ||
        !args.GetInt("--records", 0, &s.records) ||
        !args.GetInt("--partition", -1, &s.partition) ||
        !args.GetInt("--timeout-ms", 10000, &timeout_ms) || s.threads < 1 ||
        s.threads > 256 || s.batch < 1 || s.batch > 100000 || s.size < 0 ||
        s.size > 1000000 || rate < 0 || s.duration_s < 1 || s.records < 0 ||
        timeout_ms < 1 || s.name.find_first_of(": \t") != std::string::npos) {
        return Usage();
    }
    s.rate = static_cast<double>(rate);
    s.timeout = std::chrono::milliseconds(timeout_ms);

    // Since Args.Get() returns "" if the option wasn't given at all, and
    // SharedFile.Open() returns true for empty strings
    SharedFile acks_out, latency_out;
    if (!acks_out.Open(args.Get("--acks-out")) ||
        !latency_out.Open(args.Get("--latency-out"))) {
        std::fprintf(stderr, "loadgen: cannot open an output file\n");
        return 1;
    }
    latency_out.Write("send_us,latency_us,thread,partition,count,error\n");

    // Set up signal handlers for g_stop
    std::signal(SIGINT, OnSignal);
    std::signal(SIGTERM, OnSignal);

    // Start producer threads
    const Clock::time_point start = Clock::now();
    const Clock::time_point end = start + std::chrono::seconds(s.duration_s);
    std::vector<ThreadResult> results(static_cast<size_t>(s.threads));
    std::vector<std::thread> threads;

    for (int64_t t = 0; t < s.threads; t++) {
        // With --records, split total as evenly as possible
        const int64_t mine =
            s.records > 0
                ? s.records / s.threads + (t < s.records % s.threads ? 1 : 0)
                : 0;

        if (s.records > 0 && mine == 0) continue;
        threads.emplace_back(RunThread, std::cref(s), t, mine, end, &acks_out,
                             &latency_out, &results[static_cast<size_t>(t)]);
    }

    // Wait for threads, then time the run
    for (std::thread& t : threads) {
        t.join();
    }

    const double seconds =
        std::chrono::duration<double>(Clock::now() - start).count();

    // Combine results
    ThreadResult total;
    for (const ThreadResult& r : results) {
        if (!r.fatal.empty()) {
            std::fprintf(stderr, "loadgen: %s\n", r.fatal.c_str());
            return 1;
        }
        total.sent += r.sent;
        total.acked += r.acked;
        total.batches += r.batches;
        for (const auto& e : r.errors) {
            total.errors[e.first] += e.second;
        }
        total.latencies_us.insert(total.latencies_us.end(),
                                  r.latencies_us.begin(), r.latencies_us.end());
        total.max_any_us = std::max(total.max_any_us, r.max_any_us);
    }

    // Sort latencies/times, and compile statistics
    std::sort(total.latencies_us.begin(), total.latencies_us.end());
    const double rps =
        seconds > 0 ? static_cast<double>(total.acked) / seconds : 0;
    const double mbps = rps * static_cast<double>(s.size) / (1024.0 * 1024.0);

    auto ms = [](int64_t us) { return static_cast<double>(us) / 1000.0; };
    const double p50 = ms(Percentile(total.latencies_us, 50));
    const double p95 = ms(Percentile(total.latencies_us, 95));
    const double p99 = ms(Percentile(total.latencies_us, 99));
    const double max =
        ms(total.latencies_us.empty() ? 0 : total.latencies_us.back());
    const double max_any = ms(total.max_any_us);

    // Assemble report (also excruciating)
    std::string errors_json = "{";
    std::string errors_text;
    for (const auto& e : total.errors) {
        if (errors_json.size() > 1) errors_json += ",";
        errors_json += "\"" + e.first + "\":" + std::to_string(e.second);
        errors_text += " " + e.first + "=" + std::to_string(e.second);
    }
    errors_json += "}";

    std::printf(
        "{\"topic\":\"%s\",\"acks\":\"%s\",\"threads\":%lld,\"batch\":%lld,"
        "\"size\":%lld,"
        "\"target_rate\":%lld,\"seconds\":%.3f,\"records_sent\":%lld,\"records_"
        "acked\":%lld,"
        "\"batches\":%lld,\"errors\":%s,\"records_per_s\":%.1f,\"mb_per_s\":%."
        "3f,"
        "\"latency_ms\":{\"p50\":%.3f,\"p95\":%.3f,\"p99\":%.3f,\"max\":%.3f,"
        "\"max_including_failed\":%.3f}}\n",
        s.topic.c_str(), acks.c_str(), static_cast<long long>(s.threads),
        static_cast<long long>(s.batch), static_cast<long long>(s.size),
        static_cast<long long>(rate), seconds,
        static_cast<long long>(total.sent), static_cast<long long>(total.acked),
        static_cast<long long>(total.batches), errors_json.c_str(), rps, mbps,
        p50, p95, p99, max, max_any);
    std::fprintf(
        stderr,
        "loadgen: %lld of %lld records acked in %.1f s (%.0f records/s, %.2f "
        "MB/s); "
        "acked batch latency p50 %.2f ms, p95 %.2f ms, p99 %.2f ms, max %.2f "
        "ms; "
        "slowest batch, failed included, %.2f ms;%s\n",
        static_cast<long long>(total.acked), static_cast<long long>(total.sent),
        seconds, rps, mbps, p50, p95, p99, max, max_any,
        errors_text.empty() ? " no errors"
                            : (" failed batches:" + errors_text).c_str());
    return 0;
}
