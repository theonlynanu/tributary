/**
 * Tributary Broker.
 *
 * ./build/bin/broker --config config/local.conf --id 1 [--log FILE] [--debug]
 *
 * Serves partitions the config assigns to this broker id until it gets SIGINT
 * (Ctrl-C) or SIGTERM, then shuts down cleanly.
 *
 * kill -9 skips all shutdown (simulates machine crash)
 */

#include "broker/broker.h"

#include <csignal>
#include <cstdio>
#include <string>
#include <thread>

#include "common/args.h"
#include "common/config.h"
#include "common/log.h"

using namespace tributary;

namespace {

int Usage() {
    std::fprintf(stderr,
                 "usage: broker --config FILE --id N [--log FILE] [--debug]\n");
    return 2;
}

int Fail(const std::string& message) {
    std::fprintf(stderr, "broker: %s\n", message.c_str());
    return 1;
}

}  // namespace

int main(int argc, char** argv) {
    const Args args(argc, argv);
    int64_t id = 0;

    if (!args.Has("--config") || !args.GetInt("--id", 0, &id) || id <= 0 ||
        !args.unexpected().empty()) {
        return Usage();
    }

    ClusterConfig config;
    std::string error;
    if (!LoadClusterConfig(args.Get("--config"), &config, &error)) {
        return Fail(error);
    }

    // Tuning settings validated up-front
    BrokerOptions options;
    int64_t segment_bytes = 0;
    bool fsync_every_append = true;

    if (!config.GetInt("segment_bytes", 64 * 1024 * 1024, &segment_bytes,
                       &error) ||
        !config.GetBool("fsync_every_append", true, &fsync_every_append,
                        &error)) {
        return Fail(error);
    }

    if (segment_bytes <= 0)
        return Fail("setting segment_bytes must be positive");

    options.log_options.segment_bytes = static_cast<uint64_t>(segment_bytes);
    options.log_options.fsync_every_append = fsync_every_append;

    // Replication settings
    int64_t min_isr = 0;
    int64_t fetch_max_bytes = 0;
    if (!config.GetInt("min_insync_replicas",
                       static_cast<int64_t>(options.min_insync_replicas),
                       &min_isr, &error) ||
        !config.GetMillis("replica_lag_time_max_ms", options.replica_lag_max,
                          &options.replica_lag_max, &error) ||
        !config.GetMillis("hw_checkpoint_interval_ms",
                          options.hw_checkpoint_interval,
                          &options.hw_checkpoint_interval, &error) ||
        !config.GetMillis("replica_fetch_wait_ms", options.fetcher.max_wait,
                          &options.fetcher.max_wait, &error) ||
        !config.GetMillis("heartbeat_interval_ms", options.heartbeat_interval,
                          &options.heartbeat_interval, &error) ||
        !config.GetMillis("session_timeout_ms", options.session_timeout,
                          &options.session_timeout, &error) ||
        !config.GetInt("replica_fetch_max_bytes",
                       options.fetcher.max_bytes_per_partition,
                       &fetch_max_bytes, &error)) {
        return Fail(error);
    }

    if (min_isr < 1) {
        return Fail("setting min_insync_replicas must be at least 1");
    }
    if (fetch_max_bytes < 1 || fetch_max_bytes > 16 * 1024 * 1024) {
        return Fail(
            "setting replica_fetch_max_bytes must be between 1 and 16777216 "
            "(16MiB)");
    }
    options.min_insync_replicas = static_cast<size_t>(min_isr);
    options.fetcher.max_bytes_per_partition =
        static_cast<int32_t>(fetch_max_bytes);

    const std::string node = "broker-" + std::to_string(id);
    if (!InitLogging(
            node, args.Get("--log"),
            args.Has("--debug") ? LogLevel::kDebug : LogLevel::kInfo)) {
        return Fail("cannot open log file " + args.Get("--log"));
    }

    // block SIGINT and SIGTERM in every thread (threads inherit the
    // mask of the thread that creates them)
    sigset_t stop_signals;
    sigemptyset(&stop_signals);
    sigaddset(&stop_signals, SIGINT);
    sigaddset(&stop_signals, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &stop_signals, nullptr);
    signal(SIGPIPE, SIG_IGN);

    Broker broker(config, static_cast<int32_t>(id), options);
    if (!broker.Start(&error)) return Fail(error);

    std::thread signal_thread([&] {
        int sig = 0;
        sigwait(&stop_signals, &sig);
        LogInfo("signal_received", {{"signal", sig}});
        broker.Stop();
    });

    std::fprintf(stderr, "broker %lld listening on port %u\n",
                 static_cast<long long>(id),
                 static_cast<unsigned>(broker.port()));
    broker.Run();

    // Run() returned because of Stop(). If that came from somewhere other than
    // a signal, wake the signal thread so it can be joined.
    pthread_kill(signal_thread.native_handle(), SIGTERM);
    signal_thread.join();

    if (!broker.fatal_error().empty()) {
        return Fail(broker.fatal_error());
    }

    return 0;
}
