/**
 * Tributary Controller.
 *
 *      ./build/bin/controller --config CONFIG [--log FILE] [--debug]
 *
 * Runs cluster's controller on the host and port of the config's "controller"
 * line until receiving SIGINT or SIGTERM. State is kept in
 * <data_dir>/controller/controller.state.
 */
#include "controller/controller.h"

#include <csignal>
#include <cstdio>
#include <string>
#include <thread>

#include "common/args.h"
#include "common/config.h"
#include "common/log.h"

using namespace tributary;

namespace {

int Fail(const std::string& message) {
    std::fprintf(stderr, "controller: %s\n", message.c_str());
    return 1;
}

}  // namespace

int main(int argc, char** argv) {
    // Arg parsing/validation
    const Args args(argc, argv);
    if (!args.Has("--config") || !args.unexpected().empty()) {
        std::fprintf(
            stderr, "usage: controller --config FILE [--log FILE] [--debug]\n");
        return 2;
    }

    ClusterConfig config;
    std::string error;
    if (!LoadClusterConfig(args.Get("--config"), &config, &error))
        return Fail(error);

    ControllerOptions options;
    if (!config.GetMillis("session_timeout_ms", options.session_timeout,
                          &options.session_timeout, &error)) {
        return Fail(error);
    }
    if (options.session_timeout.count() < 100) {
        return Fail("setting session_timeout_ms must be at least 100");
    }

    if (!InitLogging(
            "controller", args.Get("--log"),
            args.Has("--debug") ? LogLevel::kDebug : LogLevel::kInfo)) {
        return Fail("cannot open log file " + args.Get("--log"));
    }

    // block SIGINT and SIGTERM in all threads
    sigset_t stop_signals;
    sigemptyset(&stop_signals);
    sigaddset(&stop_signals, SIGINT);
    sigaddset(&stop_signals, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &stop_signals, nullptr);
    signal(SIGPIPE, SIG_IGN);

    Controller controller(config, options);
    if (!controller.Start(&error)) {
        return Fail(error);
    }

    std::thread signal_thread([&] {
        int sig = 0;
        sigwait(&stop_signals, &sig);
        LogInfo("signal_recieved", {{"signal", sig}});
        controller.Stop();
    });

    std::fprintf(stderr, "controller listening on port %u\n",
                 static_cast<unsigned>(controller.port()));
    controller.Run();

    pthread_kill(signal_thread.native_handle(), SIGTERM);
    signal_thread.join();
    return 0;
}
