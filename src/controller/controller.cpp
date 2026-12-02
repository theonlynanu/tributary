#include "controller.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <mutex>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/log.h"
#include "net/frame.h"
#include "net/socket.h"
#include "protocol/error_code.h"
#include "protocol/messages.h"
#include "protocol/rpc.h"
#include "storage/file_io.h"

namespace tributary {
namespace {

std::string Join(const std::vector<int32_t>& v) {
    std::string out;
    for (size_t i = 0; i < v.size(); i++) {
        out += (i ? "," : "") + std::to_string(v[i]);
    }
    return out;
}

}  // namespace

Controller::Controller(ClusterConfig config, ControllerOptions options)
    : config_(std::move(config)),
      options_(std::move(options)),
      fingerprint_(ConfigFingerprint(config_)),
      state_(config, Clock::now()) {
    const std::string dir = options_.state_dir.empty()
                                ? config_.data_dir + "/controller"
                                : options.state_dir;
    state_path_ = dir + "/controller.state";
}

Controller::~Controller() {
    Stop();
    if (session_thread_.joinable()) {
        session_thread_.join();
    }

    for (std::thread& t : threads_) {
        if (t.joinable()) {
            t.join();
        }
    }
}

bool Controller::Start(std::string* error) {
    // Get saved table, if present
    const std::string dir =
        std::filesystem::path(state_path_).parent_path().string();
    std::error_code ec;
    std::filesystem::create_directories(dir, ec);  // no err for existing
    if (ec) {
        if (error) {
            *error = "cannot create " + dir + ": " + ec.message();
        }
        return false;
    }

    std::vector<uint8_t> saved;
    if (ReadWholeFile(state_path_, &saved)) {
        std::string why;
        std::lock_guard<std::mutex> lock(mu_);
        // Fresh state - grace period starts now
        state_ = ClusterState(config_, Clock::now());
        if (!state_.Restore(std::string(saved.begin(), saved.end()), &why)) {
            if (error) {
                *error = state_path_ + ": " + why;
            }
            return false;
        }

        LogInfo("controller_state_loaded",
                {{"path", state_path_}, {"version", state_.version()}});
    } else if (errno != ENOENT) {  // if file exists but isn't readable
        if (error) {
            *error = "cannot read " + state_path_;
        }
        return false;
    }

    // Start listening
    const uint16_t port = options_.listen_port >= 0
                              ? static_cast<uint16_t>(options_.listen_port)
                              : config_.controller.port;
    listener_ = Listener::Listen(port, error);
    if (!listener_) return false;

    // Watch sessions
    session_thread_ = std::thread([this] { ExpireSessions(); });
    LogInfo("controller_started",
            {{"port", listener_->port()},
             {"session_timeout_ms",
              static_cast<int64_t>(options_.session_timeout.count())},
             {"brokers", config_.brokers.size()}});
    return true;
}

void Controller::Run() {
    while (!stopping_) {
        Socket socket;
        const IoStatus status =
            listener_->Accept(&socket, std::chrono::milliseconds(200));
        if (status == IoStatus::kTimeout) continue;
        if (status != IoStatus::kOk) {
            LogWarn("accept_failed", {{"errno", errno}});
            continue;
        }
        std::lock_guard<std::mutex> lock(conn_mu_);
        // TODO: test this lambda actually behaves the way it should and doesn't
        // TODO: move sockets out of scope
        threads_.emplace_back(
            [this, s = std::move(socket)]() mutable { Serve(std::move(s)); });
    }

    if (session_thread_.joinable()) {
        session_thread_.join();
    }

    std::vector<std::thread> threads;
    {
        std::lock_guard<std::mutex> lock(conn_mu_);
        threads.swap(threads_);
    }
    for (std::thread& t : threads) {
        t.join();
    }

    LogInfo("controller_stopped");
}

void Controller::Stop() {
    {
        std::lock_guard<std::mutex> lock(conn_mu_);
        if (stopping_.exchange(true)) return;

        for (Socket* s : open_sockets_) {
            s->Shutdown();
        }
    }

    std::lock_guard<std::mutex> lock(session_mu_);
    session_cv_.notify_all();
}

std::vector<LeaderAndIsr> Controller::Partitions() const {
    std::lock_guard<std::mutex> lock(mu_);
    return state_.Partitions();
}

int64_t Controller::version() const {
    std::lock_guard<std::mutex> lock(mu_);
    return state_.version();
}

void Controller::ExpireSessions() {
    // Check often enough that a death is noticed soon after its deadline.
    const auto tick =
        std::clamp(options_.session_timeout / 10, std::chrono::milliseconds(20),
                   std::chrono::milliseconds(250));
    while (true) {
        {
            std::unique_lock<std::mutex> lock(session_mu_);
            session_cv_.wait_for(lock, tick,
                                 [this] { return stopping_.load(); });
            if (stopping_) return;
        }
        std::lock_guard<std::mutex> lock(mu_);
        std::vector<ClusterState::Change> changes;
        const std::vector<int32_t> dead = state_.ExpireSessions(
            Clock::now(), options_.session_timeout, &changes);
        for (int32_t id : dead) LogWarn("broker_expired", {{"broker", id}});
        if (!dead.empty()) PublishLocked(changes);
    }
}

void Controller::PublishLocked(
    const std::vector<ClusterState::Change>& changes) {
    for (const ClusterState::Change& c : changes) {
        const LeaderAndIsr& a = c.after;
        if (a.leader_id != c.before.leader_id) {
            if (a.leader_id == -1) {
                LogError("partition_offline", {{"topic", a.topic},
                                               {"partition", a.partition},
                                               {"leader_epoch", a.leader_epoch},
                                               {"isr", Join(a.isr)},
                                               {"reason", c.reason},
                                               {"broker", c.broker}});
            } else {
                LogInfo("leader_elected",
                        {{"topic", a.topic},
                         {"partition", a.partition},
                         {"leader", a.leader_id},
                         {"previous_leader", c.before.leader_id},
                         {"leader_epoch", a.leader_epoch},
                         {"isr", Join(a.isr)},
                         {"reason", c.reason},
                         {"broker", c.broker}});
            }
        } else {
            LogInfo("isr_changed", {{"topic", a.topic},
                                    {"partition", a.partition},
                                    {"leader", a.leader_id},
                                    {"isr", Join(a.isr)},
                                    {"previous_isr", Join(c.before.isr)},
                                    {"isr_version", a.isr_version},
                                    {"reason", c.reason},
                                    {"broker", c.broker}});
        }
    }
    // Save even with no changes since the version moved and broker
    // epochs must not be handed out again after a restart.
    const std::string text = state_.Serialize();
    if (!WriteFileAtomic(state_path_,
                         std::vector<uint8_t>(text.begin(), text.end()))) {
        LogError("controller_state_save_failed",
                 {{"path", state_path_}, {"errno", errno}});
    }
}

void Controller::Serve(Socket socket) {
    {
        std::lock_guard<std::mutex> lock(conn_mu_);
        if (stopping_) return;
        open_sockets_.insert(&socket);
    }
    std::vector<uint8_t> payload;
    while (RecvFrame(socket, &payload) == IoStatus::kOk) {
        MessageHeader header{};
        if (!PeekHeader(payload, &header)) break;
        IoStatus sent = IoStatus::kError;
        bool decoded = false;
        switch (header.type) {
            case MessageType::kBrokerRegisterRequest: {
                BrokerRegisterRequest req;
                if ((decoded = DecodeMessage(payload, &req))) {
                    sent = SendMessage(socket, header.correlation_id,
                                       HandleRegister(req));
                }
                break;
            }
            case MessageType::kBrokerHeartbeatRequest: {
                BrokerHeartbeatRequest req;
                if ((decoded = DecodeMessage(payload, &req))) {
                    sent = SendMessage(socket, header.correlation_id,
                                       HandleHeartbeat(req));
                }
                break;
            }
            case MessageType::kAlterIsrRequest: {
                AlterIsrRequest req;
                if ((decoded = DecodeMessage(payload, &req))) {
                    sent = SendMessage(socket, header.correlation_id,
                                       HandleAlterIsr(req));
                }
                break;
            }
            case MessageType::kMetadataRequest: {
                MetadataRequest req;
                if ((decoded = DecodeMessage(payload, &req))) {
                    sent = SendMessage(socket, header.correlation_id,
                                       HandleMetadata(req));
                }
                break;
            }
            default:
                break;
        }
        if (!decoded) {
            LogWarn("bad_request", {{"type", static_cast<int>(header.type)},
                                    {"bytes", payload.size()}});
            break;
        }
        if (sent != IoStatus::kOk) break;
    }
    std::lock_guard<std::mutex> lock(conn_mu_);
    open_sockets_.erase(&socket);
}

BrokerRegisterResponse Controller::HandleRegister(
    const BrokerRegisterRequest& request) {
    BrokerRegisterResponse response;
    if (request.config_fingerprint != fingerprint_) {
        LogError(
            "config_mismatch",
            {{"broker", request.broker_id},
             {"broker_fingerprint",
              static_cast<int64_t>(request.config_fingerprint)},
             {"controller_fingerprint", static_cast<int64_t>(fingerprint_)}});
        response.error = ErrorCode::kConfigMismatch;
        return response;
    }

    std::lock_guard<std::mutex> lock(mu_);
    std::vector<ClusterState::Change> changes;
    response.error = state_.Register(request.broker_id, Clock::now(),
                                     &response.broker_epoch, &changes);
    if (response.error != ErrorCode::kNone) {
        LogWarn("register_rejected", {{"broker", request.broker_id},
                                      {"error", ErrorName(response.error)}});
        return response;
    }
    LogInfo("broker_registered", {{"broker", request.broker_id},
                                  {"broker_epoch", response.broker_epoch},
                                  {"host", request.host},
                                  {"port", static_cast<int>(request.port)}});
    PublishLocked(changes);
    return response;
}

BrokerHeartbeatResponse Controller::HandleHeartbeat(
    const BrokerHeartbeatRequest& request) {
    BrokerHeartbeatResponse response;
    std::lock_guard<std::mutex> lock(mu_);
    response.error =
        state_.Heartbeat(request.broker_id, request.broker_epoch, Clock::now());
    response.metadata_version = state_.version();
    if (response.error != ErrorCode::kNone ||
        request.metadata_version == response.metadata_version) {
        return response;
    }
    response.has_state = true;
    for (int32_t id : state_.LiveBrokers()) {
        const NodeAddress* b = config_.FindBroker(id);
        if (b) response.live_brokers.push_back({b->id, b->host, b->port});
    }
    response.partitions = state_.Partitions();
    return response;
}

AlterIsrResponse Controller::HandleAlterIsr(const AlterIsrRequest& request) {
    AlterIsrResponse response;
    std::lock_guard<std::mutex> lock(mu_);
    std::vector<ClusterState::Change> changes;
    response.error = state_.AlterIsr(request, &response.state, &changes);
    if (response.error != ErrorCode::kNone) {
        LogWarn("alter_isr_rejected", {{"broker", request.broker_id},
                                       {"topic", request.topic},
                                       {"partition", request.partition},
                                       {"isr", Join(request.isr)},
                                       {"error", ErrorName(response.error)}});
    } else if (!changes.empty()) {
        PublishLocked(changes);
    }
    return response;
}

MetadataResponse Controller::HandleMetadata(
    const MetadataRequest& request) const {
    MetadataResponse response;
    for (const NodeAddress& b : config_.brokers)
        response.brokers.push_back({b.id, b.host, b.port});

    std::vector<std::string> names = request.topics;
    if (names.empty()) {
        for (const TopicConfig& t : config_.topics) names.push_back(t.name);
    }
    std::lock_guard<std::mutex> lock(mu_);
    for (const std::string& name : names) {
        TopicMetadata topic;
        topic.name = name;
        const TopicConfig* tc = config_.FindTopic(name);
        if (!tc) {
            topic.error = ErrorCode::kUnknownTopicOrPartition;
        } else {
            for (int32_t p = 0; p < tc->partitions; ++p) {
                const LeaderAndIsr* row = state_.Find(name, p);
                topic.partitions.push_back(
                    {p, row->leader_id, row->leader_epoch});
            }
        }
        response.topics.push_back(std::move(topic));
    }
    return response;
}

}  // namespace tributary
