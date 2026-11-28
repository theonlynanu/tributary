#include <cstdlib>
#include <string>
#include <vector>

#include "common/config.h"
#include "test.h"
#include "test_util.h"

namespace tributary {
namespace {

const char* kGoodCluster = R"(
# A comment line, then blank lines

controller  ctrl-host  41100
broker 2    host-b     41102     # trailing comment
broker 1    host-a     41101
data_dir    /data/tributary
topics      topics.conf
set fsync_every_append  false
set segment_bytes       1048576
set heartbeat_ms        250
)";

// Parses `text`, expecting failure, and returns the error message.
std::string cluster_error(const std::string& text) {
    ClusterConfig cfg;
    std::string error;
    CHECK(!ParseClusterConfig(text, &cfg, &error));
    return error;
}

std::string topics_error(const std::string& text) {
    std::vector<TopicConfig> topics;
    std::string error;
    CHECK(!ParseTopics(text, &topics, &error));
    return error;
}

bool contains(const std::string& haystack, const std::string& needle) {
    const bool found = haystack.find(needle) != std::string::npos;
    if (!found)
        std::cout << "  \"" << haystack << "\" lacks \"" << needle << "\"\n";
    return found;
}

// ---------------------------------------------------------------------------
// Cluster file

void test_parse_good_cluster() {
    ClusterConfig cfg;
    std::string error;
    CHECK(ParseClusterConfig(kGoodCluster, &cfg, &error));

    CHECK_EQ(cfg.controller.host, std::string("ctrl-host"));
    CHECK_EQ(cfg.controller.port, uint16_t{41100});

    // Brokers come back sorted by id, whatever order the file lists them in.
    CHECK_EQ(cfg.brokers.size(), size_t{2});
    if (cfg.brokers.size() == 2) {
        CHECK_EQ(cfg.brokers[0].id, 1);
        CHECK_EQ(cfg.brokers[0].host, std::string("host-a"));
        CHECK_EQ(cfg.brokers[1].port, uint16_t{41102});
    }
    CHECK_EQ(cfg.data_dir, std::string("/data/tributary"));
    CHECK_EQ(cfg.topics_file, std::string("topics.conf"));
    CHECK_EQ(cfg.settings.size(), size_t{3});

    CHECK(cfg.FindBroker(2) != nullptr);
    CHECK(cfg.FindBroker(3) == nullptr);
    CHECK_EQ(cfg.BrokerDataDir(2), std::string("/data/tributary/broker-2"));
    CHECK_EQ(cfg.PartitionDir(2, "orders", 5),
             std::string("/data/tributary/broker-2/orders-5"));
}

void test_settings() {
    ClusterConfig cfg;
    ParseClusterConfig(kGoodCluster, &cfg, nullptr);
    std::string error;

    bool fsync = true;
    CHECK(cfg.GetBool("fsync_every_append", true, &fsync, &error));
    CHECK(!fsync);

    int64_t segment = 0;
    CHECK(cfg.GetInt("segment_bytes", 64, &segment, &error));
    CHECK_EQ(segment, int64_t{1048576});

    std::chrono::milliseconds hb{0};
    CHECK(cfg.GetMillis("heartbeat_ms", std::chrono::milliseconds(500), &hb,
                        &error));
    CHECK_EQ(hb.count(), 250);

    // Missing keys take the fallback.
    int64_t missing = 0;
    CHECK(cfg.GetInt("not_set", 42, &missing, &error));
    CHECK_EQ(missing, int64_t{42});

    // Malformed values are errors, not silent fallbacks.
    cfg.settings["segment_bytes"] = "64MB";
    CHECK(!cfg.GetInt("segment_bytes", 64, &segment, &error));
    CHECK(contains(error, "segment_bytes"));

    cfg.settings["fsync_every_append"] = "maybe";
    CHECK(!cfg.GetBool("fsync_every_append", true, &fsync, &error));

    cfg.settings["heartbeat_ms"] = "-5";
    CHECK(!cfg.GetMillis("heartbeat_ms", std::chrono::milliseconds(1), &hb,
                         &error));

    cfg.settings["fsync_every_append"] = "On";
    CHECK(cfg.GetBool("fsync_every_append", false, &fsync, &error));
    CHECK(fsync);
}

void test_environment_variables() {
    ::setenv("TRIBUTARY_TEST_USER", "alice", 1);
    std::string out, error;
    CHECK(ExpandEnv("/tmp/${TRIBUTARY_TEST_USER}/x", &out, &error));
    CHECK_EQ(out, std::string("/tmp/alice/x"));
    CHECK(ExpandEnv("/tmp/$TRIBUTARY_TEST_USER/x", &out, &error));
    CHECK_EQ(out, std::string("/tmp/alice/x"));
    CHECK(ExpandEnv("no variables", &out, &error));
    CHECK_EQ(out, std::string("no variables"));

    ::unsetenv("TRIBUTARY_TEST_UNSET");
    CHECK(!ExpandEnv("/tmp/${TRIBUTARY_TEST_UNSET}", &out, &error));
    CHECK(contains(error, "TRIBUTARY_TEST_UNSET"));
    CHECK(!ExpandEnv("/tmp/${UNCLOSED", &out, &error));
    CHECK(!ExpandEnv("/tmp/$", &out, &error));

    ClusterConfig cfg;
    CHECK(ParseClusterConfig(
        "controller h 1\nbroker 1 h 2\ndata_dir /tmp/${TRIBUTARY_TEST_USER}\n"
        "topics t.conf\n",
        &cfg, &error));
    CHECK_EQ(cfg.data_dir, std::string("/tmp/alice"));
}

void test_cluster_errors_name_the_line() {
    const std::string base =
        "controller h 41100\nbroker 1 h 41101\ndata_dir /d\ntopics t\n";

    CHECK(contains(cluster_error(base + "broker 1 h2 41102\n"), "line 5"));
    CHECK(
        contains(cluster_error(base + "broker 1 h2 41102\n"), "appears twice"));
    CHECK(contains(cluster_error(base + "brokr 2 h 1\n"), "unknown keyword"));
    CHECK(contains(cluster_error(base + "controller h 41100\n"),
                   "more than one controller"));
    CHECK(contains(cluster_error(base + "broker 0 h 41102\n"), "positive"));
    CHECK(contains(cluster_error(base + "broker x h 41102\n"), "positive"));
    CHECK(contains(cluster_error(base + "broker 2 h 70000\n"), "bad port"));
    CHECK(contains(cluster_error(base + "broker 2 h 0\n"), "bad port"));
    CHECK(contains(cluster_error(base + "broker 2 h\n"), "expected"));
    CHECK(contains(cluster_error(base + "set onlykey\n"), "expected"));
}

void test_cluster_missing_required_lines() {
    CHECK(contains(cluster_error("broker 1 h 1\ndata_dir d\ntopics t\n"),
                   "controller"));
    CHECK(contains(cluster_error("controller h 1\ndata_dir d\ntopics t\n"),
                   "broker"));
    CHECK(contains(cluster_error("controller h 1\nbroker 1 h 2\ntopics t\n"),
                   "data_dir"));
    CHECK(contains(cluster_error("controller h 1\nbroker 1 h 2\ndata_dir d\n"),
                   "topics"));
    CHECK(contains(cluster_error(""), "controller"));
}

// ---------------------------------------------------------------------------
// Topics file

void test_parse_topics() {
    std::vector<TopicConfig> topics;
    std::string error;
    CHECK(
        ParseTopics("# name parts rf\norders 6 3\n\nclicks.v2 1 1  # comment\n",
                    &topics, &error));
    CHECK_EQ(topics.size(), size_t{2});
    if (topics.size() == 2) {
        CHECK_EQ(topics[0].name, std::string("orders"));
        CHECK_EQ(topics[0].partitions, 6);
        CHECK_EQ(topics[0].replication_factor, 3);
        CHECK_EQ(topics[1].name, std::string("clicks.v2"));
    }

    CHECK(ParseTopics("", &topics, &error));  // no topics is allowed
    CHECK(topics.empty());
}

void test_topic_errors() {
    CHECK(contains(topics_error("orders 6\n"), "expected"));
    CHECK(contains(topics_error("orders 0 1\n"), "partitions"));
    CHECK(contains(topics_error("orders six 1\n"), "partitions"));
    CHECK(contains(topics_error("orders 6 0\n"), "replication"));
    CHECK(contains(topics_error("orders 6 1\norders 2 1\n"), "line 2"));
    CHECK(contains(topics_error("orders 6 1\norders 2 1\n"), "twice"));
    // Names become directory names, so no slashes, spaces or "..".
    CHECK(contains(topics_error("a/b 1 1\n"), "bad topic name"));
    CHECK(contains(topics_error(".. 1 1\n"), "bad topic name"));
}

// ---------------------------------------------------------------------------
// Loading from files

void test_load_cluster_config() {
    TempDir dir;
    const std::string conf =
        "controller h 41100\nbroker 1 h 41101\nbroker 2 h 41102\n"
        "data_dir /d\ntopics topics.conf\n";
    WriteFileBytes(dir.file("c.conf"),
                   std::vector<uint8_t>(conf.begin(), conf.end()));
    const std::string topics = "orders 4 2\n";
    WriteFileBytes(dir.file("topics.conf"),
                   std::vector<uint8_t>(topics.begin(), topics.end()));

    ClusterConfig cfg;
    std::string error;
    CHECK(LoadClusterConfig(dir.file("c.conf"), &cfg, &error));
    CHECK_EQ(cfg.topics_file,
             dir.file("topics.conf"));  // resolved next to c.conf
    CHECK_EQ(cfg.topics.size(), size_t{1});
    CHECK(cfg.FindTopic("orders") != nullptr);
    CHECK(cfg.FindTopic("clicks") == nullptr);

    // A replication factor larger than the number of brokers is refused.
    const std::string too_many = "orders 4 3\n";
    WriteFileBytes(dir.file("topics.conf"),
                   std::vector<uint8_t>(too_many.begin(), too_many.end()));
    CHECK(!LoadClusterConfig(dir.file("c.conf"), &cfg, &error));
    CHECK(contains(error, "only 2 brokers"));

    // Missing files are reported by name.
    CHECK(!LoadClusterConfig(dir.file("nope.conf"), &cfg, &error));
    CHECK(contains(error, "nope.conf"));
}

void test_repo_config_files_load() {
    // The real config files in config/ must always parse. Tests run from the
    // repository root (make test), so the relative paths work.
    ::setenv("USER", ::getenv("USER") ? ::getenv("USER") : "tester", 0);
    for (const char* path : {"config/local.conf", "config/cluster.conf"}) {
        ClusterConfig cfg;
        std::string error;
        const bool ok = LoadClusterConfig(path, &cfg, &error);
        if (!ok) std::cout << "  " << path << ": " << error << "\n";
        CHECK(ok);
        CHECK_EQ(cfg.brokers.size(), size_t{3});
        CHECK(!cfg.topics.empty());
    }
}

}  // namespace
}  // namespace tributary

int main() {
    tributary::test_parse_good_cluster();
    tributary::test_settings();
    tributary::test_environment_variables();
    tributary::test_cluster_errors_name_the_line();
    tributary::test_cluster_missing_required_lines();
    tributary::test_parse_topics();
    tributary::test_topic_errors();
    tributary::test_load_cluster_config();
    tributary::test_repo_config_files_load();
    return tributary::ReportResults();
}
