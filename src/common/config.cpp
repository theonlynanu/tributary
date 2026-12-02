#include "config.h"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <set>
#include <sstream>

#include "common/hash.h"

namespace tributary {
namespace {

/**
 * Splits line into words, separated by whitespace and dropping '#'
 */
std::vector<std::string> Words(const std::string& line) {
    const std::string content = line.substr(0, line.find('#'));
    std::istringstream in(content);
    std::vector<std::string> words;
    std::string w;
    while (in >> w) words.push_back(w);
    return words;
}

/**
 * Parses all of string s as a base-10 integer; no sign tricks, spaces or
 * suffixes.
 */
template <typename T>
bool ParseNumber(const std::string& s, T* out) {
    if (s.empty()) return false;
    const char* end = s.data() + s.size();
    const auto result = std::from_chars(s.data(), end, *out);
    return result.ec == std::errc() && result.ptr == end;
}

bool ParsePort(const std::string& s, uint16_t* out) {
    int64_t v = 0;
    if (!ParseNumber(s, &v) || v < 1 || v > 65535) return false;
    *out = static_cast<uint16_t>(v);
    return true;
}

bool ValidTopicName(const std::string& name) {
    if (name.empty() || name.size() > 200 || name == "." || name == "..")
        return false;
    return std::all_of(name.begin(), name.end(), [](unsigned char c) {
        return std::isalnum(c) || c == '.' || c == '_' || c == '-';
    });
}

std::string At(int line_number, const std::string& message) {
    return "line " + std::to_string(line_number) + ": " + message;
}

bool ReadFile(const std::string& path, std::string* out) {
    std::ifstream in(path, std::ios::binary);
    if (!in) return false;
    std::ostringstream contents;
    contents << in.rdbuf();
    *out = contents.str();
    return true;
}

}  // namespace

bool ExpandEnv(const std::string& in, std::string* out, std::string* error) {
    std::string result;
    size_t i = 0;

    while (i < in.size()) {
        if (in[i] != '$') {
            result += in[i++];
            continue;
        }

        // Look for "$NAME" or "${NAME}"
        const bool braced = i + 1 < in.size() && in[i + 1] == '{';
        size_t start = i + (braced ? 2 : 1);
        size_t end = start;

        while (end < in.size() &&
               (std::isalnum(static_cast<unsigned char>(in[end])) ||
                in[end] == '_')) {
            end++;
        }

        if (end == start || (braced && (end >= in.size() || in[end] != '}'))) {
            if (error) {
                *error = "bad variable reference in \"" + in + "\"";
            }
            return false;
        }

        const std::string name = in.substr(start, end - start);
        const char* value = std::getenv(name.c_str());
        if (value == nullptr) {
            if (error) {
                *error = "environment variable " + name + " is not set";
            }
            return false;
        }
        result += value;
        i = end + (braced ? 1 : 0);
    }
    *out = result;
    return true;
}

bool ParseClusterConfig(const std::string& text, ClusterConfig* out,
                        std::string* error) {
    ClusterConfig cfg;
    bool have_controller = false;
    std::set<int32_t> broker_ids;
    std::istringstream lines(text);
    std::string line;

    int n = 0;
    while (std::getline(lines, line)) {
        n++;
        std::vector<std::string> w = Words(line);
        if (w.empty()) continue;

        // expand environment vars in every value (not the keyword)
        for (size_t i = 1; i < w.size(); i++) {
            std::string expanded;
            std::string why;
            if (!ExpandEnv(w[i], &expanded, &why)) {
                if (error) {
                    *error = At(n, why);
                }
                return false;
            }
            w[i] = expanded;
        }

        const std::string& kind = w[0];

        if (kind == "controller") {
            if (w.size() != 3) {
                if (error) {
                    *error = At(n, "expected: controller <host> <port>");
                }
                return false;
            }
            if (have_controller) {
                if (error) {
                    *error = At(n, "more than one controller");
                }
                return false;
            }
            cfg.controller.host = w[1];
            if (!ParsePort(w[2], &cfg.controller.port)) {
                if (error) {
                    *error = At(n, "bad port \"" + w[2] + "\"");
                }
                return false;
            }
            have_controller = true;
        } else if (kind == "broker") {
            NodeAddress b;
            if (w.size() != 4) {
                if (error) {
                    *error = At(n, "expected: broker <id> <host> <port>");
                }
                return false;
            }
            if (!ParseNumber(w[1], &b.id) || b.id < 1) {
                if (error) {
                    *error =
                        At(n, "broker id must be a positive number, got \"" +
                                  w[1] + "\"");
                }
                return false;
            }
            if (!broker_ids.insert(b.id).second) {
                if (error) {
                    *error = At(n, "broker id " + w[1] + " appears twice");
                }
                return false;
            }
            b.host = w[2];
            if (!ParsePort(w[3], &b.port)) {
                if (error) {
                    *error = At(n, "bad port \"" + w[3] + "\"");
                }
                return false;
            }
            cfg.brokers.push_back(b);
        } else if (kind == "data_dir" || kind == "topics") {
            if (w.size() != 2) {
                if (error) {
                    *error = At(n, "expected: " + kind + " <path>");
                }
                return false;
            }
            (kind == "data_dir" ? cfg.data_dir : cfg.topics_file) = w[1];
        } else if (kind == "set") {
            if (w.size() != 3) {
                if (error) {
                    *error = At(n, "expected: set <key> <value>");
                }
                return false;
            }
            cfg.settings[w[1]] = w[2];
        } else {
            if (error) {
                *error = At(n, "unknown keyword \"" + kind + "\"");
            }
            return false;
        }
    }

    if (!have_controller) {
        if (error) {
            *error = "no controller line";
        }
        return false;
    }
    if (cfg.brokers.empty()) {
        if (error) {
            *error = "no broker lines";
        }
        return false;
    }
    if (cfg.data_dir.empty()) {
        if (error) {
            *error = "no data_dir line";
        }
        return false;
    }
    if (cfg.topics_file.empty()) {
        if (error) {
            *error = "no topics line";
        }
        return false;
    }

    std::sort(
        cfg.brokers.begin(), cfg.brokers.end(),
        [](const NodeAddress& a, const NodeAddress& b) { return a.id < b.id; });
    *out = std::move(cfg);
    return true;
}

bool ParseTopics(const std::string& text, std::vector<TopicConfig>* out,
                 std::string* error) {
    std::vector<TopicConfig> topics;
    std::set<std::string> names;

    std::istringstream lines(text);
    std::string line;
    int n = 0;
    while (std::getline(lines, line)) {
        ++n;
        const std::vector<std::string> w = Words(line);
        if (w.empty()) continue;

        if (w.size() != 3) {
            if (error) {
                *error =
                    At(n, "expected: <name> <partitions> <replication_factor>");
            }
            return false;
        }
        TopicConfig t;
        t.name = w[0];
        if (!ValidTopicName(t.name)) {
            if (error) {
                *error =
                    At(n, "bad topic name \"" + t.name +
                              "\" (use letters, digits, '.', '_' and '-')");
            }
            return false;
        }
        if (!names.insert(t.name).second) {
            if (error) {
                *error = At(n, "topic " + t.name + " appears twice");
            }
            return false;
        }
        if (!ParseNumber(w[1], &t.partitions) || t.partitions < 1 ||
            t.partitions > 10000) {
            if (error) {
                *error = At(
                    n, "partitions must be 1 to 10000, got \"" + w[1] + "\"");
            }
            return false;
        }
        if (!ParseNumber(w[2], &t.replication_factor) ||
            t.replication_factor < 1) {
            if (error)
                *error = At(n, "replication factor must be at least 1, got \"" +
                                   w[2] + "\"");
            return false;
        }
        topics.push_back(t);
    }

    *out = std::move(topics);
    return true;
}

bool LoadClusterConfig(const std::string& path, ClusterConfig* out,
                       std::string* error) {
    namespace fs = std::filesystem;

    std::string text;
    if (!ReadFile(path, &text)) {
        if (error) {
            *error = "cannot read " + path;
        }
        return false;
    }
    ClusterConfig cfg;
    std::string why;
    if (!ParseClusterConfig(text, &cfg, &why)) {
        if (error) {
            *error = path + ": " + why;
        }
        return false;
    }

    // A relative topics path is relative to the config file, not to the
    // directory the program happens to be started from.
    fs::path topics_path(cfg.topics_file);
    if (topics_path.is_relative())
        topics_path = fs::path(path).parent_path() / topics_path;
    cfg.topics_file = topics_path.string();

    std::string topics_text;
    if (!ReadFile(cfg.topics_file, &topics_text)) {
        if (error) {
            *error = "cannot read topics file " + cfg.topics_file;
        }
        return false;
    }
    if (!ParseTopics(topics_text, &cfg.topics, &why)) {
        if (error) {
            *error = cfg.topics_file + ": " + why;
        }
        return false;
    }

    // Each copy of a partition must live on a different broker.
    for (const TopicConfig& t : cfg.topics) {
        if (static_cast<size_t>(t.replication_factor) > cfg.brokers.size()) {
            if (error) {
                *error = cfg.topics_file + ": topic " + t.name +
                         " has replication factor " +
                         std::to_string(t.replication_factor) +
                         " but there are only " +
                         std::to_string(cfg.brokers.size()) + " brokers";
            }
            return false;
        }
    }

    *out = std::move(cfg);
    return true;
}

const NodeAddress* ClusterConfig::FindBroker(int32_t id) const {
    for (const NodeAddress& b : brokers) {
        if (b.id == id) return &b;
    }
    return nullptr;
}

const TopicConfig* ClusterConfig::FindTopic(const std::string& name) const {
    for (const TopicConfig& t : topics) {
        if (t.name == name) return &t;
    }
    return nullptr;
}

std::string ClusterConfig::BrokerDataDir(int32_t id) const {
    return (std::filesystem::path(data_dir) / ("broker-" + std::to_string(id)))
        .string();
}

std::string ClusterConfig::PartitionDir(int32_t id, const std::string& topic,
                                        int32_t partition) const {
    return (std::filesystem::path(BrokerDataDir(id)) /
            (topic + "-" + std::to_string(partition)))
        .string();
}

bool ClusterConfig::GetInt(const std::string& key, int64_t fallback,
                           int64_t* out, std::string* error) const {
    const auto it = settings.find(key);
    if (it == settings.end()) {
        *out = fallback;
        return true;
    }
    if (!ParseNumber(it->second, out)) {
        if (error) {
            *error = "setting " + key + " must be a whole number, got \"" +
                     it->second + "\"";
        }
        return false;
    }
    return true;
}

bool ClusterConfig::GetBool(const std::string& key, bool fallback, bool* out,
                            std::string* error) const {
    const auto it = settings.find(key);
    if (it == settings.end()) {
        *out = fallback;
        return true;
    }
    std::string v = it->second;
    std::transform(v.begin(), v.end(), v.begin(), [](unsigned char c) {
        return static_cast<char>(std::tolower(c));
    });
    if (v == "true" || v == "1" || v == "yes" || v == "on") {
        *out = true;
    } else if (v == "false" || v == "0" || v == "no" || v == "off") {
        *out = false;
    } else {
        if (error) {
            *error = "setting " + key + " must be true or false, got \"" +
                     it->second + "\"";
        }
        return false;
    }
    return true;
}

bool ClusterConfig::GetMillis(const std::string& key,
                              std::chrono::milliseconds fallback,
                              std::chrono::milliseconds* out,
                              std::string* error) const {
    int64_t ms = 0;
    if (!GetInt(key, fallback.count(), &ms, error)) return false;
    if (ms < 0) {
        if (error) {
            *error = "setting " + key + " must not be negative";
        }
        return false;
    }
    *out = std::chrono::milliseconds(ms);
    return true;
}

uint32_t ConfigFingerprint(const ClusterConfig& config) {
    // Lambda for getting standardized config string
    std::string text;
    auto node = [&text](const char* type, const NodeAddress& n) {
        text += std::string(type) + " " + std::to_string(n.id) + " " + n.host +
                " " + std::to_string(n.port) + "\n";
    };

    node("controller", config.controller);
    for (const NodeAddress& b : config.brokers) {
        node("broker", b);
    }

    // Almost went overboard trying to configure topics to work with the above
    // lambda - this is much easier.
    for (const TopicConfig& t : config.topics) {
        text += "topic " + t.name + " " + std::to_string(t.partitions) + " " +
                std::to_string(t.replication_factor) + "\n";
    }

    return Fnv1a32(text);
}

}  // namespace tributary
