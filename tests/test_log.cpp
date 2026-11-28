#include <cstdint>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "common/log.h"
#include "test.h"
#include "test_util.h"

namespace tributary {
namespace {

std::vector<std::string> read_lines(const std::string& path) {
    const std::vector<uint8_t> bytes = ReadFileBytes(path);
    std::istringstream in(std::string(bytes.begin(), bytes.end()));
    std::vector<std::string> lines;
    std::string line;
    while (std::getline(in, line)) lines.push_back(line);
    return lines;
}

bool contains(const std::string& haystack, const std::string& needle) {
    const bool found = haystack.find(needle) != std::string::npos;
    if (!found)
        std::cout << "  \"" << haystack << "\" lacks \"" << needle << "\"\n";
    return found;
}

void test_entry_format() {
    TempDir dir;
    CHECK(InitLogging("broker-2", dir.file("b.log")));

    const size_t bytes_removed = 37;
    LogInfo("recovery_truncated", {{"topic", "orders"},
                                   {"partition", 2},
                                   {"bytes_removed", bytes_removed},
                                   {"offset", int64_t{-1}},
                                   {"clean", false},
                                   {"ratio", 0.5}});

    // Visible immediately: no flush or close needed (see log.h).
    const std::vector<std::string> lines = read_lines(dir.file("b.log"));
    CHECK_EQ(lines.size(), size_t{1});
    if (lines.size() == 1) {
        const std::string& l = lines[0];
        CHECK(l.front() == '{' && l.back() == '}');
        CHECK(contains(l, "{\"ts_us\":"));
        CHECK(contains(l, "\"node\":\"broker-2\""));
        CHECK(contains(l, "\"level\":\"info\""));
        CHECK(contains(l, "\"event\":\"recovery_truncated\""));
        CHECK(contains(l, "\"topic\":\"orders\""));
        CHECK(contains(l, "\"partition\":2"));
        CHECK(contains(l, "\"bytes_removed\":37"));
        CHECK(contains(l, "\"offset\":-1"));
        CHECK(contains(l, "\"clean\":false"));
        CHECK(contains(l, "\"ratio\":0.5"));
    }
    ShutdownLogging();
}

void test_json_escaping() {
    CHECK_EQ(JsonQuote("plain"), std::string("\"plain\""));
    CHECK_EQ(JsonQuote("say \"hi\""), std::string("\"say \\\"hi\\\"\""));
    CHECK_EQ(JsonQuote("a\\b"), std::string("\"a\\\\b\""));
    CHECK_EQ(JsonQuote("line1\nline2\t!"),
             std::string("\"line1\\nline2\\t!\""));
    CHECK_EQ(JsonQuote(std::string("\x01", 1)), std::string("\"\\u0001\""));

    // A value with a newline must not split the entry across two lines.
    TempDir dir;
    InitLogging("n", dir.file("x.log"));
    LogError("bad_input", {{"text", "first\nsecond"}});
    CHECK_EQ(read_lines(dir.file("x.log")).size(), size_t{1});
    ShutdownLogging();
}

void test_level_filter() {
    TempDir dir;
    InitLogging("n", dir.file("x.log"), LogLevel::kWarn);
    LogDebug("d");
    LogInfo("i");
    LogWarn("w");
    LogError("e");
    const std::vector<std::string> lines = read_lines(dir.file("x.log"));
    CHECK_EQ(lines.size(), size_t{2});
    if (lines.size() == 2) {
        CHECK(contains(lines[0], "\"event\":\"w\""));
        CHECK(contains(lines[1], "\"event\":\"e\""));
    }
    ShutdownLogging();
}

void test_appends_to_existing_file() {
    TempDir dir;
    InitLogging("first-run", dir.file("x.log"));
    LogInfo("a");
    InitLogging("second-run", dir.file("x.log"));  // a restarted broker
    LogInfo("b");
    const std::vector<std::string> lines = read_lines(dir.file("x.log"));
    CHECK_EQ(lines.size(), size_t{2});
    if (lines.size() == 2) CHECK(contains(lines[1], "second-run"));
    ShutdownLogging();
}

void test_many_threads_never_interleave() {
    TempDir dir;
    InitLogging("n", dir.file("x.log"));
    constexpr int kThreads = 8;
    constexpr int kPerThread = 500;

    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([t] {
            for (int i = 0; i < kPerThread; ++i) {
                LogInfo(
                    "tick",
                    {{"thread", t}, {"i", i}, {"pad", std::string(100, 'x')}});
            }
        });
    }
    for (std::thread& th : threads) th.join();

    const std::vector<std::string> lines = read_lines(dir.file("x.log"));
    CHECK_EQ(lines.size(), size_t{kThreads * kPerThread});
    int malformed = 0;
    for (const std::string& l : lines) {
        if (l.empty() || l.front() != '{' || l.back() != '}' ||
            l.find("\"event\":\"tick\"") == std::string::npos) {
            ++malformed;
        }
    }
    CHECK_EQ(malformed, 0);
    ShutdownLogging();
}

void test_bad_path_falls_back_to_stderr() {
    TempDir dir;
    CHECK(!InitLogging("n", dir.file("missing-dir/x.log")));
    LogInfo("still_works");  // goes to standard error; must not crash
    ShutdownLogging();
}

}  // namespace
}  // namespace tributary

int main() {
    tributary::test_entry_format();
    tributary::test_json_escaping();
    tributary::test_level_filter();
    tributary::test_appends_to_existing_file();
    tributary::test_many_threads_never_interleave();
    tributary::test_bad_path_falls_back_to_stderr();
    return tributary::ReportResults();
}
