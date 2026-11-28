/**
 * Structured event logging.
 *
 * Each log entry is a line of JSON, experiment scripts and trace viewing can
 * read the logs of each node and merge them by time.
 *
 * format:
 *  {
        "ts_us": 123456789,
        "node": "broker_2",
        "level": "info",
        "event": "leader_elected",
        "topic": "orders",
        "partition": 2,
        "epoch": 5
    }
 *
 * This does not assume clock synchronization, so cross-machine ordering
 * within a few milliseconds should be treated as approximations.
 *
 * Thread-safe, since each entry is written with a single write() call, meaning
 * a line reaches the kernel the moment Log returns
 */
#pragma once

#include <initializer_list>
#include <string>
#include <string_view>
#include <type_traits>
namespace tributary {

/**
 * Logging level.
 */
enum class LogLevel { kDebug = 0, kInfo = 1, kWarn = 2, kError = 3 };

/**
 * A single key/value pair in a log entry. Value is stored already formatted for
 * JSON (quoted & escaped string, number, or boolean).
 */
class LogField {
   public:
    // Constructors
    LogField(const char* key, std::string_view value);
    LogField(const char* key, const std::string& value)
        : LogField(key, std::string_view(value)) {}
    LogField(const char* key, const char* value)
        : LogField(key, std::string_view(value)) {}
    LogField(const char* key, bool value);
    LogField(const char* key, double value);

    /**
     * For any integer type, but not booleans or doubles.
     *
     * C++20 would allow concepts via:
     *  template <std::integral T> requires (!std::same_as<T, bool>)
     */
    template <typename T, typename std::enable_if<std::is_integral_v<T> &&
                                                      !std::is_same_v<T, bool>,
                                                  int>::type = 0>
    LogField(const char* key, T value)
        : key_(key),
          json_(std::is_signed_v<T>
                    ? std::to_string(static_cast<long long>(value))
                    : std::to_string(static_cast<unsigned long long>(value))) {}

    const char* key() const { return key_; }
    const std::string& json() const { return json_; }

   private:
    const char* key_;
    std::string json_;
};

/**
 * Sets this process's node name (e.g. "broker_2") and where entries goes
 * (appended to file_path or to stderr if empty). Entries below min_level are
 * dropped.
 *
 * Can be called again to redirect logging. Returns false if the file can't be
 * opened. Logging then goes to stderr.
 */
bool InitLogging(const std::string& node, const std::string& file_path,
                 LogLevel min_level = LogLevel::kInfo);

/**
 * Closes the log file, if any, then goes back to stderr.
 */
void ShutdownLogging();

void Log(LogLevel level, std::string_view event,
         std::initializer_list<LogField> fields = {});

inline void LogDebug(std::string_view event,
                     std::initializer_list<LogField> fields = {}) {
    Log(LogLevel::kDebug, event, fields);
}
inline void LogInfo(std::string_view event,
                    std::initializer_list<LogField> fields = {}) {
    Log(LogLevel::kInfo, event, fields);
}
inline void LogWarn(std::string_view event,
                    std::initializer_list<LogField> fields = {}) {
    Log(LogLevel::kWarn, event, fields);
}
inline void LogError(std::string_view event,
                     std::initializer_list<LogField> fields = {}) {
    Log(LogLevel::kError, event, fields);
}

/**
 * Escapes string as JSON string with quotes included. Mostly for tests.
 */
std::string JsonQuote(std::string_view s);

}  // namespace tributary
