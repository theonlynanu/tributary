/**
 * Minimal CLI parsing for applications.
 *
 * "--name value" pairs, and "--flag".
 */
#pragma once

#include <map>
#include <string>
namespace tributary {

class Args {
   public:
    Args(int argc, char** argv) {
        for (int i = 1; i < argc; i++) {
            const std::string a = argv[i];

            if (a.rfind("--", 0) != 0) {
                bad_ = a;
                continue;
            }

            if (i + 1 < argc && std::string(argv[i + 1]).rfind("--", 0) != 0) {
                i++;
                values_[a] = argv[i];
            } else {
                values_[a] = "";
            }
        }
    }

    /**
     * Whether 'name' was given in arguments.
     */
    bool Has(const std::string& name) const { return values_.count(name) != 0; }

    /**
     * Gets the value of 'name', or returns fallback if not given.
     */
    std::string Get(const std::string& name,
                    const std::string& fallback = "") const {
        const auto it = values_.find(name);
        return it == values_.end() ? fallback : it->second;
    }

    /**
     * Puts the value of 'name' in *out, or fallback if not given.
     *
     * Returns false if given but is not 1.
     */
    bool GetInt(const std::string& name, int64_t fallback, int64_t* out) const {
        const auto it = values_.find(name);

        if (it == values_.end()) {
            *out = fallback;
            return true;
        }

        try {
            size_t used = 0;
            *out = std::stoll(it->second, &used);
            return used == it->second.size();
        } catch (...) {
            return false;
        }
    }

    const std::string& unexpected() const { return bad_; }

   private:
    std::map<std::string, std::string> values_;
    std::string bad_;
};

}  // namespace tributary
