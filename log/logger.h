#ifndef CMW_LOG_LOGGER_H_
#define CMW_LOG_LOGGER_H_

#include <atomic>
#include <ctime>
#include <fstream>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>

#include <cmw/common/macros.h>

using std::string;
using std::ostringstream;
using std::ofstream;

namespace hnu {
namespace cmw {
namespace logger {

class LogStream;

class Logger {
 public:
    enum Level { LOG_DEBUG = 0, LOG_INFO, LOG_WARN, LOG_ERROR, LOG_FATAL, LOG_COUNT };

    void open(const std::string& filename);
    void close();
    void log(Level level, const char* file, int line, const char* format, ...);
    void max(int bytes);
    void level(int level);
    void console(bool console);

    template <typename T>
    Logger& operator<<(const T& msg) {
        std::lock_guard<std::mutex> lock(mutex_);
        m_stream << msg;
        return *this;
    }

    LogStream logStream(Level level, const char* file, int line);

 private:
    ~Logger();
    void RotateLocked(const std::tm& now);

    std::mutex mutex_;
    std::string m_filename;
    std::ofstream m_fout;
    std::ostringstream m_stream;
    int m_max = 0;
    std::streamoff m_len = 0;
    std::atomic<int> m_level{LOG_DEBUG};
    bool m_console = true;
    static const char* s_level[LOG_COUNT];
    DECLARE_SINGLETON(Logger)
};

}  // namespace logger
}  // namespace cmw
}  // namespace hnu

#endif
