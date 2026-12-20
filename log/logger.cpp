#include <cmw/log/logger.h>
#include <cmw/log/logstream.h>

#include <cstdarg>
#include <cstdio>
#include <stdexcept>
#include <unistd.h>

namespace hnu {
namespace cmw {
namespace logger {

const char* Logger::s_level[LOG_COUNT] = {"DEBUG", "INFO", "WARN", "ERROR", "FATAL"};

Logger::Logger() = default;
Logger::~Logger() { close(); }

void Logger::open(const std::string& filename) {
    std::lock_guard<std::mutex> lock(mutex_);
    std::ofstream next(filename, std::ios::app | std::ios::ate);
    if (!next) throw std::logic_error("open log file failed: " + filename);
    m_filename = filename;
    m_fout.swap(next);
    m_len = m_fout.tellp();
}

void Logger::close() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (m_fout.is_open()) m_fout.close();
}

void Logger::log(Level level, const char* file, int line, const char* format, ...) {
    if (level < LOG_DEBUG || level >= LOG_COUNT || level < m_level.load()) return;

    // Formatting uses only per-call storage. Serialize complete records, not fragments.
    const std::time_t ticks = std::time(nullptr);
    std::tm now{};
    char timestamp[32]{};
    if (!localtime_r(&ticks, &now) ||
        !std::strftime(timestamp, sizeof(timestamp), "%Y-%m-%d %H:%M:%S", &now)) return;

    va_list args;
    va_start(args, format);
    const int len = std::vsnprintf(nullptr, 0, format, args);
    va_end(args);
    if (len < 0) return;
    std::string content(static_cast<size_t>(len) + 1, '\0');
    va_start(args, format);
    std::vsnprintf(&content[0], content.size(), format, args);
    va_end(args);
    content.resize(len);
    std::ostringstream stream;
    stream << timestamp << ' ' << s_level[level] << ' ' << file << ':' << line
           << ' ' << content << '\n';
    const auto record = stream.str();

    std::lock_guard<std::mutex> lock(mutex_);
    if (m_console) std::cout << record << std::flush;
    if (!m_fout.is_open()) return;
    m_fout << record << std::flush;
    if (!m_fout) return;
    m_len += record.size();
    if (m_max > 0 && m_len >= m_max) RotateLocked(now);
}

void Logger::max(int bytes) {
    std::lock_guard<std::mutex> lock(mutex_);
    m_max = bytes;
}

void Logger::level(int level) { m_level.store(level); }

void Logger::console(bool enabled) {
    std::lock_guard<std::mutex> lock(mutex_);
    m_console = enabled;
}

void Logger::RotateLocked(const std::tm& now) {
    char suffix[32]{};
    if (!std::strftime(suffix, sizeof(suffix), ".%Y-%m-%d_%H-%M-%S", &now)) return;
    const std::string base = m_filename + suffix;
    std::string archive = base;
    // A busy process can fill several files within one second.
    for (unsigned i = 1; ::access(archive.c_str(), F_OK) == 0; ++i) {
        archive = base + "." + std::to_string(i);
    }
    // Keep the open stream usable even if the directory cannot be written.
    if (std::rename(m_filename.c_str(), archive.c_str()) != 0) return;
    std::ofstream next(m_filename, std::ios::app);
    if (!next) {
        std::rename(archive.c_str(), m_filename.c_str());
        return;
    }
    m_fout.swap(next);
    m_len = 0;
}

LogStream Logger::logStream(Level level, const char* file, int line) {
    return LogStream(level, file, line);
}

}  // namespace logger
}  // namespace cmw
}  // namespace hnu
