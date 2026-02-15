#ifndef WATZDB_SERVICES_COMMON_NULL_LOGGER_H
#define WATZDB_SERVICES_COMMON_NULL_LOGGER_H

#include <libnuraft/nuraft.hxx>

namespace watzdb {

class SimpleStdoutLogger : public nuraft::logger {
public:
    SimpleStdoutLogger() {}
    void put_details(int level, const char* source_file, int line_number, const char* format, ...) override {
        // Do nothing or print to stdout
    }
};

} // namespace watzdb

#endif
