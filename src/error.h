#pragma once

#include <rocksdb/status.h>
#include <string.h>

static inline char *
rocksdb__error(const rocksdb::Status &status) {
  const char *state = status.getState();
  return strdup(state ? state : status.ToString().c_str());
}
