#include <assert.h>
#include <stdlib.h>
#include <string.h>

#include <rocksdb/status.h>

#include "../src/error.h"

int
main() {
  rocksdb::Status empty = rocksdb::Status::IOError();
  assert(empty.getState() == nullptr);

  char *fallback = rocksdb__error(empty);
  assert(strcmp(fallback, empty.ToString().c_str()) == 0);
  free(fallback);

  rocksdb::Status message = rocksdb::Status::IOError("boom");
  char *unchanged = rocksdb__error(message);
  assert(strcmp(unchanged, "boom") == 0);
  free(unchanged);
}
