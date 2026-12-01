#include <assert.h>
#include <stdbool.h>
#include <uv.h>

#include <rocksdb.h>

int
main() {
  int e;

  uv_loop_t *loop = uv_default_loop();

  rocksdb_options_t options;
  rocksdb_options_init(&options);
  options.create_if_missing = true;

  rocksdb_column_family_descriptor_t descriptor = rocksdb_column_family_descriptor("default", NULL);

  rocksdb_t db;
  rocksdb_column_family_t *family;

  rocksdb_open_t open;
  e = rocksdb_open(loop, &db, &open, "test/fixtures/open-locked.db", &options, &descriptor, &family, 1, NULL, NULL);
  assert(e == 0);
  assert(open.error == NULL);
  rocksdb_open_cleanup(&open);

  // Fails on the lock held by the first open.
  {
    rocksdb_t db;
    rocksdb_column_family_t *family;

    rocksdb_open_t open;
    e = rocksdb_open(loop, &db, &open, "test/fixtures/open-locked.db", &options, &descriptor, &family, 1, NULL, NULL);
    assert(e == 0);
    assert(open.error != NULL);
    rocksdb_open_cleanup(&open);
  }

  e = rocksdb_column_family_destroy(&db, family);
  assert(e == 0);

  rocksdb_close_t close;
  e = rocksdb_close(&db, &close, NULL, NULL);
  assert(e == 0);
  assert(close.error == NULL);
  rocksdb_close_cleanup(&close);
}
