#include <assert.h>
#include <stdbool.h>
#include <string.h>
#include <uv.h>

#include "../include/rocksdb.h"

int
main() {
  int e;

  uv_loop_t *loop = uv_default_loop();

  rocksdb_t db;
  rocksdb_column_family_t *family;

  rocksdb_options_t options;
  rocksdb_options_init(&options, 9);
  options.create_if_missing = true;

  rocksdb_column_family_descriptor_t descriptor = rocksdb_column_family_descriptor("default", NULL);

  rocksdb_open_t open;
  e = rocksdb_open(loop, &db, &open, "test/fixtures/write-sync.db", &options, &descriptor, &family, 1, NULL, NULL);
  assert(e == 0);
  assert(open.error == NULL);
  rocksdb_open_cleanup(&open);

  rocksdb_write_options_t write_options;
  rocksdb_write_options_init(&write_options, 1);
  write_options.sync = true;

  rocksdb_write_t writes[1];
  writes[0].type = rocksdb_put;
  writes[0].column_family = family;
  writes[0].key = rocksdb_slice_init("hello", 5);
  writes[0].value = rocksdb_slice_init("world", 5);

  rocksdb_write_batch_t write_batch;
  e = rocksdb_write(&db, &write_batch, writes, 1, &write_options, NULL);
  assert(e == 0);
  assert(write_batch.error == NULL);
  rocksdb_write_cleanup(&write_batch);

  // the value is readable once the synced write has returned
  rocksdb_read_t reads[1];
  reads[0].type = rocksdb_get;
  reads[0].column_family = family;
  reads[0].key = rocksdb_slice_init("hello", 5);

  rocksdb_read_batch_t read_batch;
  e = rocksdb_read(&db, &read_batch, reads, 1, NULL, NULL);
  assert(e == 0);
  assert(read_batch.errors[0] == NULL);
  assert(reads[0].value.len == 5);
  assert(memcmp(reads[0].value.data, "world", 5) == 0);
  rocksdb_read_cleanup(&read_batch);

  // a caller on the previous version has no sync field to read
  rocksdb_write_options_t old_write_options;
  rocksdb_write_options_init(&old_write_options, 0);

  writes[0].key = rocksdb_slice_init("hello", 5);
  writes[0].value = rocksdb_slice_init("earth", 5);

  rocksdb_write_batch_t old_write_batch;
  e = rocksdb_write(&db, &old_write_batch, writes, 1, &old_write_options, NULL);
  assert(e == 0);
  assert(old_write_batch.error == NULL);
  rocksdb_write_cleanup(&old_write_batch);

  e = rocksdb_column_family_destroy(&db, family);
  assert(e == 0);

  rocksdb_close_t close;
  e = rocksdb_close(&db, &close, NULL, NULL);
  assert(e == 0);
  assert(close.error == NULL);
  rocksdb_close_cleanup(&close);

  e = uv_run(loop, UV_RUN_DEFAULT);
  assert(e == 0);
}
