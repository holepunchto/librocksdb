#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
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

  rocksdb_column_family_options_t family_options;
  rocksdb_column_family_options_init(&family_options, 7);
  family_options.periodic_compaction_seconds = 7 * 24 * 60 * 60;

  rocksdb_column_family_descriptor_t descriptor = rocksdb_column_family_descriptor("default", &family_options);

  rocksdb_open_t open;
  e = rocksdb_open(loop, &db, &open, "test/fixtures/periodic-compaction.db", &options, &descriptor, &family, 1, NULL, NULL);
  assert(e == 0);
  assert(open.error == NULL);
  rocksdb_open_cleanup(&open);

  rocksdb_write_t writes[1];
  writes[0].type = rocksdb_put;
  writes[0].column_family = family;
  writes[0].key = rocksdb_slice_init("hello", 5);
  writes[0].value = rocksdb_slice_init("world", 5);

  rocksdb_write_batch_t write_batch;
  e = rocksdb_write(&db, &write_batch, writes, 1, NULL, NULL);
  assert(e == 0);
  assert(write_batch.error == NULL);
  rocksdb_write_cleanup(&write_batch);

  rocksdb_flush_t flush;
  e = rocksdb_flush(&db, &flush, family, NULL, NULL);
  assert(e == 0);
  assert(flush.error == NULL);
  rocksdb_flush_cleanup(&flush);

  e = rocksdb_column_family_destroy(&db, family);
  assert(e == 0);

  rocksdb_close_t close;
  e = rocksdb_close(&db, &close, NULL, NULL);
  assert(e == 0);
  assert(close.error == NULL);
  rocksdb_close_cleanup(&close);

  e = uv_run(loop, UV_RUN_DEFAULT);
  assert(e == 0);

  // RocksDB logs the sanitized options, which is where the effective value of
  // periodic_compaction_seconds shows up. Without it being set, level
  // compaction without a compaction filter resolves it to 0.
  FILE *log = fopen("test/fixtures/periodic-compaction.db/LOG", "r");
  assert(log != NULL);

  char line[4096];
  bool found = false;

  while (fgets(line, sizeof(line), log)) {
    if (strstr(line, "Options.periodic_compaction_seconds:") == NULL) continue;
    assert(strstr(line, "604800") != NULL);
    found = true;
  }

  fclose(log);
  assert(found);

  // A caller on the previous version does not have the field, so the option
  // must fall back to its default rather than reading past the struct.
  rocksdb_column_family_options_t old_options;
  rocksdb_column_family_options_init(&old_options, 6);

  rocksdb_column_family_descriptor_t old_descriptor = rocksdb_column_family_descriptor("default", &old_options);

  rocksdb_t old_db;
  rocksdb_column_family_t *old_family;

  rocksdb_open_t old_open;
  e = rocksdb_open(loop, &old_db, &old_open, "test/fixtures/periodic-compaction-v6.db", &options, &old_descriptor, &old_family, 1, NULL, NULL);
  assert(e == 0);
  assert(old_open.error == NULL);
  rocksdb_open_cleanup(&old_open);

  e = rocksdb_column_family_destroy(&old_db, old_family);
  assert(e == 0);

  rocksdb_close_t old_close;
  e = rocksdb_close(&old_db, &old_close, NULL, NULL);
  assert(e == 0);
  assert(old_close.error == NULL);
  rocksdb_close_cleanup(&old_close);

  e = uv_run(loop, UV_RUN_DEFAULT);
  assert(e == 0);

  log = fopen("test/fixtures/periodic-compaction-v6.db/LOG", "r");
  assert(log != NULL);

  found = false;

  while (fgets(line, sizeof(line), log)) {
    if (strstr(line, "Options.periodic_compaction_seconds:") == NULL) continue;
    assert(strstr(line, " 0") != NULL);
    found = true;
  }

  fclose(log);
  assert(found);
}
