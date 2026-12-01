#include <assert.h>
#include <stdbool.h>
#include <string.h>
#include <uv.h>

#include <rocksdb.h>

#define PATH "test/fixtures/blob-direct-write.db"

static const char value[] = "a value that is long enough to be stored in a blob file";

static uv_loop_t *loop;

static rocksdb_column_family_descriptor_t
descriptor(void) {
  rocksdb_column_family_options_t family_options;
  rocksdb_column_family_options_init(&family_options);
  family_options.enable_blob_files = true;
  family_options.min_blob_size = 16;
  family_options.enable_blob_direct_write = true;
  family_options.blob_direct_write_partitions = 2;

  return rocksdb_column_family_descriptor("default", &family_options);
}

static void
open_db(rocksdb_t *db, rocksdb_column_family_t **family) {
  int e;

  rocksdb_options_t options;
  rocksdb_options_init(&options);
  options.create_if_missing = true;
  options.allow_concurrent_memtable_write = false;

  rocksdb_column_family_descriptor_t descriptors[] = {descriptor()};

  rocksdb_open_t open;
  e = rocksdb_open(loop, db, &open, PATH, &options, descriptors, family, 1, NULL, NULL);
  assert(e == 0);
  assert(open.error == NULL);
  rocksdb_open_cleanup(&open);
}

static void
close_db(rocksdb_t *db, rocksdb_column_family_t *family) {
  int e;

  e = rocksdb_column_family_destroy(db, family);
  assert(e == 0);

  rocksdb_close_t close;
  e = rocksdb_close(db, &close, NULL, NULL);
  assert(e == 0);
  assert(close.error == NULL);
  rocksdb_close_cleanup(&close);
}

static void
put(rocksdb_t *db, rocksdb_column_family_t *family, const char *key) {
  int e;

  rocksdb_write_t write;
  write.type = rocksdb_put;
  write.column_family = family;
  write.key = rocksdb_slice_init(key, strlen(key));
  write.value = rocksdb_slice_init(value, sizeof(value));

  rocksdb_write_batch_t batch;
  e = rocksdb_write(db, &batch, &write, 1, NULL, NULL);
  assert(e == 0);
  assert(batch.error == NULL);
  rocksdb_write_cleanup(&batch);
}

static void
assert_value(rocksdb_t *db, rocksdb_column_family_t *family, const char *key) {
  int e;

  rocksdb_read_t read;
  read.type = rocksdb_get;
  read.column_family = family;
  read.key = rocksdb_slice_init(key, strlen(key));
  read.value = rocksdb_slice_empty();

  rocksdb_read_batch_t batch;
  e = rocksdb_read(db, &batch, &read, 1, NULL, NULL);
  assert(e == 0);
  assert(batch.errors[0] == NULL);
  assert(read.value.len == sizeof(value));
  assert(memcmp(read.value.data, value, sizeof(value)) == 0);
  rocksdb_slice_destroy(&read.value);
  rocksdb_read_cleanup(&batch);
}

int
main() {
  int e;

  loop = uv_default_loop();

  // Direct writes are refused while concurrent memtable writes are allowed,
  // which is the default.
  {
    rocksdb_t db;
    rocksdb_column_family_t *family;

    rocksdb_options_t options;
    rocksdb_options_init(&options);
    options.create_if_missing = true;

    rocksdb_column_family_descriptor_t descriptors[] = {descriptor()};

    rocksdb_open_t open;
    e = rocksdb_open(loop, &db, &open, PATH, &options, descriptors, &family, 1, NULL, NULL);
    assert(e == 0);
    assert(open.error != NULL);
    rocksdb_open_cleanup(&open);
  }

  rocksdb_t db;
  rocksdb_column_family_t *family;

  open_db(&db, &family);

  put(&db, family, "a");
  put(&db, family, "b");

  assert_value(&db, family, "a");
  assert_value(&db, family, "b");

  close_db(&db, family);

  open_db(&db, &family);

  assert_value(&db, family, "a");
  assert_value(&db, family, "b");

  close_db(&db, family);
}
