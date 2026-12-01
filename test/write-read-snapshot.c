#include <assert.h>
#include <stdbool.h>
#include <string.h>
#include <uv.h>

#include <rocksdb.h>

static uv_loop_t *loop;
static rocksdb_column_family_t *family;

static rocksdb_t db;
static rocksdb_snapshot_t snapshot;

static void
on_close(rocksdb_close_t *req, int status) {
  assert(status == 0);

  assert(req->error == NULL);

  rocksdb_close_cleanup(req);
}

static void
on_second_read(rocksdb_read_batch_t *req, int status) {
  int e;

  assert(status == 0);

  assert(req->len == 1);

  assert(strcmp(req->reads[0].value.data, "earth") == 0);

  rocksdb_snapshot_destroy(&snapshot);

  e = rocksdb_column_family_destroy(&db, family);
  assert(e == 0);

  static rocksdb_close_t close;
  e = rocksdb_close(&db, &close, NULL, on_close);
  assert(e == 0);

  rocksdb_read_cleanup(req);
}

static void
on_first_read(rocksdb_read_batch_t *req, int status) {
  int e;

  assert(status == 0);

  assert(req->len == 1);

  assert(strcmp(req->reads[0].value.data, "world") == 0);

  static rocksdb_read_t read;
  read.type = rocksdb_get;
  read.column_family = family;
  read.key = rocksdb_slice_init("hello", 5);
  read.value = rocksdb_slice_empty();

  static rocksdb_read_batch_t batch;
  e = rocksdb_read(&db, &batch, &read, 1, NULL, on_second_read);
  assert(e == 0);

  rocksdb_read_cleanup(req);
}

static void
on_second_write(rocksdb_write_batch_t *req, int status) {
  int e;

  assert(status == 0);

  assert(req->error == NULL);

  static rocksdb_read_t read;
  read.type = rocksdb_get;
  read.column_family = family;
  read.key = rocksdb_slice_init("hello", 5);
  read.value = rocksdb_slice_empty();

  rocksdb_read_options_t options;
  rocksdb_read_options_init(&options);
  options.snapshot = &snapshot;

  static rocksdb_read_batch_t batch;
  e = rocksdb_read(&db, &batch, &read, 1, &options, on_first_read);
  assert(e == 0);

  rocksdb_write_cleanup(req);
}

static void
on_first_write(rocksdb_write_batch_t *req, int status) {
  int e;

  assert(status == 0);

  assert(req->error == NULL);

  e = rocksdb_snapshot_create(&db, &snapshot);
  assert(e == 0);

  static rocksdb_write_t write;
  write.type = rocksdb_put;
  write.column_family = family;
  write.key = rocksdb_slice_init("hello", 5);
  write.value = rocksdb_slice_init("earth", 6);

  static rocksdb_write_batch_t batch;
  e = rocksdb_write(&db, &batch, &write, 1, NULL, on_second_write);
  assert(e == 0);

  rocksdb_write_cleanup(req);
}

static void
on_open(rocksdb_open_t *req, int status) {
  int e;

  assert(status == 0);

  assert(req->error == NULL);

  static rocksdb_write_t write;
  write.type = rocksdb_put;
  write.column_family = family;
  write.key = rocksdb_slice_init("hello", 5);
  write.value = rocksdb_slice_init("world", 6);

  static rocksdb_write_batch_t batch;
  e = rocksdb_write(&db, &batch, &write, 1, NULL, on_first_write);
  assert(e == 0);

  rocksdb_open_cleanup(req);
}

int
main() {
  int e;

  loop = uv_default_loop();

  rocksdb_options_t options;
  rocksdb_options_init(&options);
  options.create_if_missing = true;

  rocksdb_column_family_descriptor_t descriptor = rocksdb_column_family_descriptor("default", NULL);

  static rocksdb_open_t open;
  e = rocksdb_open(loop, &db, &open, "test/fixtures/write-read-snapshot.db", &options, &descriptor, &family, 1, NULL, on_open);
  assert(e == 0);

  e = uv_run(loop, UV_RUN_DEFAULT);
  assert(e == 0);
}
