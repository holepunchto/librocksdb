add_test_executables(
  approximate-size.c
  blob-direct-write.c
  block-cache.c
  column-family-property-get.c
  column-family-write-buffer-size.c
  compact.c
  compact-range.c
  compact-range-blobs.c
  create-folders-recursively.c
  current-wal-file.c
  delete-range.c
  delete-range-and-end.c
  iterate-prefix.c
  iterate-sync.c
  open-close.c
  open-close-immediately.c
  open-close-sync.c
  open-locked.c
  periodic-compaction.c
  property-get.c
  read-only-wal-filter.c
  status-null-state.cc
  ttl.c
  write-flush.c
  write-read.c
  write-read-snapshot.c
  write-read-sync.c
  write-sync.c
  LINK
    rocksdb::<TYPE>
)

target_compile_features(
  status-null-state
  PRIVATE
    cxx_std_20
)

target_include_directories(
  status-null-state
  PRIVATE
    ${rocksdb_dir}
    ${rocksdb_dir}/include
)

set(BENCH OFF CACHE BOOL "Build the benchmarks")

if(BENCH)
  add_subdirectory(bench)
endif()
