cmake_minimum_required(VERSION 4.0)

find_package(cmake-fetch REQUIRED PATHS node_modules/cmake-fetch)
find_package(cmake-prelude REQUIRED PATHS node_modules/cmake-prelude)
find_package(cmake-test REQUIRED PATHS node_modules/cmake-test)

project(rocksdb LANGUAGES C CXX VERSION 0.0.0)

set(PORTABLE ON CACHE BOOL "Make a portable RocksDB build" FORCE)

set(WITH_TESTS OFF CACHE BOOL "Build the RocksDB test suite" FORCE)

set(WITH_GFLAGS OFF CACHE BOOL "Build RocksDB with gflags support" FORCE)

set(WITH_WINDOWS_UTF8_FILENAMES ON CACHE BOOL "Always use UTF8 for opening files on Windows" FORCE)

set(USE_RTTI OFF CACHE BOOL "Enable RTTI in builds" FORCE)

set(FAIL_ON_WARNINGS OFF CACHE BOOL "Treat compile warnings as errors" FORCE)

set(ROCKSDB_SKIP_THIRDPARTY ON CACHE BOOL "Skip third-party RocksDB integrations" FORCE)

set(ARTIFACT_SUFFIX _facebook) # Ensure that upstream RocksDB targets don't clash

fetch_package("github:libuv/libuv@1.51.0")

fetch_package(
  "github:facebook/rocksdb@11.13.2"
  SOURCE_DIR rocksdb_dir
  PATCHES
    patches/01-android-arm-time.patch
    patches/02-disable-rtti-dynamic-casts.patch
)

# Neuter the C bindings from RocksDB to ensure they don't collide with ours
set_source_files_properties(
  ${rocksdb_dir}/db/c.cc
  TARGET_DIRECTORY rocksdb_facebook
  PROPERTIES
  HEADER_FILE_ONLY ON
)

add_library_targets(
  rocksdb
  HEADERS
    include/rocksdb.h
  FEATURES
    c_std_99
  SOURCES
    src/error.h
    src/fs.h
    src/lock/apple.h
    src/lock/linux.h
    src/lock/win32.h
    src/rocksdb.cc
  LINK
    EMBED
      rocksdb_facebook
    STATIC INTERFACE
      uv_a
    SHARED
      uv
  EXPORT OFF
)

target_include_directories(
  rocksdb_headers
  INTERFACE
    $<TARGET_PROPERTY:uv,INTERFACE_INCLUDE_DIRECTORIES>
)

target_compile_features(
  rocksdb
  PRIVATE
    cxx_std_20
)

target_compile_definitions(
  rocksdb
  PRIVATE
    _GNU_SOURCE
    _FILE_OFFSET_BITS=64
)

if(WIN32)
  target_compile_options(
    rocksdb
    PUBLIC
      /GR-
  )
else()
  target_compile_options(
    rocksdb
    PUBLIC
      -fno-rtti
  )
endif()

add_test_subdirectory(test)
