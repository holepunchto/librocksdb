#include <memory>
#include <vector>

#include <rocksdb/advanced_options.h>
#include <rocksdb/cache.h>
#include <rocksdb/convenience.h>
#include <rocksdb/db.h>
#include <rocksdb/filter_policy.h>
#include <rocksdb/options.h>
#include <rocksdb/statistics.h>
#include <rocksdb/table.h>
#include <rocksdb/transaction_log.h>
#include <rocksdb/wal_filter.h>
#include <rocksdb/write_batch.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>
#include <uv.h>

#include "../include/rocksdb.h"
#include "fs.h"

#if defined(__APPLE__)
#include "lock/apple.h"
#elif defined(__linux__)
#include "lock/linux.h"
#elif defined(_WIN32)
#include "lock/win32.h"
#endif

using namespace rocksdb;

static_assert(sizeof(Slice) == sizeof(rocksdb_slice_t));

namespace {

static inline WALRecoveryMode
rocksdb__from(rocksdb_wal_recovery_mode_t recovery_mode) {
  switch (recovery_mode) {
  case rocksdb_tolerate_corrupted_tail_records_recovery_mode:
    return WALRecoveryMode::kTolerateCorruptedTailRecords;
  case rocksdb_absolute_consistency_recovery_mode:
    return WALRecoveryMode::kAbsoluteConsistency;
  case rocksdb_point_in_time_recovery_mode:
  default:
    return WALRecoveryMode::kPointInTimeRecovery;
  case rocksdb_skip_any_corrupted_records_recovery_mode:
    return WALRecoveryMode::kSkipAnyCorruptedRecords;
  }
}

static inline StatsLevel
rocksdb__from(rocksdb_stats_level_t stats_level) {
  switch (stats_level) {
  case rocksdb_stats_level_all:
    return StatsLevel::kAll;
  case rocksdb_stats_level_except_time_for_mutex:
    return StatsLevel::kExceptTimeForMutex;
  case rocksdb_stats_level_except_detailed_timers:
    return StatsLevel::kExceptDetailedTimers;
  case rocksdb_stats_level_except_timers:
    return StatsLevel::kExceptTimers;
  case rocksdb_stats_level_disable_all:
    return StatsLevel::kDisableAll;
  case rocksdb_stats_level_except_histogram_or_timers:
  default:
    return StatsLevel::kExceptHistogramOrTimers;
  }
}

static inline rocksdb_stats_level_t
rocksdb__from(StatsLevel stats_level) {
  switch (stats_level) {
  case StatsLevel::kAll:
    return rocksdb_stats_level_all;
  case StatsLevel::kExceptTimeForMutex:
    return rocksdb_stats_level_except_time_for_mutex;
  case StatsLevel::kExceptDetailedTimers:
    return rocksdb_stats_level_except_detailed_timers;
  case StatsLevel::kExceptTimers:
    return rocksdb_stats_level_except_timers;
  case StatsLevel::kDisableAll:
  default:
    return rocksdb_stats_level_disable_all;
  case StatsLevel::kExceptHistogramOrTimers:
    return rocksdb_stats_level_except_histogram_or_timers;
  }
}

static inline CompactionStyle
rocksdb__from(rocksdb_compaction_style_t compaction_style) {
  switch (compaction_style) {
  case rocksdb_level_compaction:
    return CompactionStyle::kCompactionStyleLevel;
  case rocksdb_universal_compaction:
    return CompactionStyle::kCompactionStyleUniversal;
  case rocksdb_fifo_compaction:
    return CompactionStyle::kCompactionStyleFIFO;
  case rocksdb_no_compaction:
  default:
    return CompactionStyle::kCompactionStyleNone;
  }
}

static inline PinningTier
rocksdb__from(rocksdb_pinning_tier_t pinning_tier) {
  switch (pinning_tier) {
  case rocksdb_pin_none:
  default:
    return PinningTier::kNone;
  case rocksdb_pin_flushed_and_similar:
    return PinningTier::kFlushedAndSimilar;
  case rocksdb_pin_all:
    return PinningTier::kAll;
  }
}

static inline BlobGarbageCollectionPolicy
rocksdb__from(rocksdb_blob_garbage_collection_policy_t policy) {
  switch (policy) {
  case rocksdb_default_blob_garbage_collection_policy:
  default:
    return BlobGarbageCollectionPolicy::kUseDefault;
  case rocksdb_force_blob_garbage_collection_policy:
    return BlobGarbageCollectionPolicy::kForce;
  case rocksdb_disable_blob_garbage_collection_policy:
    return BlobGarbageCollectionPolicy::kDisable;
  }
}

static inline BottommostLevelCompaction
rocksdb__from(rocksdb_bottommost_level_compaction_t policy) {
  switch (policy) {
  case rocksdb_default_bottommost_level_compaction:
  default:
    return BottommostLevelCompaction::kIfHaveCompactionFilter;
  case rocksdb_skip_bottommost_level_compaction:
    return BottommostLevelCompaction::kSkip;
  case rocksdb_force_bottommost_level_compaction:
    return BottommostLevelCompaction::kForce;
  case rocksdb_force_optimized_bottommost_level_compaction:
    return BottommostLevelCompaction::kForceOptimized;
  }
}

static inline rocksdb_wal_file_type_t
rocksdb__from(WalFileType type) {
  switch (type) {
  case WalFileType::kArchivedLogFile:
    return rocksdb_wal_file_archived;
  case WalFileType::kAliveLogFile:
  default:
    return rocksdb_wal_file_alive;
  }
}

} // namespace

namespace {

static const rocksdb_options_t rocksdb__default_options = {
  .version = 10,
  .read_only = false,
  .create_if_missing = false,
  .create_missing_column_families = false,
  .max_background_jobs = 2,
  .bytes_per_sync = 0,
  .max_open_files = -1,
  .use_direct_reads = false,
  .avoid_unnecessary_blocking_io = false,
  .skip_stats_update_on_db_open = false,
  .use_direct_io_for_flush_and_compaction = false,
  .max_file_opening_threads = 16,
  .lock = -1,
  .wal_recovery_mode = rocksdb_point_in_time_recovery_mode,
  .best_efforts_recovery = false,
  .enable_statistics = false,
  .stats_level = rocksdb_stats_level_except_histogram_or_timers,
  .wal_ttl_seconds = 0,
  .wal_size_limit_mb = 0,
  .avoid_flush_during_shutdown = false,
  .wal_filter_prefixes = nullptr,
  .wal_filter_prefixes_len = 0,
  .block_cache = (rocksdb_cache_t) {
    .type = rocksdb_default_cache,
  },
  .allow_concurrent_memtable_write = true,
};

static const rocksdb_column_family_options_t rocksdb__default_column_family_options = {
  .version = 8,
  .compaction_style = rocksdb_level_compaction,
  .enable_blob_files = false,
  .min_blob_size = 0,
  .blob_file_size = 1 << 28,
  .enable_blob_garbage_collection = false,
  .block_size = 4 * 1024,
  .cache_index_and_filter_blocks = false,
  .format_version = 6,
  .optimize_filters_for_memory = false,
  .no_block_cache = false,
  .filter_policy = (rocksdb_filter_policy_t) {
    .type = rocksdb_no_filter_policy,
  },
  .top_level_index_pinning_tier = rocksdb_pin_none,
  .partition_pinning_tier = rocksdb_pin_none,
  .unpartitioned_pinning_tier = rocksdb_pin_none,
  .optimize_filters_for_hits = false,
  .num_levels = 7,
  .max_write_buffer_number = 2,
  .blob_garbage_collection_age_cutoff = 0.25,
  .blob_garbage_collection_force_threshold = 1.0,
  .write_buffer_size = 64 * 1024 * 1024,
  .periodic_compaction_seconds = 0,
  .enable_blob_direct_write = false,
  .blob_direct_write_partitions = 1,
};

static const rocksdb_iterator_options_t rocksdb__default_iterator_options = {
  .version = 0,
  .reverse = false,
  .keys_only = false,
  .snapshot = nullptr,
};

static const rocksdb_read_options_t rocksdb__default_read_options = {
  .version = 0,
  .snapshot = nullptr,
  .async_io = false,
  .fill_cache = true,
};

static const rocksdb_write_options_t rocksdb__default_write_options = {
  .version = 1,
  .sync = false,
};

static const rocksdb_flush_options_t rocksdb__default_flush_options = {
  .version = 0,
};

static const rocksdb_compact_range_options_t rocksdb__default_compact_range_options = {
  .version = 1,
  .exclusive_manual_compaction = true,
  .blob_garbage_collection_policy = rocksdb_default_blob_garbage_collection_policy,
  .blob_garbage_collection_age_cutoff = 0.25,
  .bottommost_level_compaction = rocksdb_default_bottommost_level_compaction
};

static const rocksdb_approximate_size_options_t rocksdb__default_approximate_size_options = {
  .version = 0,
  .include_memtables = false,
  .include_files = true,
  .files_size_error_margin = -1.0,
};

static const rocksdb_bloom_filter_options_t rocksdb__default_bloom_filter_options = {
  .version = 0,
  .bits_per_key = 10.0,
};

static const rocksdb_ribbon_filter_options_t rocksdb__default_ribbon_filter_options = {
  .version = 0,
  .bloom_equivalent_bits_per_key = 10.0,
  .bloom_before_level = 0,
};

static const rocksdb_lru_cache_options_t rocksdb__default_lru_cache_options = {
  .version = 0,
  .capacity = 32 * 1024 * 1024,
  .num_shard_bits = -1,
  .strict_capacity_limit = false,
  .high_pri_pool_ratio = 0.5,
  .low_pri_pool_ratio = 0.0,
};

static const rocksdb_hyper_clock_cache_options_t rocksdb__default_hyper_clock_cache_options = {
  .version = 0,
  .capacity = 32 * 1024 * 1024,
  .estimated_entry_charge = 0,
  .num_shard_bits = -1,
  .strict_capacity_limit = false,
};

} // namespace

namespace {

template <typename M>
struct rocksdb__member_class;

template <typename C, typename V>
struct rocksdb__member_class<V C::*> {
  using type = C;
};

template <auto P>
using rocksdb__member_class_t = typename rocksdb__member_class<decltype(P)>::type;

template <typename T>
static const T &
rocksdb__options_default();

template <>
inline const rocksdb_options_t &
rocksdb__options_default() {
  return rocksdb__default_options;
}

template <>
inline const rocksdb_column_family_options_t &
rocksdb__options_default() {
  return rocksdb__default_column_family_options;
}

template <>
inline const rocksdb_read_options_t &
rocksdb__options_default() {
  return rocksdb__default_read_options;
}

template <>
inline const rocksdb_write_options_t &
rocksdb__options_default() {
  return rocksdb__default_write_options;
}

template <>
inline const rocksdb_iterator_options_t &
rocksdb__options_default() {
  return rocksdb__default_iterator_options;
}

template <>
inline const rocksdb_flush_options_t &
rocksdb__options_default() {
  return rocksdb__default_flush_options;
}

template <>
inline const rocksdb_compact_range_options_t &
rocksdb__options_default() {
  return rocksdb__default_compact_range_options;
}

template <>
inline const rocksdb_approximate_size_options_t &
rocksdb__options_default() {
  return rocksdb__default_approximate_size_options;
}

template <>
inline const rocksdb_bloom_filter_options_t &
rocksdb__options_default() {
  return rocksdb__default_bloom_filter_options;
}

template <>
inline const rocksdb_ribbon_filter_options_t &
rocksdb__options_default() {
  return rocksdb__default_ribbon_filter_options;
}

template <>
inline const rocksdb_lru_cache_options_t &
rocksdb__options_default() {
  return rocksdb__default_lru_cache_options;
}

template <>
inline const rocksdb_hyper_clock_cache_options_t &
rocksdb__options_default() {
  return rocksdb__default_hyper_clock_cache_options;
}

template <auto P, typename T>
static inline T
rocksdb__option(const rocksdb__member_class_t<P> *options, int min_version, T fallback = T(rocksdb__options_default<rocksdb__member_class_t<P>>().*P)) {
  return options->version >= min_version ? T(options->*P) : fallback;
}

template <typename T>
static inline size_t
rocksdb__options_size(int version);

template <>
inline size_t
rocksdb__options_size<rocksdb_options_t>(int version) {
  switch (version) {
  case 0:
    return offsetof(rocksdb_options_t, max_open_files);
  case 1:
    return offsetof(rocksdb_options_t, avoid_unnecessary_blocking_io);
  case 2:
    return offsetof(rocksdb_options_t, lock);
  case 3:
    return offsetof(rocksdb_options_t, wal_recovery_mode);
  case 4:
    return offsetof(rocksdb_options_t, best_efforts_recovery);
  case 5:
    return offsetof(rocksdb_options_t, enable_statistics);
  case 6:
    return offsetof(rocksdb_options_t, wal_ttl_seconds);
  case 7:
    return offsetof(rocksdb_options_t, avoid_flush_during_shutdown);
  case 8:
    return offsetof(rocksdb_options_t, block_cache);
  case 9:
    return offsetof(rocksdb_options_t, allow_concurrent_memtable_write);
  default:
    return sizeof(rocksdb_options_t);
  }
}

template <>
inline size_t
rocksdb__options_size<rocksdb_column_family_options_t>(int version) {
  switch (version) {
  case 0:
    return offsetof(rocksdb_column_family_options_t, optimize_filters_for_memory);
  case 1:
    return offsetof(rocksdb_column_family_options_t, filter_policy);
  case 2:
    return offsetof(rocksdb_column_family_options_t, top_level_index_pinning_tier);
  case 3:
    return offsetof(rocksdb_column_family_options_t, optimize_filters_for_hits);
  case 4:
    return offsetof(rocksdb_column_family_options_t, blob_garbage_collection_age_cutoff);
  case 5:
    return offsetof(rocksdb_column_family_options_t, write_buffer_size);
  case 6:
    return offsetof(rocksdb_column_family_options_t, periodic_compaction_seconds);
  case 7:
    return offsetof(rocksdb_column_family_options_t, enable_blob_direct_write);
  default:
    return sizeof(rocksdb_column_family_options_t);
  }
}

template <>
inline size_t
rocksdb__options_size<rocksdb_read_options_t>(int version) {
  switch (version) {
  case 0:
    return offsetof(rocksdb_read_options_t, async_io);
  default:
    return sizeof(rocksdb_read_options_t);
  }
}

template <>
inline size_t
rocksdb__options_size<rocksdb_write_options_t>(int version) {
  switch (version) {
  case 0:
    return offsetof(rocksdb_write_options_t, sync);
  default:
    return sizeof(rocksdb_write_options_t);
  }
}

template <>
inline size_t
rocksdb__options_size<rocksdb_iterator_options_t>(int version) {
  switch (version) {
  default:
    return sizeof(rocksdb_iterator_options_t);
  }
}

template <>
inline size_t
rocksdb__options_size<rocksdb_flush_options_t>(int version) {
  switch (version) {
  default:
    return sizeof(rocksdb_flush_options_t);
  }
}

template <>
inline size_t
rocksdb__options_size<rocksdb_compact_range_options_t>(int version) {
  switch (version) {
  case 0:
    return offsetof(rocksdb_compact_range_options_t, blob_garbage_collection_policy);
  default:
    return sizeof(rocksdb_compact_range_options_t);
  }
}

template <>
inline size_t
rocksdb__options_size<rocksdb_approximate_size_options_t>(int version) {
  switch (version) {
  default:
    return sizeof(rocksdb_approximate_size_options_t);
  }
}

template <>
inline size_t
rocksdb__options_size<rocksdb_bloom_filter_options_t>(int version) {
  switch (version) {
  default:
    return sizeof(rocksdb_bloom_filter_options_t);
  }
}

template <>
inline size_t
rocksdb__options_size<rocksdb_ribbon_filter_options_t>(int version) {
  switch (version) {
  default:
    return sizeof(rocksdb_ribbon_filter_options_t);
  }
}

template <>
inline size_t
rocksdb__options_size<rocksdb_lru_cache_options_t>(int version) {
  switch (version) {
  default:
    return sizeof(rocksdb_lru_cache_options_t);
  }
}

template <>
inline size_t
rocksdb__options_size<rocksdb_hyper_clock_cache_options_t>(int version) {
  switch (version) {
  default:
    return sizeof(rocksdb_hyper_clock_cache_options_t);
  }
}

template <typename T>
static inline size_t
rocksdb__options_size(const T *options) {
  return rocksdb__options_size<T>(options->version);
}

template <typename T>
static inline void
rocksdb__options_init(T *options, int version) {
  memcpy(options, &rocksdb__options_default<T>(), rocksdb__options_size<T>(version));

  options->version = version;
}

} // namespace

namespace {

static int
rocksdb__status(Status status) {
  using Code = Status::Code;
  using SubCode = Status::SubCode;

  if (status.ok()) return 0;

  switch (status.subcode()) {
  case SubCode::kNoSpace:
  case SubCode::kSpaceLimit:
    return UV_ENOSPC;
  case SubCode::kMemoryLimit:
    return UV_ENOMEM;
  case SubCode::kPathNotFound:
    return UV_ENOENT;
  case SubCode::kMutexTimeout:
  case SubCode::kLockTimeout:
    return UV_ETIMEDOUT;
  case SubCode::kLockLimit:
    // return UV_ENOLCK; // TODO Fall through for now
  case SubCode::kDeadlock:
    return UV_EBUSY;
  case SubCode::kIOFenced:
    return UV_EROFS;
  case SubCode::kStaleFile:
    return UV_ENOENT;
  default:
    break;
  }

  switch (status.code()) {
  case Code::kOk:
    return 0;
  case Code::kNotFound:
    return UV_ENOENT;
  case Code::kCorruption:
    return UV_EIO;
  case Code::kNotSupported:
    return UV_ENOSYS;
  case Code::kInvalidArgument:
    return UV_EINVAL;
  case Code::kIOError:
    return UV_EIO;
  case Code::kMergeInProgress:
    return UV_EBUSY;
  case Code::kIncomplete:
    return UV_EIO;
  case Code::kShutdownInProgress:
    return UV_ESHUTDOWN;
  case Code::kTimedOut:
    return UV_ETIMEDOUT;
  case Code::kAborted:
    return UV_ECANCELED;
  case Code::kBusy:
    return UV_EBUSY;
  case Code::kExpired:
    return UV_ETIMEDOUT;
  case Code::kTryAgain:
    return UV_EAGAIN;
  case Code::kCompactionTooLarge:
    return UV_EFBIG;
  case Code::kColumnFamilyDropped:
    return UV_ENOENT;
  default:
    return UV_UNKNOWN;
  }
}

} // namespace

namespace {

static inline int
rocksdb__close_maybe(rocksdb_t *db);

} // namespace

namespace {

static inline void
rocksdb__add_req(rocksdb_t *db, rocksdb_req_t *req) {
  db->inflight++;
}

template <typename T>
static inline void
rocksdb__add_req(T *req) {
  rocksdb__add_req(req->req.db, &req->req);
}

static inline int
rocksdb__remove_req(rocksdb_t *db, rocksdb_req_t *req) {
  db->inflight--;

  return rocksdb__close_maybe(db);
}

template <typename T>
static inline int
rocksdb__remove_req(T *req) {
  return rocksdb__remove_req(req->req.db, &req->req);
}

} // namespace

namespace {

enum rocksdb_mode_t {
  rocksdb_sync,
  rocksdb_async,
};

template <rocksdb_mode_t mode, typename T>
  requires(mode == rocksdb_sync)
static inline int
rocksdb__queue_work(uv_loop_t *loop, T *req, uv_work_cb work_cb, uv_after_work_cb after_cb) {
  work_cb(&req->req.worker);

  after_cb(&req->req.worker, 0);

  return 0;
}

template <rocksdb_mode_t mode, typename T>
  requires(mode == rocksdb_async)
static inline int
rocksdb__queue_work(uv_loop_t *loop, T *req, uv_work_cb work_cb, uv_after_work_cb after_cb) {
  return uv_queue_work(loop, &req->req.worker, work_cb, after_cb);
}

template <typename T>
static inline int
rocksdb__queue_work(rocksdb_mode_t mode, uv_loop_t *loop, T *req, uv_work_cb work_cb, uv_after_work_cb after_cb) {
  switch (mode) {
  case rocksdb_sync:
    return rocksdb__queue_work<rocksdb_sync>(loop, req, work_cb, after_cb);
  case rocksdb_async:
    return rocksdb__queue_work<rocksdb_async>(loop, req, work_cb, after_cb);
  }
}

} // namespace

namespace {

// A `WalFilter` that, during recovery, keeps only those keys whose bytes begin
// with one of a set of allowed prefixes and drops the rest before they are
// inserted into a memtable. This is the only way to bound recovery memory when
// opening read-only, where the recovered memtable cannot be flushed to make
// room as it fills.
//
// Filtering is applied at two granularities:
//
//   - A write batch that touches only the default column family is rewritten in
//     place, dropping its individual non-matching records.
//   - Any other batch (one with records in a non-default column family, or with
//     record types we cannot faithfully reconstruct through the public write
//     batch API) is dropped as a whole if none of its keys match, and otherwise
//     replayed in full.
//
// The resulting view is intentionally partial; the SST files still contain
// every key, so reads outside the allowed prefixes may observe stale data that
// was never replayed from the WAL. It is therefore only ever applied when
// opening read-only.
struct rocksdb_prefix_wal_filter_t : public WalFilter {
  std::vector<std::string> prefixes;

  rocksdb_prefix_wal_filter_t(const rocksdb_slice_t *prefixes, size_t len) {
    this->prefixes.reserve(len);

    for (size_t i = 0; i < len; i++) {
      this->prefixes.emplace_back(prefixes[i].data, prefixes[i].len);
    }
  }

  const char *
  Name() const override {
    return "rocksdb.prefix_wal_filter";
  }

  WalProcessingOption
  LogRecordFound(unsigned long long, const std::string &, const WriteBatch &batch, WriteBatch *new_batch, bool *batch_changed) override {
    rocksdb_write_batch_handler_t handler(*this, *new_batch);

    auto status = batch.Iterate(&handler);

    if (!status.ok()) {
      // The batch holds a record type we cannot inspect or reconstruct, such as
      // a two-phase-commit marker, so replay it unchanged to stay correct.
      new_batch->Clear();

      return WalProcessingOption::kContinueProcessing;
    }

    if (handler.rewritable) {
      *batch_changed = true;

      return WalProcessingOption::kContinueProcessing;
    }

    new_batch->Clear();

    // The batch could not be rewritten in place; keep it whole if any key
    // matched and drop it entirely otherwise.
    return handler.matched
             ? WalProcessingOption::kContinueProcessing
             : WalProcessingOption::kIgnoreCurrentRecord;
  }

private:
  bool
  matches(const Slice &key) const {
    for (const auto &prefix : prefixes) {
      if (key.size() >= prefix.size() && memcmp(key.data(), prefix.data(), prefix.size()) == 0) {
        return true;
      }
    }

    return false;
  }

  struct rocksdb_write_batch_handler_t : public WriteBatch::Handler {
    const rocksdb_prefix_wal_filter_t &filter;
    WriteBatch &out;

    // Set once any key in the batch matches an allowed prefix.
    bool matched = false;

    // Cleared once a record is seen that cannot be reconstructed through the
    // public write batch API, namely anything outside the default column
    // family, after which the batch can only be kept or dropped as a whole.
    bool rewritable = true;

    rocksdb_write_batch_handler_t(const rocksdb_prefix_wal_filter_t &filter, WriteBatch &out)
        : filter(filter),
          out(out) {}

    Status
    PutCF(uint32_t column_family_id, const Slice &key, const Slice &value) override {
      if (!filter.matches(key)) return skip(column_family_id);

      matched = true;

      if (column_family_id != 0) {
        rewritable = false;
        return Status::OK();
      }

      return out.Put(key, value);
    }

    Status
    DeleteCF(uint32_t column_family_id, const Slice &key) override {
      if (!filter.matches(key)) return skip(column_family_id);

      matched = true;

      if (column_family_id != 0) {
        rewritable = false;
        return Status::OK();
      }

      return out.Delete(key);
    }

    Status
    SingleDeleteCF(uint32_t column_family_id, const Slice &key) override {
      if (!filter.matches(key)) return skip(column_family_id);

      matched = true;

      if (column_family_id != 0) {
        rewritable = false;
        return Status::OK();
      }

      return out.SingleDelete(key);
    }

    Status
    MergeCF(uint32_t column_family_id, const Slice &key, const Slice &value) override {
      if (!filter.matches(key)) return skip(column_family_id);

      matched = true;

      if (column_family_id != 0) {
        rewritable = false;
        return Status::OK();
      }

      return out.Merge(key, value);
    }

    Status
    DeleteRangeCF(uint32_t column_family_id, const Slice &begin, const Slice &end) override {
      // A range tombstone can span both matching and non-matching keys, so it is
      // always retained to preserve deletes over the allowed prefixes.
      matched = true;

      if (column_family_id != 0) {
        rewritable = false;
        return Status::OK();
      }

      return out.DeleteRange(begin, end);
    }

  private:
    // A non-matching record in the default column family is simply omitted from
    // the rewritten batch; one in any other column family means the batch can no
    // longer be rewritten in place.
    Status
    skip(uint32_t column_family_id) {
      if (column_family_id != 0) rewritable = false;

      return Status::OK();
    }
  };
};

} // namespace

extern "C" void
rocksdb_options_init(rocksdb_options_t *options, int version) {
  rocksdb__options_init(options, version);
}

extern "C" void
rocksdb_column_family_options_init(rocksdb_column_family_options_t *options, int version) {
  rocksdb__options_init(options, version);
}

extern "C" void
rocksdb_read_options_init(rocksdb_read_options_t *options, int version) {
  rocksdb__options_init(options, version);
}

extern "C" void
rocksdb_write_options_init(rocksdb_write_options_t *options, int version) {
  rocksdb__options_init(options, version);
}

extern "C" void
rocksdb_iterator_options_init(rocksdb_iterator_options_t *options, int version) {
  rocksdb__options_init(options, version);
}

extern "C" void
rocksdb_flush_options_init(rocksdb_flush_options_t *options, int version) {
  rocksdb__options_init(options, version);
}

extern "C" void
rocksdb_compact_range_options_init(rocksdb_compact_range_options_t *options, int version) {
  rocksdb__options_init(options, version);
}

extern "C" void
rocksdb_approximate_size_options_init(rocksdb_approximate_size_options_t *options, int version) {
  rocksdb__options_init(options, version);
}

extern "C" void
rocksdb_bloom_filter_options_init(rocksdb_bloom_filter_options_t *options, int version) {
  rocksdb__options_init(options, version);
}

extern "C" void
rocksdb_ribbon_filter_options_init(rocksdb_ribbon_filter_options_t *options, int version) {
  rocksdb__options_init(options, version);
}

extern "C" void
rocksdb_lru_cache_options_init(rocksdb_lru_cache_options_t *options, int version) {
  rocksdb__options_init(options, version);
}

extern "C" void
rocksdb_hyper_clock_cache_options_init(rocksdb_hyper_clock_cache_options_t *options, int version) {
  rocksdb__options_init(options, version);
}

namespace {

static inline void
rocksdb__on_after_open(uv_work_t *handle, int status) {
  int err;

  auto req = reinterpret_cast<rocksdb_open_t *>(handle->data);

  auto db = req->req.db;

  err = rocksdb__remove_req(req);
  assert(err == 0);

  if (db->state != rocksdb_closing) {
    if (req->error == nullptr) db->state = rocksdb_active;
  }

  if (req->cb) req->cb(req, status);
}

static void
rocksdb__on_open(uv_work_t *handle) {
  int err;

  auto req = reinterpret_cast<rocksdb_open_t *>(handle->data);

  DBOptions options;

  options.create_if_missing = rocksdb__option<&rocksdb_options_t::create_if_missing, bool>(
    &req->options, 0
  );

  options.create_missing_column_families = rocksdb__option<&rocksdb_options_t::create_missing_column_families, bool>(
    &req->options, 0
  );

  options.max_background_jobs = rocksdb__option<&rocksdb_options_t::max_background_jobs, int>(
    &req->options, 0
  );

  options.bytes_per_sync = rocksdb__option<&rocksdb_options_t::bytes_per_sync, uint64_t>(
    &req->options, 0
  );

  options.max_open_files = rocksdb__option<&rocksdb_options_t::max_open_files, int>(
    &req->options, 1
  );

  options.use_direct_reads = rocksdb__option<&rocksdb_options_t::use_direct_reads, bool>(
    &req->options, 1
  );

  options.avoid_unnecessary_blocking_io = rocksdb__option<&rocksdb_options_t::avoid_unnecessary_blocking_io, bool>(
    &req->options, 2
  );

  options.skip_stats_update_on_db_open = rocksdb__option<&rocksdb_options_t::skip_stats_update_on_db_open, bool>(
    &req->options, 2
  );

  options.use_direct_io_for_flush_and_compaction = rocksdb__option<&rocksdb_options_t::use_direct_io_for_flush_and_compaction, bool>(
    &req->options, 2
  );

  options.max_file_opening_threads = rocksdb__option<&rocksdb_options_t::max_file_opening_threads, bool>(
    &req->options, 2
  );

  auto lock = rocksdb__option<&rocksdb_options_t::lock, int>(
    &req->options, 3
  );

  auto wal_recovery_mode = rocksdb__option<&rocksdb_options_t::wal_recovery_mode, rocksdb_wal_recovery_mode_t>(
    &req->options, 4
  );

  options.wal_recovery_mode = rocksdb__from(wal_recovery_mode);

  options.best_efforts_recovery = rocksdb__option<&rocksdb_options_t::best_efforts_recovery, bool>(
    &req->options, 5
  );

  auto enable_statistics = rocksdb__option<&rocksdb_options_t::enable_statistics, bool>(&req->options, 6);

  if (enable_statistics) {
    auto stats_level =
      rocksdb__option<&rocksdb_options_t::stats_level, rocksdb_stats_level_t>(&req->options, 6);

    options.statistics = CreateDBStatistics();
    options.statistics->set_stats_level(rocksdb__from(stats_level));
  }

  options.WAL_ttl_seconds = rocksdb__option<&rocksdb_options_t::wal_ttl_seconds, uint64_t>(
    &req->options, 7
  );

  options.WAL_size_limit_MB = rocksdb__option<&rocksdb_options_t::wal_size_limit_mb, uint64_t>(
    &req->options, 7
  );

  options.avoid_flush_during_shutdown = rocksdb__option<&rocksdb_options_t::avoid_flush_during_shutdown, bool>(
    &req->options, 8
  );

  options.allow_concurrent_memtable_write = rocksdb__option<&rocksdb_options_t::allow_concurrent_memtable_write, bool>(
    &req->options, 10
  );

  auto read_only = rocksdb__option<&rocksdb_options_t::read_only, bool>(
    &req->options, 0
  );

  auto wal_filter_prefixes = rocksdb__option<&rocksdb_options_t::wal_filter_prefixes, const rocksdb_slice_t *>(
    &req->options, 8
  );

  auto wal_filter_prefixes_len = rocksdb__option<&rocksdb_options_t::wal_filter_prefixes_len, size_t>(
    &req->options, 8
  );

  if (options.create_if_missing) {
    std::string path(req->path);

    auto end = path.size();

    while (true) {
      uv_fs_t fs;
      err = uv_fs_mkdir(NULL, &fs, path.substr(0, end).c_str(), 0775, NULL);

      uv_fs_req_cleanup(&fs);

      switch (err) {
      case UV_EACCES:
      case UV_ENOSPC:
      case UV_ENOTDIR:
      case UV_EPERM:
      default:
        goto done;

      case UV_EEXIST:
      case 0: {
        if (end == path.size()) goto done;

        auto i = path.find_first_of("/\\", end + 1);

        end = (i != std::string::npos) ? i : path.size();

        continue;
      }

      case UV_ENOENT: {
        auto i = path.find_last_of("/\\", end - 1);

        if (i == std::string::npos || i == 0) goto done;

        end = i;

        continue;
      }
      }
    }

  done:;
  }

  auto column_families = std::vector<ColumnFamilyDescriptor>(req->len);

  // Created once and shared by every column family, as the default is a
  // separate cache per column family with no way to bound the total.
  std::shared_ptr<Cache> block_cache;

  auto block_cache_options = rocksdb__option<&rocksdb_options_t::block_cache, rocksdb_cache_t>(
    &req->options, 9
  );

  switch (block_cache_options.type) {
  case rocksdb_lru_cache: {
    auto &lru = block_cache_options.lru;

    LRUCacheOptions options;
    options.capacity = lru.capacity;
    options.num_shard_bits = lru.num_shard_bits;
    options.strict_capacity_limit = lru.strict_capacity_limit;
    options.high_pri_pool_ratio = lru.high_pri_pool_ratio;
    options.low_pri_pool_ratio = lru.low_pri_pool_ratio;

    block_cache = options.MakeSharedCache();
    break;
  }

  case rocksdb_hyper_clock_cache: {
    auto &hyper_clock = block_cache_options.hyper_clock;

    HyperClockCacheOptions options(hyper_clock.capacity, hyper_clock.estimated_entry_charge);
    options.num_shard_bits = hyper_clock.num_shard_bits;
    options.strict_capacity_limit = hyper_clock.strict_capacity_limit;

    block_cache = options.MakeSharedCache();
    break;
  }

  case rocksdb_default_cache:
  default:
    break;
  }

  for (size_t i = 0, n = req->len; i < n; i++) {
    auto &column_family = req->column_families[i];

    ColumnFamilyOptions options;

    auto compaction_style = rocksdb__option<&rocksdb_column_family_options_t::compaction_style, rocksdb_compaction_style_t>(
      &column_family.options, 0
    );

    options.compaction_style = rocksdb__from(compaction_style);

    options.enable_blob_files = rocksdb__option<&rocksdb_column_family_options_t::enable_blob_files, bool>(
      &column_family.options, 0
    );

    options.min_blob_size = rocksdb__option<&rocksdb_column_family_options_t::min_blob_size, uint64_t>(
      &column_family.options, 0
    );

    options.blob_file_size = rocksdb__option<&rocksdb_column_family_options_t::blob_file_size, uint64_t>(
      &column_family.options, 0
    );

    options.enable_blob_garbage_collection = rocksdb__option<&rocksdb_column_family_options_t::enable_blob_garbage_collection, bool>(
      &column_family.options, 0
    );

    BlockBasedTableOptions table_options;

    table_options.block_size = rocksdb__option<&rocksdb_column_family_options_t::block_size, uint64_t>(
      &column_family.options, 0
    );

    table_options.cache_index_and_filter_blocks = rocksdb__option<&rocksdb_column_family_options_t::cache_index_and_filter_blocks, bool>(
      &column_family.options, 0
    );

    table_options.format_version = rocksdb__option<&rocksdb_column_family_options_t::format_version, uint32_t>(
      &column_family.options, 0
    );

    table_options.optimize_filters_for_memory = rocksdb__option<&rocksdb_column_family_options_t::optimize_filters_for_memory, bool>(
      &column_family.options, 1
    );

    table_options.no_block_cache = rocksdb__option<&rocksdb_column_family_options_t::no_block_cache, bool>(
      &column_family.options, 1
    );

    if (block_cache && !table_options.no_block_cache) {
      table_options.block_cache = block_cache;
    }

    auto filter_policy = rocksdb__option<&rocksdb_column_family_options_t::filter_policy, rocksdb_filter_policy_t>(
      &column_family.options, 2
    );

    switch (filter_policy.type) {
    case rocksdb_bloom_filter_policy:
      table_options.filter_policy = std::shared_ptr<const FilterPolicy>(
        NewBloomFilterPolicy(filter_policy.bloom.bits_per_key)
      );
      break;

    case rocksdb_ribbon_filter_policy:
      table_options.filter_policy = std::shared_ptr<const FilterPolicy>(
        NewRibbonFilterPolicy(filter_policy.ribbon.bloom_equivalent_bits_per_key, filter_policy.ribbon.bloom_before_level)
      );
      break;

    case rocksdb_no_filter_policy:
    default:
      table_options.filter_policy = nullptr;
      break;
    }

    auto top_level_index_pinning = rocksdb__option<&rocksdb_column_family_options_t::top_level_index_pinning_tier, rocksdb_pinning_tier_t>(
      &column_family.options, 3
    );

    auto partition_pinning = rocksdb__option<&rocksdb_column_family_options_t::partition_pinning_tier, rocksdb_pinning_tier_t>(
      &column_family.options, 3
    );

    auto unpartitioned_pinning = rocksdb__option<&rocksdb_column_family_options_t::unpartitioned_pinning_tier, rocksdb_pinning_tier_t>(
      &column_family.options, 3
    );

    table_options.metadata_cache_options = {
      .top_level_index_pinning = rocksdb__from(top_level_index_pinning),
      .partition_pinning = rocksdb__from(partition_pinning),
      .unpartitioned_pinning = rocksdb__from(unpartitioned_pinning),
    };

    options.optimize_filters_for_hits = rocksdb__option<&rocksdb_column_family_options_t::optimize_filters_for_hits, bool>(
      &column_family.options, 4
    );

    options.num_levels = rocksdb__option<&rocksdb_column_family_options_t::num_levels, int>(
      &column_family.options, 4
    );

    options.max_write_buffer_number = rocksdb__option<&rocksdb_column_family_options_t::max_write_buffer_number, int>(
      &column_family.options, 4
    );

    options.blob_garbage_collection_age_cutoff = rocksdb__option<&rocksdb_column_family_options_t::blob_garbage_collection_age_cutoff, double>(
      &column_family.options, 5
    );

    options.blob_garbage_collection_force_threshold = rocksdb__option<&rocksdb_column_family_options_t::blob_garbage_collection_force_threshold, double>(
      &column_family.options, 5
    );

    options.write_buffer_size = rocksdb__option<&rocksdb_column_family_options_t::write_buffer_size, uint64_t>(
      &column_family.options, 6
    );

    options.periodic_compaction_seconds = rocksdb__option<&rocksdb_column_family_options_t::periodic_compaction_seconds, uint64_t>(
      &column_family.options, 7
    );

    options.enable_blob_direct_write = rocksdb__option<&rocksdb_column_family_options_t::enable_blob_direct_write, bool>(
      &column_family.options, 8
    );

    options.blob_direct_write_partitions = rocksdb__option<&rocksdb_column_family_options_t::blob_direct_write_partitions, uint32_t>(
      &column_family.options, 8
    );

    options.table_factory = std::shared_ptr<TableFactory>(NewBlockBasedTableFactory(table_options));

    column_families[i] = ColumnFamilyDescriptor(column_family.name, options);
  }

  auto env = NewCompositeEnv(std::make_shared<rocksdb_file_system_t>());

  options.env = env.get();

  auto handles = std::vector<ColumnFamilyHandle *>(req->len);

  Status status;

  std::unique_ptr<DB> ptr;

  std::unique_ptr<rocksdb_prefix_wal_filter_t> wal_filter;

  if (wal_filter_prefixes_len > 0 && !read_only) {
    // Filtering WAL replay outside of read-only mode would permanently discard
    // the unmatched records once the recovered memtable is flushed, so it is
    // rejected rather than silently risking data loss.
    status = Status::InvalidArgument("wal_filter_prefixes requires read_only");
  } else {
    if (wal_filter_prefixes_len > 0) {
      wal_filter = std::make_unique<rocksdb_prefix_wal_filter_t>(
        wal_filter_prefixes, wal_filter_prefixes_len
      );

      options.wal_filter = wal_filter.get();
    }

    if (read_only) {
      status = DB::OpenForReadOnly(options, req->path, column_families, &handles, &ptr);
    } else {
      status = DB::Open(options, req->path, column_families, &handles, &ptr);
    }
  }

  auto db = req->req.db;

  db->read_only = read_only;

  if (status.ok()) {
    env.release();

    db->handle = ptr.release();
    db->lock = lock;

    for (size_t i = 0, n = req->len; i < n; i++) {
      req->handles[i] = reinterpret_cast<rocksdb_column_family_t *>(handles[i]);
    }

    req->error = nullptr;

    if (!read_only) {
      auto db = reinterpret_cast<DB *>(req->req.db->handle);

      std::string id;
      status = db->GetDbSessionId(id);
      assert(status.ok());

      assert(id.size() == 20);

      memcpy(req->req.db->id, id.data(), id.size());

      auto path = db->GetName() + "/SESSION_ID";

      uv_fs_t fs;
      err = uv_fs_open(NULL, &fs, path.c_str(), UV_FS_O_WRONLY | UV_FS_O_CREAT | UV_FS_O_TRUNC, 0644, NULL);

      uv_fs_req_cleanup(&fs);

      if (err >= 0) {
        int fd = err;

        auto buf = uv_buf_init(id.data(), id.size());

        err = uv_fs_write(NULL, &fs, fd, &buf, 1, 0, NULL);
        assert(err == buf.len);

        uv_fs_req_cleanup(&fs);

        err = uv_fs_close(NULL, &fs, fd, NULL);
        assert(err == 0);

        uv_fs_req_cleanup(&fs);
      }
    }
  } else {
    db->handle = nullptr;
    db->lock = -1;

    req->error = strdup(status.getState());
    req->status = rocksdb__status(status);

    if (lock >= 0) {
      uv_fs_t fs;
      err = uv_fs_close(NULL, &fs, lock, NULL);
      assert(err == 0);

      uv_fs_req_cleanup(&fs);
    }
  }
}

} // namespace

extern "C" int
rocksdb_open(uv_loop_t *loop, rocksdb_t *db, rocksdb_open_t *req, const char *path, const rocksdb_options_t *options, const rocksdb_column_family_descriptor_t column_families[], rocksdb_column_family_t *handles[], size_t len, rocksdb_idle_cb idle, rocksdb_open_cb cb) {
  if (strlen(path) >= sizeof(req->path)) return UV_ENAMETOOLONG;

  db->loop = loop;
  db->handle = nullptr;
  db->state = 0;
  db->inflight = 0;
  db->lock = -1;
  db->idle = idle;
  db->close = nullptr;

  req->req.db = db;

  req->options = rocksdb__default_options;

  if (options) memcpy(&req->options, options, rocksdb__options_size(options));

  req->column_families = column_families;
  req->handles = handles;
  req->len = len;
  req->error = nullptr;
  req->cb = cb;

  strcpy(req->path, path);

  req->req.worker.data = static_cast<void *>(req);

  rocksdb__add_req(req);

  return rocksdb__queue_work(cb ? rocksdb_async : rocksdb_sync, db->loop, req, rocksdb__on_open, rocksdb__on_after_open);
}

extern "C" void
rocksdb_open_cleanup(rocksdb_open_t *req) {
  if (req->error) {
    free(req->error);
    req->error = nullptr;
  }
}

namespace {

static inline void
rocksdb__on_after_close(uv_work_t *handle, int status) {
  auto req = reinterpret_cast<rocksdb_close_t *>(handle->data);

  req->req.db->handle = nullptr;

  if (req->cb) req->cb(req, status);
}

static void
rocksdb__on_close(uv_work_t *handle) {
  int err;

  auto req = reinterpret_cast<rocksdb_close_t *>(handle->data);

  auto db = reinterpret_cast<DB *>(req->req.db->handle);

  if (db == nullptr) return;

  CancelAllBackgroundWork(db, true);

  auto status = db->Close();

  if (status.IsAborted()) { // Snaphots are still held
    req->error = strdup(status.getState());
    req->status = rocksdb__status(status);
  } else {
    req->error = nullptr;
    req->status = 0;

    auto env = db->GetEnv();

    delete db;
    delete env;

    auto lock = req->req.db->lock;

    if (lock >= 0) {
      uv_fs_t fs;
      err = uv_fs_close(NULL, &fs, lock, NULL);
      assert(err == 0);

      uv_fs_req_cleanup(&fs);
    }
  }
}

} // namespace

extern "C" int
rocksdb_close(rocksdb_t *db, rocksdb_close_t *req, rocksdb_idle_cb idle, rocksdb_close_cb cb) {
  db->state = rocksdb_closing;
  db->idle = idle;
  db->close = req;

  req->req.db = db;
  req->error = nullptr;
  req->cb = cb;

  req->req.worker.data = static_cast<void *>(req);

  return rocksdb__close_maybe(db);
}

extern "C" void
rocksdb_close_cleanup(rocksdb_close_t *req) {
  if (req->error) {
    free(req->error);
    req->error = nullptr;
  }
}

namespace {

static inline int
rocksdb__close_maybe(rocksdb_t *db) {
  if (db->inflight == 0 && db->idle) db->idle(db);

  if (db->inflight > 0 || db->state != rocksdb_closing) return 0;

  auto req = db->close;

  return rocksdb__queue_work(req->cb ? rocksdb_async : rocksdb_sync, db->loop, req, rocksdb__on_close, rocksdb__on_after_close);
}

} // namespace

namespace {

static inline void
rocksdb__on_after_suspend(uv_work_t *handle, int status) {
  int err;

  auto req = reinterpret_cast<rocksdb_suspend_t *>(handle->data);

  auto db = req->req.db;

  err = rocksdb__remove_req(req);
  assert(err == 0);

  if (db->state != rocksdb_closing) {
    if (req->error == nullptr) db->state = rocksdb_suspended;
    else db->state = rocksdb_active;
  }

  if (req->cb) req->cb(req, status);
}

static void
rocksdb__on_suspend(uv_work_t *handle) {
  int err;

  auto req = reinterpret_cast<rocksdb_suspend_t *>(handle->data);

  auto lock = req->req.db->lock;

  auto db = reinterpret_cast<DB *>(req->req.db->handle);

  auto fs = static_cast<rocksdb_file_system_t *>(db->GetFileSystem());

  auto status = db->PauseBackgroundWork();

  if (status.ok()) {
    fs->suspend();

    if (lock >= 0) rocksdb__unlock(lock);

    req->error = nullptr;
    req->status = 0;
  } else {
    req->error = strdup(status.getState());
    req->status = rocksdb__status(status);
  }
}

} // namespace

extern "C" int
rocksdb_suspend(rocksdb_t *db, rocksdb_suspend_t *req, rocksdb_suspend_cb cb) {
  if (db->state != rocksdb_active) {
    return UV_EINVAL;
  }

  db->state = rocksdb_suspending;

  req->req.db = db;
  req->error = nullptr;
  req->cb = cb;

  req->req.worker.data = static_cast<void *>(req);

  rocksdb__add_req(req);

  return rocksdb__queue_work(cb ? rocksdb_async : rocksdb_sync, db->loop, req, rocksdb__on_suspend, rocksdb__on_after_suspend);
}

extern "C" void
rocksdb_suspend_cleanup(rocksdb_suspend_t *req) {
  if (req->error) {
    free(req->error);
    req->error = nullptr;
  }
}

namespace {

static inline void
rocksdb__on_after_resume(uv_work_t *handle, int status) {
  int err;

  auto req = reinterpret_cast<rocksdb_resume_t *>(handle->data);

  auto db = req->req.db;

  err = rocksdb__remove_req(req);
  assert(err == 0);

  if (db->state != rocksdb_closing) {
    if (req->error == nullptr) db->state = rocksdb_active;
    else db->state = rocksdb_suspended;
  }

  if (req->cb) req->cb(req, status);
}

static void
rocksdb__on_resume(uv_work_t *handle) {
  int err;

  auto req = reinterpret_cast<rocksdb_resume_t *>(handle->data);

  auto lock = req->req.db->lock;
  auto read_only = req->req.db->read_only;

  if (lock >= 0) rocksdb__lock(lock);

  if (!read_only) {
    auto db = reinterpret_cast<DB *>(req->req.db->handle);

    auto path = db->GetName() + "/SESSION_ID";

    uv_fs_t fs;
    err = uv_fs_open(NULL, &fs, path.c_str(), UV_FS_O_RDONLY, 0, NULL);

    uv_fs_req_cleanup(&fs);

    char base[20] = {0};

    auto buf = uv_buf_init(base, sizeof(base));

    if (err >= 0) {
      int fd = err;
      err = uv_fs_read(NULL, &fs, fd, &buf, 1, 0, NULL);

      uv_fs_req_cleanup(&fs);

      err = uv_fs_close(NULL, &fs, fd, NULL);
      assert(err == 0);

      uv_fs_req_cleanup(&fs);
    }

    if (memcmp(req->req.db->id, base, sizeof(base)) != 0) {
      if (lock >= 0) rocksdb__unlock(lock);

      req->error = strdup("Session ID does not match");
      req->status = UV_EINVAL;

      return;
    }
  }

  auto db = reinterpret_cast<DB *>(req->req.db->handle);

  auto fs = static_cast<rocksdb_file_system_t *>(db->GetFileSystem());

  auto status = fs->resume();

  if (status.ok()) {
    auto status = db->ContinueBackgroundWork();

    if (status.ok()) {
      req->error = nullptr;
      req->status = 0;
    } else {
      fs->suspend();

      if (lock >= 0) rocksdb__unlock(lock);

      req->error = strdup(status.getState());
      req->status = rocksdb__status(status);
    }
  } else {
    if (lock >= 0) rocksdb__unlock(lock);

    req->error = strdup(status.getState());
    req->status = rocksdb__status(status);
  }
}

} // namespace

extern "C" int
rocksdb_resume(rocksdb_t *db, rocksdb_resume_t *req, rocksdb_resume_cb cb) {
  if (db->state != rocksdb_suspended) {
    return UV_EINVAL;
  }

  db->state = rocksdb_resuming;

  req->req.db = db;
  req->error = nullptr;
  req->cb = cb;

  req->req.worker.data = static_cast<void *>(req);

  rocksdb__add_req(req);

  return rocksdb__queue_work(cb ? rocksdb_async : rocksdb_sync, db->loop, req, rocksdb__on_resume, rocksdb__on_after_resume);
}

extern "C" void
rocksdb_resume_cleanup(rocksdb_resume_t *req) {
  if (req->error) {
    free(req->error);
    req->error = nullptr;
  }
}

extern "C" int
rocksdb_stats_level_get(rocksdb_t *db, rocksdb_stats_level_t *level) {
  auto handle = reinterpret_cast<DB *>(db->handle);
  auto statistics = handle->GetOptions().statistics;

  if (!statistics) {
    return UV_EINVAL;
  }

  *level = rocksdb__from(statistics->get_stats_level());

  return 0;
}

extern "C" int
rocksdb_stats_level_set(rocksdb_t *db, rocksdb_stats_level_t level) {
  auto handle = reinterpret_cast<DB *>(db->handle);
  auto statistics = handle->GetOptions().statistics;

  if (!statistics) {
    return UV_EINVAL;
  }

  statistics->set_stats_level(rocksdb__from(level));

  return 0;
}

extern "C" int
rocksdb_property_get(rocksdb_t *db, const char *name, rocksdb_slice_t *value) {
  auto handle = reinterpret_cast<DB *>(db->handle);

  std::string property;
  if (!handle->GetProperty(name, &property)) {
    return UV_ENOENT;
  }

  auto data = malloc(property.size());
  memcpy(data, property.data(), property.size());

  *value = rocksdb_slice_init(static_cast<char *>(data), property.size());

  return 0;
}

extern "C" rocksdb_column_family_descriptor_t
rocksdb_column_family_descriptor(const char *name, const rocksdb_column_family_options_t *options) {
  rocksdb_column_family_descriptor_t descriptor;

  descriptor.name = name;
  descriptor.options = rocksdb__default_column_family_options;

  if (options) {
    memcpy(&descriptor.options, options, rocksdb__options_size(options));
  }

  return descriptor;
}

extern "C" rocksdb_column_family_t *
rocksdb_column_family_default(rocksdb_t *db) {
  auto handle = reinterpret_cast<DB *>(db->handle)->DefaultColumnFamily();

  return reinterpret_cast<rocksdb_column_family_t *>(handle);
}

extern "C" int
rocksdb_column_family_destroy(rocksdb_t *db, rocksdb_column_family_t *column_family) {
  auto handle = reinterpret_cast<ColumnFamilyHandle *>(column_family);

  auto status = reinterpret_cast<DB *>(db->handle)->DestroyColumnFamilyHandle(handle);

  return status.ok() ? 0 : -1;
}

extern "C" int
rocksdb_column_family_property_get(rocksdb_t *db, rocksdb_column_family_t *column_family, const char *name, rocksdb_slice_t *value) {
  auto handle = reinterpret_cast<DB *>(db->handle);

  std::string property;
  if (!handle->GetProperty(reinterpret_cast<ColumnFamilyHandle *>(column_family), name, &property)) {
    return UV_ENOENT;
  }

  auto data = malloc(property.size());
  memcpy(data, property.data(), property.size());

  *value = rocksdb_slice_init(static_cast<char *>(data), property.size());

  return 0;
}

extern "C" rocksdb_slice_t
rocksdb_slice_init(const char *data, size_t len) {
  return {.data = data, .len = len};
}

extern "C" void
rocksdb_slice_destroy(rocksdb_slice_t *slice) {
  free(const_cast<char *>(slice->data));
}

extern "C" rocksdb_slice_t
rocksdb_slice_empty(void) {
  return {.data = nullptr, .len = 0};
}

namespace {

static inline rocksdb_slice_t
rocksdb__slice_copy(const Slice &slice) {
  auto len = slice.size();

  auto data = reinterpret_cast<char *>(malloc(len));

  memcpy(data, slice.data(), len);

  return {.data = data, .len = len};
}

static inline const Slice &
rocksdb__slice_cast(const rocksdb_slice_t &slice) {
  return reinterpret_cast<const Slice &>(slice);
}

static inline const rocksdb_slice_t &
rocksdb__slice_cast(const Slice &slice) {
  return reinterpret_cast<const rocksdb_slice_t &>(slice);
}

static inline rocksdb_slice_t
rocksdb__slice_missing() {
  return {.data = nullptr, .len = static_cast<size_t>(-1)};
}

} // namespace

namespace {

static inline void
rocksdb__iterator_seek_first(Iterator *iterator, const rocksdb_range_t &range) {
  if (range.gte.len) {
    auto gte = rocksdb__slice_cast(range.gte);

    iterator->Seek(gte);
  } else if (range.gt.len) {
    auto gt = rocksdb__slice_cast(range.gt);

    iterator->Seek(gt);

    if (iterator->Valid() && iterator->key().compare(gt) == 0) {
      iterator->Next();
    }
  } else {
    iterator->SeekToFirst();
  }
}

static inline void
rocksdb__iterator_seek_last(Iterator *iterator, const rocksdb_range_t &range) {
  if (range.lte.len) {
    auto lte = rocksdb__slice_cast(range.lte);

    iterator->Seek(lte);

    if (iterator->Valid()) {
      if (iterator->key().compare(lte) > 0) iterator->Prev();
    } else {
      iterator->SeekToLast();
    }
  } else if (range.lt.len) {

    auto lt = rocksdb__slice_cast(range.lt);

    iterator->Seek(lt);

    if (iterator->Valid()) {
      if (iterator->key().compare(lt) >= 0) iterator->Prev();
    } else {
      iterator->SeekToLast();
    }
  } else {
    iterator->SeekToLast();
  }
}

template <bool reverse>
static inline void
rocksdb__iterator_seek(Iterator *iterator, const rocksdb_range_t &range) {
  if (reverse) {
    rocksdb__iterator_seek_last(iterator, range);
  } else {
    rocksdb__iterator_seek_first(iterator, range);
  }
}

static inline void
rocksdb__iterator_seek(Iterator *iterator, rocksdb_iterator_t *req) {
  const auto &range = req->range;

  if (req->options.reverse) {
    rocksdb__iterator_seek<true>(iterator, range);
  } else {
    rocksdb__iterator_seek<false>(iterator, range);
  }
}

template <bool reverse = false>
static inline void
rocksdb__iterator_next(Iterator *iterator) {
  if (reverse) {
    iterator->Prev();
  } else {
    iterator->Next();
  }
}

static inline void
rocksdb__iterator_next(Iterator *iterator, rocksdb_iterator_t *req) {
  if (req->options.reverse) {
    rocksdb__iterator_next<true>(iterator);
  } else {
    rocksdb__iterator_next<false>(iterator);
  }
}

static inline bool
rocksdb__iterator_valid(Iterator *iterator, const rocksdb_range_t &range) {
  if (!iterator->Valid()) return false;

  auto key = iterator->key();

  return (
    (range.lt.len == 0 || key.compare(rocksdb__slice_cast(range.lt)) < 0) &&
    (range.lte.len == 0 || key.compare(rocksdb__slice_cast(range.lte)) <= 0) &&
    (range.gt.len == 0 || key.compare(rocksdb__slice_cast(range.gt)) > 0) &&
    (range.gte.len == 0 || key.compare(rocksdb__slice_cast(range.gte)) >= 0)
  );
}

static inline bool
rocksdb__iterator_valid(Iterator *iterator, rocksdb_iterator_t *req) {
  return rocksdb__iterator_valid(iterator, req->range);
}

template <bool reverse = false>
static inline Iterator *
rocksdb__iterator_open(DB *db, const ReadOptions &options, ColumnFamilyHandle *column_family, const rocksdb_range_t &range) {
  auto iterator = db->NewIterator(options, column_family);

  rocksdb__iterator_seek<reverse>(iterator, range);

  return iterator;
}

static inline Iterator *
rocksdb__iterator_open(rocksdb_iterator_t *req) {
  auto db = reinterpret_cast<DB *>(req->req.db->handle);

  const auto &range = req->range;

  auto snapshot = rocksdb__option<&rocksdb_iterator_options_t::snapshot, rocksdb_snapshot_t *>(
    &req->options, 0
  );

  ReadOptions options;

  if (snapshot) options.snapshot = reinterpret_cast<const Snapshot *>(snapshot->handle);

  auto column_family = reinterpret_cast<ColumnFamilyHandle *>(req->column_family);

  if (req->options.reverse) {
    return rocksdb__iterator_open<true>(db, options, column_family, range);
  } else {
    return rocksdb__iterator_open<false>(db, options, column_family, range);
  }
}

static inline void
rocksdb__iterator_read(Iterator *iterator, rocksdb_iterator_t *req) {
  while (rocksdb__iterator_valid(iterator, req) && req->len < req->capacity) {
    auto i = req->len++;

    req->keys[i] = rocksdb__slice_copy(iterator->key());

    if (req->options.keys_only) {
      req->values[i] = rocksdb_slice_empty();
    } else {
      req->values[i] = rocksdb__slice_copy(iterator->value());
    }

    rocksdb__iterator_next(iterator, req);
  }
}

static inline void
rocksdb__iterator_refresh(Iterator *iterator, rocksdb_iterator_t *req) {
  auto snapshot = rocksdb__option<&rocksdb_iterator_options_t::snapshot, rocksdb_snapshot_t *>(
    &req->options, 0
  );

  if (snapshot) {
    iterator->Refresh(reinterpret_cast<const Snapshot *>(snapshot->handle));
  } else {
    iterator->Refresh();
  }

  rocksdb__iterator_seek(iterator, req);
}

static inline int
rocksdb__iterator_close_maybe(rocksdb_iterator_t *req);

} // namespace

namespace {

static void
rocksdb__on_after_iterator_open(uv_work_t *handle, int status) {
  int err;

  auto req = reinterpret_cast<rocksdb_iterator_t *>(handle->data);

  req->inflight = false;

  err = rocksdb__iterator_close_maybe(req);
  assert(err == 0);

  if (req->state != rocksdb_closing) {
    if (req->error == nullptr) req->state = rocksdb_active;
    else {
      err = rocksdb__remove_req(req);
      assert(err == 0);
    }
  }

  if (req->open) req->open(req, status);
}

static void
rocksdb__on_iterator_open(uv_work_t *handle) {
  auto req = reinterpret_cast<rocksdb_iterator_t *>(handle->data);

  auto iterator = rocksdb__iterator_open(req);

  req->handle = static_cast<void *>(iterator);

  auto status = iterator->status();

  if (status.ok()) {
    req->error = nullptr;
    req->status = 0;
  } else {
    req->error = strdup(status.getState());
    req->status = rocksdb__status(status);
  }
}

} // namespace

extern "C" int
rocksdb_iterator_open(rocksdb_t *db, rocksdb_iterator_t *req, rocksdb_column_family_t *column_family, rocksdb_range_t range, const rocksdb_iterator_options_t *options, rocksdb_iterator_cb cb) {
  if (db->state != rocksdb_active) {
    return UV_EINVAL;
  }

  req->req.db = db;
  req->options = rocksdb__default_iterator_options;

  if (options) memcpy(&req->options, options, rocksdb__options_size(options));

  req->column_family = column_family;
  req->handle = nullptr;
  req->range = range;
  req->state = 0;
  req->inflight = true;
  req->error = nullptr;
  req->open = cb;

  req->req.worker.data = static_cast<void *>(req);

  rocksdb__add_req(req);

  return rocksdb__queue_work(cb ? rocksdb_async : rocksdb_sync, req->req.db->loop, req, rocksdb__on_iterator_open, rocksdb__on_after_iterator_open);
}

namespace {

static void
rocksdb__on_after_iterator_close(uv_work_t *handle, int status) {
  int err;

  auto req = reinterpret_cast<rocksdb_iterator_t *>(handle->data);

  err = rocksdb__remove_req(req);
  assert(err == 0);

  req->inflight = false;

  if (req->close) req->close(req, status);
}

static void
rocksdb__on_iterator_close(uv_work_t *handle) {
  auto req = reinterpret_cast<rocksdb_iterator_t *>(handle->data);

  if (req->handle == nullptr) return;

  auto iterator = reinterpret_cast<Iterator *>(req->handle);

  delete iterator;
}

} // namespace

extern "C" int
rocksdb_iterator_close(rocksdb_iterator_t *req, rocksdb_iterator_cb cb) {
  auto db = req->req.db;

  req->state = rocksdb_closing;
  req->close = cb;

  return rocksdb__iterator_close_maybe(req);
}

namespace {

static inline int
rocksdb__iterator_close_maybe(rocksdb_iterator_t *req) {
  int err;

  if (req->inflight || req->state != rocksdb_closing) return 0;

  req->inflight = true;
  req->error = nullptr;

  return rocksdb__queue_work(req->close ? rocksdb_async : rocksdb_sync, req->req.db->loop, req, rocksdb__on_iterator_close, rocksdb__on_after_iterator_close);
}

} // namespace

namespace {

static void
rocksdb__on_after_iterator_refresh(uv_work_t *handle, int status) {
  int err;

  auto req = reinterpret_cast<rocksdb_iterator_t *>(handle->data);

  req->inflight = false;

  err = rocksdb__iterator_close_maybe(req);
  assert(err == 0);

  if (req->refresh) req->refresh(req, status);
}

static void
rocksdb__on_iterator_refresh(uv_work_t *handle) {
  auto req = reinterpret_cast<rocksdb_iterator_t *>(handle->data);

  auto iterator = reinterpret_cast<Iterator *>(req->handle);

  rocksdb__iterator_refresh(iterator, req);

  auto status = iterator->status();

  if (status.ok()) {
    req->error = nullptr;
    req->status = 0;
  } else {
    req->error = strdup(status.getState());
    req->status = rocksdb__status(status);
  }
}

} // namespace

extern "C" int
rocksdb_iterator_refresh(rocksdb_iterator_t *req, rocksdb_range_t range, const rocksdb_iterator_options_t *options, rocksdb_iterator_cb cb) {
  auto db = req->req.db;

  if (db->state != rocksdb_active || req->state != rocksdb_active || req->inflight) {
    return UV_EINVAL;
  }

  req->options = rocksdb__default_iterator_options;

  if (options) memcpy(&req->options, options, rocksdb__options_size(options));

  req->range = range;
  req->inflight = true;
  req->error = nullptr;
  req->refresh = cb;

  return rocksdb__queue_work(cb ? rocksdb_async : rocksdb_sync, req->req.db->loop, req, rocksdb__on_iterator_close, rocksdb__on_after_iterator_refresh);
}

namespace {

static void
rocksdb__on_after_iterator_read(uv_work_t *handle, int status) {
  int err;

  auto req = reinterpret_cast<rocksdb_iterator_t *>(handle->data);

  req->inflight = false;

  err = rocksdb__iterator_close_maybe(req);
  assert(err == 0);

  if (req->read) req->read(req, status);
}

static void
rocksdb__on_iterator_read(uv_work_t *handle) {
  auto req = reinterpret_cast<rocksdb_iterator_t *>(handle->data);

  auto iterator = reinterpret_cast<Iterator *>(req->handle);

  rocksdb__iterator_read(iterator, req);

  auto status = iterator->status();

  if (status.ok()) {
    req->error = nullptr;
    req->status = 0;
  } else {
    req->error = strdup(status.getState());
    req->status = rocksdb__status(status);
  }
}

} // namespace

extern "C" int
rocksdb_iterator_read(rocksdb_iterator_t *req, rocksdb_slice_t *keys, rocksdb_slice_t *values, size_t capacity, rocksdb_iterator_cb cb) {
  auto db = req->req.db;

  if (db->state != rocksdb_active || req->state != rocksdb_active || req->inflight) {
    return UV_EINVAL;
  }

  req->keys = keys;
  req->values = values;
  req->len = 0;
  req->capacity = capacity;
  req->inflight = true;
  req->error = nullptr;
  req->read = cb;

  return rocksdb__queue_work(cb ? rocksdb_async : rocksdb_sync, req->req.db->loop, req, rocksdb__on_iterator_read, rocksdb__on_after_iterator_read);
}

extern "C" void
rocksdb_iterator_cleanup(rocksdb_iterator_t *req) {
  if (req->error) {
    free(req->error);
    req->error = nullptr;
  }
}

namespace {

static void
rocksdb__on_after_read(uv_work_t *handle, int status) {
  int err;

  auto req = reinterpret_cast<rocksdb_read_batch_t *>(handle->data);

  err = rocksdb__remove_req(req);
  assert(err == 0);

  if (req->cb) req->cb(req, status);
}

static void
rocksdb__on_read(uv_work_t *handle) {
  auto req = reinterpret_cast<rocksdb_read_batch_t *>(handle->data);

  auto db = reinterpret_cast<DB *>(req->req.db->handle);

  if (req->len) {
    auto column_families = std::vector<ColumnFamilyHandle *>(req->len);

    auto keys = std::vector<Slice>(req->len);

    for (size_t i = 0, n = req->len; i < n; i++) {
      auto op = &req->reads[i];

      column_families[i] = reinterpret_cast<ColumnFamilyHandle *>(op->column_family);

      switch (op->type) {
      case rocksdb_get:
        keys[i] = rocksdb__slice_cast(op->key);
        break;
      }
    }

    auto values = std::vector<PinnableSlice>(req->len);

    auto statuses = std::vector<Status>(req->len);

    auto snapshot = rocksdb__option<&rocksdb_read_options_t::snapshot, rocksdb_snapshot_t *>(
      &req->options, 0
    );

    ReadOptions options;

    options.async_io = rocksdb__option<&rocksdb_read_options_t::async_io, bool>(
      &req->options, 1
    );

    options.fill_cache = rocksdb__option<&rocksdb_read_options_t::fill_cache, bool>(
      &req->options, 1
    );

    if (snapshot) options.snapshot = reinterpret_cast<const Snapshot *>(snapshot->handle);

    db->MultiGet(options, req->len, column_families.data(), keys.data(), values.data(), statuses.data());

    req->errors = new char *[req->len];
    req->statuses = new int[req->len];

    for (size_t i = 0, n = req->len; i < n; i++) {
      auto op = &req->reads[i];

      auto status = statuses[i];

      auto value = rocksdb_slice_empty();

      if (status.ok()) {
        value = rocksdb__slice_copy(values[i]);

        req->errors[i] = nullptr;
        req->statuses[i] = 0;
      } else if (status.code() == Status::kNotFound) {
        value = rocksdb__slice_missing();

        req->errors[i] = nullptr;
        req->statuses[i] = 0;
      } else {
        req->errors[i] = strdup(status.getState());
        req->statuses[i] = rocksdb__status(status);
        continue;
      }

      switch (op->type) {
      case rocksdb_get:
        op->value = value;
        break;
      }
    }
  }
}

} // namespace

extern "C" int
rocksdb_read(rocksdb_t *db, rocksdb_read_batch_t *req, rocksdb_read_t *reads, size_t len, const rocksdb_read_options_t *options, rocksdb_read_batch_cb cb) {
  if (db->state != rocksdb_active) {
    return UV_EINVAL;
  }

  req->req.db = db;
  req->options = rocksdb__default_read_options;

  if (options) memcpy(&req->options, options, rocksdb__options_size(options));

  req->reads = reads;
  req->errors = nullptr;
  req->len = len;
  req->cb = cb;

  req->req.worker.data = static_cast<void *>(req);

  rocksdb__add_req(req);

  return rocksdb__queue_work(cb ? rocksdb_async : rocksdb_sync, req->req.db->loop, req, rocksdb__on_read, rocksdb__on_after_read);
}

extern "C" void
rocksdb_read_cleanup(rocksdb_read_batch_t *req) {
  if (req->errors) {
    for (size_t i = 0, n = req->len; i < n; i++) {
      if (req->errors[i]) free(req->errors[i]);
    }

    delete[] req->errors;
    delete[] req->statuses;

    req->errors = nullptr;
    req->statuses = nullptr;
  }
}

namespace {

static void
rocksdb__on_after_write(uv_work_t *handle, int status) {
  int err;

  auto req = reinterpret_cast<rocksdb_write_batch_t *>(handle->data);

  err = rocksdb__remove_req(req);
  assert(err == 0);

  if (req->cb) req->cb(req, status);
}

static void
rocksdb__on_write(uv_work_t *handle) {
  auto req = reinterpret_cast<rocksdb_write_batch_t *>(handle->data);

  auto db = reinterpret_cast<DB *>(req->req.db->handle);

  if (req->len) {
    WriteBatch batch;

    for (size_t i = 0, n = req->len; i < n; i++) {
      auto op = &req->writes[i];

      auto column_family = reinterpret_cast<ColumnFamilyHandle *>(op->column_family);

      switch (op->type) {
      case rocksdb_put:
        batch.Put(column_family, rocksdb__slice_cast(op->key), rocksdb__slice_cast(op->value));
        break;

      case rocksdb_delete:
        batch.Delete(column_family, rocksdb__slice_cast(op->key));
        break;

      case rocksdb_delete_range:
        batch.DeleteRange(column_family, rocksdb__slice_cast(op->start), rocksdb__slice_cast(op->end));
        break;
      }
    }

    WriteOptions options;

    options.sync = rocksdb__option<&rocksdb_write_options_t::sync, bool>(
      &req->options, 1
    );

    auto status = db->Write(options, &batch);

    if (status.ok()) {
      req->error = nullptr;
      req->status = 0;
    } else {
      req->error = strdup(status.getState());
      req->status = rocksdb__status(status);
    }
  }
}

} // namespace

extern "C" int
rocksdb_write(rocksdb_t *db, rocksdb_write_batch_t *req, rocksdb_write_t *writes, size_t len, const rocksdb_write_options_t *options, rocksdb_write_batch_cb cb) {
  if (db->state != rocksdb_active) {
    return UV_EINVAL;
  }

  req->req.db = db;
  req->options = rocksdb__default_write_options;

  if (options) memcpy(&req->options, options, rocksdb__options_size(options));

  req->writes = writes;
  req->error = nullptr;
  req->len = len;
  req->cb = cb;

  req->req.worker.data = static_cast<void *>(req);

  rocksdb__add_req(req);

  return rocksdb__queue_work(cb ? rocksdb_async : rocksdb_sync, req->req.db->loop, req, rocksdb__on_write, rocksdb__on_after_write);
}

extern "C" void
rocksdb_write_cleanup(rocksdb_write_batch_t *req) {
  if (req->error) {
    free(req->error);
    req->error = nullptr;
  }
}

namespace {

static void
rocksdb__on_after_flush(uv_work_t *handle, int status) {
  int err;

  auto req = reinterpret_cast<rocksdb_flush_t *>(handle->data);

  err = rocksdb__remove_req(req);
  assert(err == 0);

  if (req->cb) req->cb(req, status);
}

static void
rocksdb__on_flush(uv_work_t *handle) {
  auto req = reinterpret_cast<rocksdb_flush_t *>(handle->data);

  auto db = reinterpret_cast<DB *>(req->req.db->handle);

  auto column_family = reinterpret_cast<ColumnFamilyHandle *>(req->column_family);

  FlushOptions options;

  auto status = db->Flush(options, column_family);

  if (status.ok()) {
    req->error = nullptr;
    req->status = 0;
  } else {
    req->error = strdup(status.getState());
    req->status = rocksdb__status(status);
  }
}

} // namespace

extern "C" int
rocksdb_flush(rocksdb_t *db, rocksdb_flush_t *req, rocksdb_column_family_t *column_family, const rocksdb_flush_options_t *options, rocksdb_flush_cb cb) {
  if (db->state != rocksdb_active) {
    return UV_EINVAL;
  }

  req->req.db = db;
  req->column_family = column_family;
  req->options = rocksdb__default_flush_options;

  if (options) memcpy(&req->options, options, rocksdb__options_size(options));

  req->error = nullptr;
  req->cb = cb;

  req->req.worker.data = static_cast<void *>(req);

  rocksdb__add_req(req);

  return rocksdb__queue_work(cb ? rocksdb_async : rocksdb_sync, req->req.db->loop, req, rocksdb__on_flush, rocksdb__on_after_flush);
}

extern "C" void
rocksdb_flush_cleanup(rocksdb_flush_t *req) {
  if (req->error) {
    free(req->error);
    req->error = nullptr;
  }
}

namespace {

static void
rocksdb__on_after_compact(uv_work_t *handle, int status) {
  int err;

  auto req = reinterpret_cast<rocksdb_compact_t *>(handle->data);

  err = rocksdb__remove_req(req);
  assert(err == 0);

  if (req->cb) req->cb(req, status);
}

static void
rocksdb__on_compact(uv_work_t *handle) {
  auto req = reinterpret_cast<rocksdb_compact_t *>(handle->data);

  auto db = reinterpret_cast<DB *>(req->req.db->handle);

  auto column_family = reinterpret_cast<ColumnFamilyHandle *>(req->column_family);

  CompactRangeOptions options;

  options.exclusive_manual_compaction = rocksdb__option<&rocksdb_compact_range_options_t::exclusive_manual_compaction, bool>(
    &req->options, 0
  );

  auto blob_garbage_collection_policy = rocksdb__option<&rocksdb_compact_range_options_t::blob_garbage_collection_policy, rocksdb_blob_garbage_collection_policy_t>(
    &req->options, 1
  );

  options.blob_garbage_collection_policy = rocksdb__from(blob_garbage_collection_policy);

  options.blob_garbage_collection_age_cutoff = rocksdb__option<&rocksdb_compact_range_options_t::blob_garbage_collection_age_cutoff, double>(
    &req->options, 1
  );

  auto bottommost_level_compaction = rocksdb__option<&rocksdb_compact_range_options_t::bottommost_level_compaction, rocksdb_bottommost_level_compaction_t>(
    &req->options, 1
  );

  options.bottommost_level_compaction = rocksdb__from(bottommost_level_compaction);

  auto status = db->CompactRange(
    options,
    column_family,
    nullptr,
    nullptr
  );

  if (status.ok()) {
    req->error = nullptr;
    req->status = 0;
  } else {
    req->error = strdup(status.getState());
    req->status = rocksdb__status(status);
  }
}

} // namespace

extern "C" int
rocksdb_compact(rocksdb_t *db, rocksdb_compact_t *req, rocksdb_column_family_t *column_family, const rocksdb_compact_range_options_t *options, rocksdb_compact_cb cb) {
  if (db->state != rocksdb_active) {
    return UV_EINVAL;
  }

  req->req.db = db;
  req->column_family = column_family;
  req->options = rocksdb__default_compact_range_options;

  if (options) memcpy(&req->options, options, rocksdb__options_size(options));

  req->error = nullptr;
  req->cb = cb;

  req->req.worker.data = static_cast<void *>(req);

  rocksdb__add_req(req);

  return rocksdb__queue_work(cb ? rocksdb_async : rocksdb_sync, req->req.db->loop, req, rocksdb__on_compact, rocksdb__on_after_compact);
}

extern "C" void
rocksdb_compact_cleanup(rocksdb_compact_t *req) {
  if (req->error) {
    free(req->error);
    req->error = nullptr;
  }
}

namespace {

static void
rocksdb__on_after_compact_range(uv_work_t *handle, int status) {
  int err;

  auto req = reinterpret_cast<rocksdb_compact_range_t *>(handle->data);

  err = rocksdb__remove_req(req);
  assert(err == 0);

  if (req->cb) req->cb(req, status);
}

static void
rocksdb__on_compact_range(uv_work_t *handle) {
  auto req = reinterpret_cast<rocksdb_compact_range_t *>(handle->data);

  auto db = reinterpret_cast<DB *>(req->req.db->handle);

  auto column_family = reinterpret_cast<ColumnFamilyHandle *>(req->column_family);

  auto start = rocksdb__slice_cast(req->start);
  auto end = rocksdb__slice_cast(req->end);

  CompactRangeOptions options;

  options.exclusive_manual_compaction = rocksdb__option<&rocksdb_compact_range_options_t::exclusive_manual_compaction, bool>(
    &req->options, 0
  );

  auto blob_garbage_collection_policy = rocksdb__option<&rocksdb_compact_range_options_t::blob_garbage_collection_policy, rocksdb_blob_garbage_collection_policy_t>(
    &req->options, 1
  );

  options.blob_garbage_collection_policy = rocksdb__from(blob_garbage_collection_policy);

  options.blob_garbage_collection_age_cutoff = rocksdb__option<&rocksdb_compact_range_options_t::blob_garbage_collection_age_cutoff, double>(
    &req->options, 1
  );

  auto bottommost_level_compaction = rocksdb__option<&rocksdb_compact_range_options_t::bottommost_level_compaction, rocksdb_bottommost_level_compaction_t>(
    &req->options, 1
  );

  options.bottommost_level_compaction = rocksdb__from(bottommost_level_compaction);

  auto status = db->CompactRange(
    options,
    column_family,
    start.empty() ? nullptr : &start,
    end.empty() ? nullptr : &end
  );

  if (status.ok()) {
    req->error = nullptr;
    req->status = 0;
  } else {
    req->error = strdup(status.getState());
    req->status = rocksdb__status(status);
  }
}

} // namespace

extern "C" int
rocksdb_compact_range(rocksdb_t *db, rocksdb_compact_range_t *req, rocksdb_column_family_t *column_family, rocksdb_slice_t start, rocksdb_slice_t end, const rocksdb_compact_range_options_t *options, rocksdb_compact_range_cb cb) {
  if (db->state != rocksdb_active) {
    return UV_EINVAL;
  }

  req->req.db = db;
  req->column_family = column_family;
  req->start = start;
  req->end = end;
  req->options = rocksdb__default_compact_range_options;

  if (options) memcpy(&req->options, options, rocksdb__options_size(options));

  req->error = nullptr;
  req->cb = cb;

  req->req.worker.data = static_cast<void *>(req);

  rocksdb__add_req(req);

  return rocksdb__queue_work(cb ? rocksdb_async : rocksdb_sync, req->req.db->loop, req, rocksdb__on_compact_range, rocksdb__on_after_compact_range);
}

extern "C" void
rocksdb_compact_range_cleanup(rocksdb_compact_range_t *req) {
  if (req->error) {
    free(req->error);
    req->error = nullptr;
  }
}

namespace {

static void
rocksdb__on_after_approximate_size(uv_work_t *handle, int status) {
  int err;

  auto req = reinterpret_cast<rocksdb_approximate_size_t *>(handle->data);

  err = rocksdb__remove_req(req);
  assert(err == 0);

  if (req->cb) req->cb(req, status);
}

static void
rocksdb__on_approximate_size(uv_work_t *handle) {
  auto req = reinterpret_cast<rocksdb_approximate_size_t *>(handle->data);

  auto db = reinterpret_cast<DB *>(req->req.db->handle);

  auto column_family = reinterpret_cast<ColumnFamilyHandle *>(req->column_family);

  auto start = rocksdb__slice_cast(req->start);
  auto end = rocksdb__slice_cast(req->end);

  SizeApproximationOptions options;

  options.include_memtables = rocksdb__option<&rocksdb_approximate_size_options_t::include_memtables, bool>(
    &req->options, 0
  );

  options.include_files = rocksdb__option<&rocksdb_approximate_size_options_t::include_files, bool>(
    &req->options, 0
  );

  options.files_size_error_margin = rocksdb__option<&rocksdb_approximate_size_options_t::files_size_error_margin, double>(
    &req->options, 0
  );

  Range range;

  range.start = start;
  range.limit = end;

  uint64_t result;

  auto status = db->GetApproximateSizes(options, column_family, &range, 1, &result);

  if (status.ok()) {
    req->error = nullptr;
    req->status = 0;
    req->result = result;
  } else {
    req->error = strdup(status.getState());
    req->status = rocksdb__status(status);
    req->result = 0;
  }
}

} // namespace

extern "C" int
rocksdb_approximate_size(rocksdb_t *db, rocksdb_approximate_size_t *req, rocksdb_column_family_t *column_family, rocksdb_slice_t start, rocksdb_slice_t end, const rocksdb_approximate_size_options_t *options, rocksdb_approximate_size_cb cb) {
  if (db->state != rocksdb_active) {
    return UV_EINVAL;
  }

  req->req.db = db;
  req->column_family = column_family;
  req->start = start;
  req->end = end;
  req->options = rocksdb__default_approximate_size_options;

  if (options) memcpy(&req->options, options, rocksdb__options_size(options));

  req->error = nullptr;
  req->cb = cb;

  req->req.worker.data = static_cast<void *>(req);

  rocksdb__add_req(req);

  return rocksdb__queue_work(cb ? rocksdb_async : rocksdb_sync, req->req.db->loop, req, rocksdb__on_approximate_size, rocksdb__on_after_approximate_size);
}

extern "C" void
rocksdb_approximate_size_cleanup(rocksdb_approximate_size_t *req) {
  if (req->error) {
    free(req->error);
    req->error = nullptr;
  }
}

namespace {

static void
rocksdb__on_after_current_wal_file(uv_work_t *handle, int status) {
  int err;

  auto req = reinterpret_cast<rocksdb_current_wal_file_t *>(handle->data);

  err = rocksdb__remove_req(req);
  assert(err == 0);

  if (req->cb) req->cb(req, status);
}

static void
rocksdb__on_current_wal_file(uv_work_t *handle) {
  auto req = reinterpret_cast<rocksdb_current_wal_file_t *>(handle->data);

  auto db = reinterpret_cast<DB *>(req->req.db->handle);

  std::unique_ptr<WalFile> wal;

  auto status = db->GetCurrentWalFile(&wal);

  if (status.ok()) {
    auto path = wal->PathName();

    auto &file = req->result;

    file.version = 0;

    strncpy(file.path, path.c_str(), sizeof(file.path) - 1);

    file.path[sizeof(file.path) - 1] = '\0';

    file.number = wal->LogNumber();
    file.type = rocksdb__from(wal->Type());
    file.start_sequence = wal->StartSequence();
    file.size = wal->SizeFileBytes();

    req->error = nullptr;
    req->status = 0;
  } else {
    req->error = strdup(status.getState());
    req->status = rocksdb__status(status);
  }
}

} // namespace

extern "C" int
rocksdb_current_wal_file(rocksdb_t *db, rocksdb_current_wal_file_t *req, rocksdb_current_wal_file_cb cb) {
  if (db->state != rocksdb_active) {
    return UV_EINVAL;
  }

  req->req.db = db;
  req->error = nullptr;
  req->cb = cb;

  req->req.worker.data = static_cast<void *>(req);

  rocksdb__add_req(req);

  return rocksdb__queue_work(cb ? rocksdb_async : rocksdb_sync, req->req.db->loop, req, rocksdb__on_current_wal_file, rocksdb__on_after_current_wal_file);
}

extern "C" void
rocksdb_current_wal_file_cleanup(rocksdb_current_wal_file_t *req) {
  if (req->error) {
    free(req->error);
    req->error = nullptr;
  }
}

namespace {

static void
rocksdb__on_after_flush_wal(uv_work_t *handle, int status) {
  int err;

  auto req = reinterpret_cast<rocksdb_flush_wal_t *>(handle->data);

  err = rocksdb__remove_req(req);
  assert(err == 0);

  if (req->cb) req->cb(req, status);
}

static void
rocksdb__on_flush_wal(uv_work_t *handle) {
  auto req = reinterpret_cast<rocksdb_flush_wal_t *>(handle->data);

  auto db = reinterpret_cast<DB *>(req->req.db->handle);

  auto status = db->FlushWAL(req->sync);

  if (status.ok()) {
    req->error = nullptr;
    req->status = 0;
  } else {
    req->error = strdup(status.getState());
    req->status = rocksdb__status(status);
  }
}

} // namespace

extern "C" int
rocksdb_flush_wal(rocksdb_t *db, rocksdb_flush_wal_t *req, bool sync, rocksdb_flush_wal_cb cb) {
  if (db->state != rocksdb_active) {
    return UV_EINVAL;
  }

  req->req.db = db;
  req->sync = sync;
  req->error = nullptr;
  req->cb = cb;

  req->req.worker.data = static_cast<void *>(req);

  rocksdb__add_req(req);

  return rocksdb__queue_work(cb ? rocksdb_async : rocksdb_sync, req->req.db->loop, req, rocksdb__on_flush_wal, rocksdb__on_after_flush_wal);
}

extern "C" void
rocksdb_flush_wal_cleanup(rocksdb_flush_wal_t *req) {
  if (req->error) {
    free(req->error);
    req->error = nullptr;
  }
}

extern "C" int
rocksdb_snapshot_create(rocksdb_t *db, rocksdb_snapshot_t *snapshot) {
  auto handle = reinterpret_cast<DB *>(db->handle)->GetSnapshot();

  if (handle == nullptr) return -1;

  snapshot->db = db;
  snapshot->handle = handle;

  return 0;
}

extern "C" void
rocksdb_snapshot_destroy(rocksdb_snapshot_t *snapshot) {
  reinterpret_cast<DB *>(snapshot->db->handle)->ReleaseSnapshot(reinterpret_cast<const Snapshot *>(snapshot->handle));
}
