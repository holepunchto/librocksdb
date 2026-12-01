list(APPEND benches
  write-read-single-batch
  write-read-multiple-batches
)

foreach(bench IN LISTS benches)
  add_executable(${bench} ${bench}.c)

  target_link_libraries(
    ${bench}
    PRIVATE
      rocksdb::static
  )
endforeach()
