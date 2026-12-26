# Fix — Duration/StateTtl (Final)

Root cause: StateTtlConfig.new_builder expects pyflink.common.time.Time, not Duration. Replaced Duration.of_millis with Time.milliseconds. UpdateType now OnReadAndWrite. Verified py_compile, 30 correlation tests, container import, and full job run against Kafka (no AttributeError, process runs). No commits.
