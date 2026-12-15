# A query hangs forever with `dynamic_task_count` when a nested loop join spills to disk

Reproduction for [datafusion-distributed#1014](https://github.com/datafusion-contrib/datafusion-distributed/issues/1014),
with `datafusion` 56.0.0 and `datafusion-distributed` `main` at `9b5584a`.

```
$ cargo run
FULL  dynamic_task_count=true  sample_percentage= 0.2: STUCK, no result after 20 s
FULL  dynamic_task_count=true  sample_percentage= 0.1: ok in 493ms
FULL  dynamic_task_count=true  sample_percentage=   0: ok in 507ms
FULL  dynamic_task_count=false sample_percentage= 0.2: ok in 429ms
INNER dynamic_task_count=true  sample_percentage= 0.2: STUCK, no result after 20 s
INNER dynamic_task_count=true  sample_percentage= 0.1: STUCK, no result after 20 s
INNER dynamic_task_count=true  sample_percentage=   0: ok in 475ms
INNER dynamic_task_count=false sample_percentage= 0.2: ok in 405ms
```

## Why it hangs

Three parties wait for each other.

1. **The join.** A `NestedLoopJoinExec` whose left side does not fit in memory spills it and reads
   it back in chunks. All its partitions share one chunk, and the next chunk is loaded only when
   every partition has finished the current one
   ([code](https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/joins/nested_loop_join.rs#L1713-L1772)).
   A partition can return a batch before it has finished its chunk
   ([code](https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/joins/nested_loop_join.rs#L3744-L3746)).
2. **The sampler.** `SamplerExec` takes the first batch of a partition, reports its size, and
   then does not poll that partition again until the next stage starts
   ([code](https://github.com/datafusion-contrib/datafusion-distributed/blob/9b5584a8bc1ead02680305b5b4da244a9aa884ab/datafusion/distributed/src/execution_plans/sampler.rs#L287-L325)).
3. **The coordinator.** It starts the next stage only when enough partitions have reported bytes
   ([code](https://github.com/datafusion-contrib/datafusion-distributed/blob/9b5584a8bc1ead02680305b5b4da244a9aa884ab/datafusion/distributed/src/statistics/runtime_statistics.rs#L105-L129)).

In this reproduction only one partition of the join has output. The sampler stops it in the
middle of a chunk. The other partitions finish the chunk and wait for it. They have no output,
so they never report. The coordinator waits for more reports, and the next stage, which would
resume the stopped partition, never starts.

## Why a lower sample percentage is not a fix

"Enough partitions" is
[`dynamic_bytes_ready_sample_percentage`](https://github.com/datafusion-contrib/datafusion-distributed/blob/9b5584a8bc1ead02680305b5b4da244a9aa884ab/datafusion/distributed/src/distributed_planner/distributed_config.rs#L92-L97)
(default 0.2, not in release 6.0.0, where 0.2 is fixed). The coordinator waits for
`max(1, round(percentage * partitions))` reports, where `partitions` counts all tasks of the
stage. The hang ends when that number is not above the number of partitions that have output,
which is one here.

| Query   | Partitions     | Reports needed at 0.2 | at 0.1   | at 0  |
| ------- | -------------- | --------------------- | -------- | ----- |
| `FULL`  | 8 (one task)   | 2, stuck              | 1, ok    | 1, ok |
| `INNER` | 16 (two tasks) | 3, stuck              | 2, stuck | 1, ok |

- **The same value frees one query and not the other.** The value that is low enough depends on
  the partition count of each stage.
- **Only 0 is low enough for every stage.** The coordinator then sizes the next stage from the
  first partition that has output, which is the estimate that the sampling exists to improve.
- **The stopped partition is still stopped.** A lower value only makes the wait end sooner.
