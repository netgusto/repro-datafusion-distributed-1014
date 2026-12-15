use std::fs::File;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::DataFusionError;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::GreedyMemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use datafusion_distributed::{
    DistributedExt, SessionStateBuilderExt, Worker, WorkerQueryContext, WorkerResolver,
    WorkerSessionBuilder,
};
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use url::Url;

/// A worker with a 1.5 MiB memory pool and a disk manager, so the join spills its left side.
#[derive(Clone)]
struct SmallPoolWorker;

#[async_trait]
impl WorkerSessionBuilder for SmallPoolWorker {
    async fn build_session_state(
        &self,
        ctx: WorkerQueryContext,
    ) -> Result<SessionState, DataFusionError> {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(1536 * 1024)))
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
            )
            .build_arc()?;
        Ok(ctx.builder.with_runtime_env(runtime).build())
    }
}

#[derive(Clone)]
struct Workers(Vec<Url>);

impl WorkerResolver for Workers {
    fn get_urls(&self) -> Result<Vec<Url>, DataFusionError> {
        Ok(self.0.clone())
    }
}

#[tokio::main]
async fn main() {
    // Eight Parquet files with wide rows. Only the last file has ids >= 10000, so only one
    // partition of the join has output.
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("pad", DataType::Utf8, false),
    ]));
    for file in 0..8i64 {
        let ids: Vec<i64> = match file {
            7 => (10_000..10_080).collect(),
            _ => (file * 40..(file + 1) * 40).collect(),
        };
        // Each value is different, so that the rows do not share one dictionary value.
        let pads: Vec<String> = ids
            .iter()
            .map(|id| format!("{id}{}", "x".repeat(8_000)))
            .collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(pads)),
            ],
        )
        .unwrap();
        let path = dir.path().join(format!("{file}.parquet"));
        let mut writer =
            ArrowWriter::try_new(File::create(path).unwrap(), Arc::clone(&schema), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    // Two workers on localhost.
    let mut urls = Vec::new();
    for _ in 0..2 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        urls.push(Url::parse(&format!("http://127.0.0.1:{port}")).unwrap());
        let service = Worker::from_session_builder(SmallPoolWorker).into_worker_server();
        tokio::spawn(
            Server::builder()
                .add_service(service)
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    // The nested loop join (a.id < b.id) is below a hash shuffle, the input of the outer join.
    let queries = [
        ("FULL", "FULL JOIN tbl b ON a.id < b.id AND b.id >= 10000"),
        (
            "INNER",
            "JOIN tbl b ON a.id < b.id AND a.id + b.id >= 10050",
        ),
    ];
    // (dynamic_task_count, dynamic_bytes_ready_sample_percentage). 0.2 is the default.
    let configs = [(true, 0.2), (true, 0.1), (true, 0.0), (false, 0.2)];
    let table = format!("{}/", dir.path().display());

    for (join_type, join) in queries {
        for (dynamic_task_count, sample_percentage) in configs {
            let state = SessionStateBuilder::new()
                .with_default_features()
                .with_config(SessionConfig::new().with_target_partitions(8))
                .with_distributed_planner()
                .with_distributed_worker_resolver(Workers(urls.clone()))
                .with_distributed_dynamic_task_count(dynamic_task_count)
                .unwrap()
                .with_distributed_dynamic_bytes_ready_sample_percentage(sample_percentage)
                .unwrap()
                // One partition for each file.
                .with_distributed_file_scan_config_bytes_per_partition(1)
                .unwrap()
                .build();
            let ctx = SessionContext::new_with_state(state);
            ctx.register_parquet("tbl", &table, ParquetReadOptions::default())
                .await
                .unwrap();
            // The join output keeps the wide column, so its left side does not fit in the pool.
            let sql = format!(
                "SELECT count(*), sum(x.len) FROM tbl r LEFT JOIN \
                 (SELECT b.id AS bid, length(coalesce(a.pad, b.pad)) AS len FROM tbl a {join}) x \
                 ON r.id = x.bid"
            );
            let start = Instant::now();
            let query = ctx.sql(&sql).await.unwrap().collect();
            let outcome = match timeout(Duration::from_secs(20), query).await {
                Ok(Ok(_)) => format!("ok in {:.0?}", start.elapsed()),
                Ok(Err(error)) => format!("error: {error}"),
                Err(_) => "STUCK, no result after 20 s".to_string(),
            };
            println!(
                "{join_type:5} dynamic_task_count={dynamic_task_count:5} \
                 sample_percentage={sample_percentage:4}: {outcome}"
            );
        }
    }
}
