use std::sync::{Arc};
use crate::utils::{format_first_and_last_batches, format_incremental_status, format_physical_plan, make_context};
use datafusion::arrow::array::RecordBatch;
use datafusion::dataframe::DataFrame;
use datafusion::error::{DataFusionError, Result};
use futures::StreamExt;
use generated_source::RowOrdering;
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tokio::time::sleep;

mod generated_source;
mod utils;

const RATE: u64 = 100;
const DURATION_SECS: u64 = 5;

#[tokio::main]
async fn main() -> Result<()> {
    let mut runner = Runner::new();

    //
    // These cases replicate aggregations to produce a timeseries graph.
    // The timestamp is both the group by and order by column.
    //
    runner.define_test_case(
        "timeseries_aggregation",
        RowOrdering::Timestamp,
        r#"
            SELECT
                timestamp,
                COUNT(*) as count
            FROM people
            GROUP BY 1
            ORDER BY 1 {{ord}}
        "#.replace("{{ord}}", &RowOrdering::Timestamp.as_dir_clause())
    ).await;

    runner.define_test_case(
        "timeseries_aggregation_by_city",
        RowOrdering::Timestamp,
        r#"
            SELECT
                timestamp,
                city,
                AVG(age) as avg_age,
                COUNT(*) as count
            FROM people
            GROUP BY 1, city
            ORDER BY 1 {{ord}}
        "#.replace("{{ord}}", &RowOrdering::Timestamp.as_dir_clause())
    ).await;

    runner.define_test_case(
        "timeseries_aggregation_by_city_with_order",
        RowOrdering::Timestamp,
        r#"
            SELECT
                timestamp,
                city,
                AVG(age) as avg_age,
                COUNT(*) as count
            FROM people
            GROUP BY 1, city
            ORDER BY 1 {{ord}}, city DESC
        "#.replace("{{ord}}", &RowOrdering::Timestamp.as_dir_clause())
    ).await;

    runner.define_test_case(
        "timeseries_aggregation_by_truncated_timestamp",
        RowOrdering::Timestamp,
        r#"
            SELECT
                cast(timestamp / 1000 as int) * 1000 as timestamp,
                city,
                AVG(age) as avg_age,
                COUNT(*) as count
            FROM people
            GROUP BY 1, city
            ORDER BY 1 {{ord}}
        "#.replace("{{ord}}", &RowOrdering::Timestamp.as_dir_clause())
    ).await;

    runner.define_test_case(
        "timeseries_aggregation_by_timestamp_bucket",
        RowOrdering::Timestamp,
        r#"
            SELECT
                timestamp_bucket as timestamp,
                city,
                AVG(age) as avg_age,
                COUNT(*) as count
            FROM people
            GROUP BY 1, city
            ORDER BY 1 {{ord}}
        "#.replace("{{ord}}", &RowOrdering::Timestamp.as_dir_clause())
    ).await;

    runner.define_test_case(
        "timeseries_aggregation_by_timestamp_bucket_order_by_city",
        RowOrdering::Timestamp,
        r#"
            SELECT
                timestamp_bucket as timestamp,
                city,
                AVG(age) as avg_age,
                COUNT(*) as count
            FROM people
            GROUP BY 1, city
            ORDER BY 1 {{ord}}, city DESC
        "#.replace("{{ord}}", &RowOrdering::Timestamp.as_dir_clause())
    ).await;

    //
    // In these cases, the data is partially sorted by id, but fully sorted by id_bucket.
    // There is a guarantee that an id from the first bucket will not appear once the first
    // id_bucket has finished.
    //
    runner.define_test_case(
        "id_aggregation_by_bucket",
        RowOrdering::Id,
        r#"
            SELECT
                id_bucket,
                id,
                AVG(age) as avg_age,
                COUNT(*) as count
            FROM people
            GROUP BY 1, 2
        "#.replace("{{ord}}", &RowOrdering::Id.as_dir_clause())
    ).await;

    runner.define_test_case(
        "id_aggregation_by_bucket_with_order_by",
        RowOrdering::Id,
        r#"
            SELECT
                id_bucket,
                id,
                AVG(age) as avg_age,
                COUNT(*) as count
            FROM people
            GROUP BY 1, 2
            ORDER BY 1 {{ord}}, 2
        "#.replace("{{ord}}", &RowOrdering::Id.as_dir_clause())
    ).await;

    // A multi-layer aggregation that first aggregates per id, then per bucket, then combines
    // the bucket aggregates into a global aggregation. Emits incremental results once per bucket.
    runner.define_test_case(
        "multi_layer_id_aggregation",
        RowOrdering::Id,
        r#"
            -- Aggregate per key and bucket
            with a as (
                SELECT
                    id,
                    id_bucket,
                    AVG(age) as avg_age,
                    COUNT(*) as count
                FROM people
                GROUP BY id, id_bucket
            )
            -- Combine individual aggregated rows per per bucket
            ,b as (
                SELECT
                    id_bucket,
                    COUNT(*) FILTER (WHERE avg_age > 65) as count_over_65,
                    SUM(count) as count
                FROM a
                GROUP BY id_bucket
            )
            -- Combine partial results per bucket with all of the previous buckets to produce
            -- a running incremental aggregation
            SELECT
                id_bucket,
                SUM(count_over_65) over (
                    ORDER BY id_bucket {{ord}}
                    GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                ) count_over_65,
                SUM(count) over (
                    ORDER BY id_bucket {{ord}}
                    GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                ) as sum_count
            FROM b
        "#.replace("{{ord}}", &RowOrdering::Id.as_dir_clause())
    ).await;

    //
    // This is an aggregation of time ordered data, where the final aggregation is not partitioned
    // by time like the time series cases.
    //
    runner.define_test_case(
        "time_ordered_global_aggregation",
        RowOrdering::Timestamp,
        r#"
            with
            all_generation_ids as (
                SELECT generation_id
                FROM UNNEST(range(1700000, 1700050)) AS t(generation_id)
            )
            ,input as (
                SELECT
                    city,
                    timestamp_bucket as generation_id
                FROM people
            )
            -- Partially aggregate per key and generation
            ,a as (
                SELECT
                    city,
                    generation_id,
                    COUNT(*) as count
                FROM input
                GROUP BY city, generation_id
            )
            -- Incrementally merge aggregates to find the total city for all generations up to
            -- the current
            ,b as (
                SELECT
                    city,
                    generation_id,
                    SUM(count) OVER (
                        PARTITION BY city
                        ORDER BY generation_id {{ord}}
                        GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                    ) as sum_count
                FROM a
            )
            -- Join on all generations to fill in gaps
            ,c as (
                SELECT
                    b.city,
                    b.generation_id as original_generation_id,
                    b.sum_count,
                    all.generation_id as displaced_generation_id
                FROM all_generation_ids all
                LEFT JOIN b ON all.generation_id >= b.generation_id
            )
            -- Filter to only include the last value per generation
            ,d as (
                SELECT
                    city,
                    displaced_generation_id as generation_id,
                    LAST_VALUE(sum_count ORDER BY original_generation_id {{ord}}) as sum_count
                FROM c
                GROUP BY city, displaced_generation_id
            )
            select * from d
        "#.replace("{{ord}}", &RowOrdering::Timestamp.as_dir_clause())
    ).await;

    runner.define_test_case(
        "time_ordered_aggregation_plus_top_k",
        RowOrdering::Timestamp,
        r#"
            with
            all_generation_ids as (
                SELECT generation_id
                FROM UNNEST(range(1700000, 1700050)) AS t(generation_id)
            )
            ,input as (
                SELECT
                    city,
                    timestamp_bucket as generation_id
                FROM people
            )
            -- Partially aggregate per key and generation
            ,a as (
                SELECT
                    city,
                    generation_id,
                    COUNT(*) as count
                FROM input
                GROUP BY city, generation_id
            )
            -- Incrementally merge aggregates
            ,b as (
                SELECT
                    city,
                    generation_id,
                    SUM(count) OVER (
                        PARTITION BY city
                        ORDER BY generation_id {{ord}}
                        GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                    ) as sum_count
                FROM a
            )
            -- Generate sorted row numbers per generation
            ,c as (
                SELECT
                    city,
                    generation_id,
                    sum_count,
                    ROW_NUMBER() OVER (
                        PARTITION BY generation_id
                        ORDER BY sum_count DESC
                    ) as row_num
                FROM b
            )
            -- Apply top k to each generation by filtering on row_num
            ,d as (
                SELECT
                    city,
                    generation_id,
                    sum_count,
                    row_num
                FROM c
                WHERE row_num <= 3
            )
            ,e as (
                SELECT
                    d.city,
                    d.generation_id as original_generation_id,
                    d.sum_count,
                    all.generation_id as displaced_generation_id
                FROM all_generation_ids all
                LEFT JOIN d ON all.generation_id >= d.generation_id
            )
            ,f as (
                SELECT
                    city,
                    displaced_generation_id as generation_id,
                    LAST_VALUE(sum_count ORDER BY original_generation_id {{ord}}) as sum_count
                FROM e
                GROUP BY city, displaced_generation_id
            )
            ,g as (
                SELECT
                    city,
                    generation_id,
                    sum_count,
                    ROW_NUMBER() OVER (
                        PARTITION BY generation_id
                        ORDER BY sum_count DESC
                    ) as row_num
                FROM f
            )
            ,h as (
                SELECT
                    city,
                    generation_id,
                    sum_count,
                    row_num
                FROM g
                WHERE row_num <= 3
            )
            select * from h
        "#.replace("{{ord}}", &RowOrdering::Timestamp.as_dir_clause())
    ).await;

    runner.define_test_case(
        "time_ordered_aggregation_plus_top_k_without_partition",
        RowOrdering::Timestamp,
        r#"
            with
            all_generation_ids as (
                SELECT generation_id
                FROM UNNEST(range(1700000, 1700050)) AS t(generation_id)
            )
            ,input as (
                SELECT
                    city,
                    timestamp_bucket as generation_id
                FROM people
            )
            -- Partially aggregate per key and generation
            ,a as (
                SELECT
                    city,
                    generation_id,
                    COUNT(*) as count
                FROM input
                GROUP BY city, generation_id
            )
            -- Incrementally merge aggregates
            ,b as (
                SELECT
                    city,
                    generation_id,
                    SUM(count) OVER (
                        PARTITION BY city
                        ORDER BY generation_id {{ord}}
                        GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                    ) as sum_count
                FROM a
            )
            select * from b
        "#.replace("{{ord}}", &RowOrdering::Timestamp.as_dir_clause())
    ).await;

    runner.wait_for_all().await;

    Ok(())
}

struct Runner {
    multi: MultiProgress,
    join_set: JoinSet<()>,
    progress_bars: Arc<Mutex<Vec<ProgressBar>>>
}

impl Runner {
    pub fn new() -> Runner {
        Runner {
            multi: MultiProgress::new(),
            join_set: JoinSet::new(),
            progress_bars: Arc::new(Mutex::new(Vec::<ProgressBar>::new())),
        }
    }

    pub async fn wait_for_all(mut self) {
        // Spawn a thread to tick each of the progress bars together
        self.join_set.spawn({
            let progress_bars = self.progress_bars.clone();

            async move {
                let mut all_finished = false;
                while !all_finished {
                    let progress_bars = progress_bars.lock().await;
                    if !progress_bars.is_empty() {
                        all_finished = true;
                        for progress_bar in progress_bars.iter() {
                            progress_bar.tick();

                            if !progress_bar.is_finished() {
                                all_finished = false;
                            }
                        }
                    }

                    sleep(Duration::from_millis(100)).await;
                }
            }
        });

        self.join_set.join_all().await;
    }

    pub async fn define_test_case(
        &mut self,
        name: impl Into<String>,
        ordering: RowOrdering,
        sql: impl Into<String>,
    ) {
        let name = name.into();
        let sql = sql.into();
        let multi = self.multi.clone();
        let progress_bar = self.create_progress_bar(&name).await;

        self.join_set.spawn(async move {

            match Self::test_body(&name, ordering, &sql, progress_bar.clone()).await {
                Ok((content, first_batch_time)) => {
                    let _ = multi.println(content);

                    // Sleep to ensure the progress bars are correctly updated
                    sleep(Duration::from_millis(100)).await;
                    Self::finish_progress_bar(&progress_bar, &name, &first_batch_time, None);
                }
                Err(e) => {
                    Self::finish_progress_bar(&progress_bar, &name, &None, Some(e));
                }
            }

            ()
        });
    }

    async fn test_body(
        name: &str,
        ordering: RowOrdering,
        sql: &str,
        progress_bar: ProgressBar
    ) -> Result<(String, Option<Duration>)> {
        // Define the DataFusion context
        let ctx = make_context(RATE, DURATION_SECS, ordering)?;
        let df = ctx.sql(&sql).await?;

        let start_time = Instant::now();
        let mut first_batch_time = None;
        let mut stream = df.clone().execute_stream().await?;

        // Collect the stream into a vec
        let mut batches = vec![];
        while let Some(result) = stream.next().await {
            let batch = result?;

            if first_batch_time.is_none() {
                first_batch_time = Some(start_time.elapsed());
                Self::update_progress_bar(&progress_bar, &name, &first_batch_time);
            }

            batches.push(batch);
        }

        let output = Self::format_output(&name, &df, &first_batch_time, &batches).await?;
        Ok((output, first_batch_time))
    }

    async fn create_progress_bar(&self, name: &String) -> ProgressBar {
        let progress_bar = self.multi.add(ProgressBar::new_spinner());
        let spinner_style = ProgressStyle::default_spinner()
            .tick_chars("⠁⠂⠄⡀⢀⠠⠐⠈ ")
            .template("{spinner:.green} {wide_msg}")
            .unwrap();
        progress_bar.set_style(spinner_style);
        progress_bar.set_message(name.clone());
        // progress_bar.enable_steady_tick(Duration::from_millis(100));

        // Add to list
        let mut progress_bars = self.progress_bars.lock().await;
        progress_bars.push(progress_bar.clone());

        progress_bar
    }

    fn update_progress_bar(
        progress_bar: &ProgressBar,
        name: &str,
        first_batch_time: &Option<Duration>,
    ) {
        if let Some(first_batch_time) = first_batch_time {
            let status = format_incremental_status(first_batch_time);
            let message = format!("{} - {}", name, status);
            progress_bar.set_message(message)
        }
    }

    fn finish_progress_bar(
        progress_bar: &ProgressBar,
        name: &str,
        first_batch_time: &Option<Duration>,
        err: Option<DataFusionError>,
    ) {
        if let Some(err) = err {
            progress_bar.finish_with_message(format!("✗ {}: {}", name, err));
        } else {
            let message = if let Some(first_batch_time) = first_batch_time {
                let status = format_incremental_status(first_batch_time);
                let message = format!("{} - {}", name, status);
                message
            } else {
                name.to_string()
            };
            progress_bar.finish_with_message(format!("✓ {}", message));
        }
    }

    async fn format_output(
        name: &str,
        df: &DataFrame,
        first_batch_time: &Option<Duration>,
        batches: &Vec<RecordBatch>,
    ) -> Result<String> {
        let mut content = String::new();

        // Add title
        let bar = "=".repeat(name.len() + 10);
        content.push_str(&format!("{}\n", &bar));
        content.push_str(&format!("=    {}    =\n", name));
        content.push_str(&format!("{}\n", &bar));
        content.push_str("\n");

        // Add body
        if let Some(first_batch_time) = first_batch_time {
            content.push_str(&format_incremental_status(first_batch_time));
        }
        content.push_str(&format_physical_plan(df.clone()).await?);
        content.push_str(&format_first_and_last_batches(&batches)?);

        content.push_str("\n");
        content.push_str("\n");

        Ok(content)
    }
}
