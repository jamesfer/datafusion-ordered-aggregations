use std::any::Any;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use rand::prelude::StdRng;
use datafusion::common;
use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray, UInt64Array};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::TableType;
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalSortExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::arrow::compute::SortOptions;
use datafusion::physical_expr::expressions::col;
use datafusion::execution::SendableRecordBatchStream;
use futures::{stream, StreamExt};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use rand::{Rng, SeedableRng};

#[derive(Debug, Clone, Copy)]
pub enum RowOrdering {
    Timestamp,
    Id,
    Random,
}

impl RowOrdering {
    pub fn as_sort_options(&self) -> SortOptions {
        SortOptions::default()
            .asc()
            .nulls_first()
    }

    pub fn as_dir_clause(&self) -> String {
        format!("{}", self.as_sort_options())
    }

    pub fn physical_ordering(&self, schema: &Schema) -> Vec<Vec<PhysicalSortExpr>> {
        match self {
            RowOrdering::Random => vec![],
            RowOrdering::Timestamp => {
                ["timestamp", "timestamp_bucket"].into_iter()
                    .flat_map(|col_name| schema.column_with_name(col_name))
                    .map(|(_, field)| self.physical_ordering_for(field.name(), schema))
                    // For timestamp ordering, each column is fully ordered in the dataset, so both get
                    // to be independent entries in the results
                    .map(|sort_expr| vec![sort_expr])
                    .collect::<Vec<_>>()
            }
            RowOrdering::Id => {
                // When ordering by id, only the id_bucket column is fully ordered. The id column is
                // only ordered within each id_bucket.
                let id_bucket_ord = schema.column_with_name("id_bucket")
                    .map(|(_, field)| self.physical_ordering_for(field.name(), schema));
                let Some(id_bucket_ord) = id_bucket_ord else {
                    return vec![];
                };

                let id_ord = schema.column_with_name("id")
                    .map(|(_, field)| self.physical_ordering_for(field.name(), schema));

                vec![
                    match id_ord {
                        None => vec![id_bucket_ord],
                        Some(id_ord) => vec![id_bucket_ord, id_ord],
                    }
                ]
            }
        }
    }

    fn physical_ordering_for(&self, col_name: &str, schema: &Schema) -> PhysicalSortExpr {
        let sort_options = self.as_sort_options();
        let col_expr = col(col_name, schema).unwrap();
        PhysicalSortExpr::new(col_expr, sort_options.clone())
    }

    // pub fn ordered_columns(&self) -> Vec<&'static str> {
    //     match self {
    //         RowOrdering::Timestamp => vec!["timestamp", "timestamp_bucket"],
    //         RowOrdering::Id => vec!["id", "id_bucket"],
    //         RowOrdering::Random => vec![]
    //     }
    // }
}

fn generate_batches(
    schema: SchemaRef,
    batch_size: usize,
    num_batches: u64,
    ordering: RowOrdering,
) -> common::Result<Vec<RecordBatch>> {
    let mut rng = StdRng::seed_from_u64(0);
    let mut batches = Vec::with_capacity(num_batches as usize);

    for batch_idx in 0..num_batches {
        let batch = generate_single_batch(
            schema.clone(),
            batch_size,
            ordering,
            batch_idx,
            num_batches,
            &mut rng,
        )?;
        batches.push(batch);
    }

    Ok(batches)
}

fn generate_single_batch(
    schema: SchemaRef,
    batch_size: usize,
    ordering: RowOrdering,
    batch_idx: u64,
    num_batches: u64,
    rng: &mut StdRng,
) -> common::Result<RecordBatch> {
    let names = vec!["Alice", "Bob", "Charlie", "Diana", "Eve", "Frank", "Grace", "Henry"];
    let cities = vec!["New York", "London", "Tokyo", "Paris", "Sydney", "Berlin", "Toronto"];

    const TIMESTAMP_MIN: u64 = 1700000000;
    const TIMESTAMP_MAX: u64 = 1700050000;
    const ID_BUCKET_BITS: u32 = 8;  // 8 bits for bucket (0-255)
    const ID_BUCKET_MAX: u64 = 1 << ID_BUCKET_BITS;  // 256
    const ID_HIGH_BITS: u32 = 16;  // 16 bits for the random part
    const ID_HIGH_MAX: u64 = 1 << ID_HIGH_BITS;  // 65k

    // Generate ID buckets first (lower bits of the ID)
    let id_bucket_range = match ordering {
        RowOrdering::Id => {
            let range_size = ID_BUCKET_MAX / num_batches;
            let range_start = batch_idx * range_size;
            let range_end = range_start + range_size;
            range_start..range_end
        },
        _ => 0..ID_BUCKET_MAX,
    };
    let mut id_buckets: Vec<u64> = (0..batch_size)
        .map(|_| rng.gen_range(id_bucket_range.clone()))
        .collect();

    // Sort ID buckets if ordered by ID
    if matches!(ordering, RowOrdering::Id) {
        id_buckets.sort_unstable();
    }

    // Generate high-order bits for IDs
    let mut id_high_bits: Vec<u64> = (0..batch_size)
        .map(|_| rng.gen_range(0..ID_HIGH_MAX))
        .collect();

    // Sort high bits if ordered by ID (so IDs are sorted within each bucket)
    if matches!(ordering, RowOrdering::Id) {
        id_high_bits.sort_unstable();
    }

    // Combine high bits and buckets to create final IDs
    // ID structure: [high_bits (16 bits)][bucket (8 bits)]
    let ids: Vec<u64> = id_high_bits.iter()
        .zip(id_buckets.iter())
        .map(|(high, bucket)| (high << ID_BUCKET_BITS) | bucket)
        .collect();

    // Generate timestamps column
    let timestamp_range = match ordering {
        RowOrdering::Timestamp => {
            let range_size = (TIMESTAMP_MAX - TIMESTAMP_MIN) / num_batches;
            let range_start = TIMESTAMP_MIN + (batch_idx * range_size);
            let range_end = range_start + range_size;
            range_start..range_end
        }
        _ => {
            TIMESTAMP_MIN..TIMESTAMP_MAX
        }
    };
    let mut timestamps: Vec<u64> = (0..batch_size)
        .map(|_| {
            let timestamp = rng.gen_range(timestamp_range.clone());
            (timestamp / 100) * 100
        })
        .collect();

    // Sort timestamps if ordered by timestamp
    if matches!(ordering, RowOrdering::Timestamp) {
        timestamps.sort_unstable();
    }

    // Generate timestamp buckets from timestamps
    let timestamp_buckets: Vec<u64> = timestamps.iter().map(|ts| ts / 1000).collect();

    // Generate other columns
    let name_values: Vec<&str> = (0..batch_size)
        .map(|_| names[rng.gen_range(0..names.len())])
        .collect();

    let ages: Vec<u64> = (0..batch_size)
        .map(|_| rng.gen_range(18..80))
        .collect();

    let city_values: Vec<&str> = (0..batch_size)
        .map(|_| cities[rng.gen_range(0..cities.len())])
        .collect();

    // Create the record batch
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(UInt64Array::from(ids)) as ArrayRef,
            Arc::new(UInt64Array::from(id_buckets)) as ArrayRef,
            Arc::new(UInt64Array::from(timestamps)) as ArrayRef,
            Arc::new(UInt64Array::from(timestamp_buckets)) as ArrayRef,
            Arc::new(StringArray::from(name_values)) as ArrayRef,
            Arc::new(UInt64Array::from(ages)) as ArrayRef,
            Arc::new(StringArray::from(city_values)) as ArrayRef,
        ],
    )?)
}

#[derive(Debug)]
pub struct GeneratedTableProvider {
    schema: SchemaRef,
    rate: u64,
    duration_secs: u64,
    ordering: RowOrdering,
}

impl GeneratedTableProvider {
    pub fn new(rate: u64, duration_secs: u64, ordering: RowOrdering) -> Self {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new("id_bucket", DataType::UInt64, false),
            Field::new("timestamp", DataType::UInt64, false),
            Field::new("timestamp_bucket", DataType::UInt64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("age", DataType::UInt64, false),
            Field::new("city", DataType::Utf8, false),
        ]));

        Self {
            schema,
            rate,
            duration_secs,
            ordering,
        }
    }
}

#[async_trait]
impl TableProvider for GeneratedTableProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> common::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(GeneratedExec::new(
            self.schema.clone(),
            self.rate,
            self.duration_secs,
            self.ordering,
            projection.cloned(),
        )))
    }
}

#[derive(Debug)]
struct GeneratedExec {
    schema: SchemaRef,
    rate: u64,
    duration_secs: u64,
    ordering: RowOrdering,
    projection: Option<Vec<usize>>,
    properties: PlanProperties,
}

impl GeneratedExec {
    fn new(
        schema: SchemaRef,
        rate: u64,
        duration_secs: u64,
        ordering: RowOrdering,
        projection: Option<Vec<usize>>,
    ) -> Self {
        let projected_schema = match &projection {
            Some(proj) => Arc::new(schema.project(proj).unwrap()),
            None => schema.clone(),
        };

        let orderings = ordering.physical_ordering(&projected_schema);
        let properties = PlanProperties::new(
            EquivalenceProperties::new_with_orderings(projected_schema.clone(), orderings),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
            // Boundedness::Unbounded { requires_infinite_memory: false},
        );

        Self {
            schema,
            rate,
            duration_secs,
            ordering,
            projection,
            properties,
        }
    }

    fn projected_schema(&self) -> SchemaRef {
        match &self.projection {
            Some(proj) => Arc::new(self.schema.project(proj).unwrap()),
            None => self.schema.clone(),
        }
    }
}

impl DisplayAs for GeneratedExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "GeneratedExec: rate={}, duration={}, ordering={:?}",
            self.rate, self.duration_secs, self.ordering
        )
    }
}

impl ExecutionPlan for GeneratedExec {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        "GeneratedExec"
    }

    fn properties(&self) -> &PlanProperties {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> common::Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<datafusion::execution::TaskContext>,
    ) -> common::Result<SendableRecordBatchStream> {
        let schema = self.projected_schema();
        let batches = generate_batches(
            self.schema.clone(),
            self.rate as usize,
            self.duration_secs + 1,
            self.ordering,
        )?;

        let projected_batches: Vec<RecordBatch> = if let Some(proj) = &self.projection {
            batches
                .into_iter()
                .map(|batch| batch.project(proj))
                .collect::<Result<Vec<_>, _>>()?
        } else {
            batches
        };

        let stream = stream::iter(projected_batches.into_iter().enumerate())
            .then(|(idx, batch)| async move {
                if idx > 0 {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Ok(batch)
            });

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
