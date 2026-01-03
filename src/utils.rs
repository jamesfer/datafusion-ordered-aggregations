use crate::generated_source::{GeneratedTableProvider, RowOrdering};
use arrow_cast::pretty::pretty_format_batches;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::Result;
use datafusion::dataframe::DataFrame;
use datafusion::physical_plan::{displayable, ExecutionPlan, ExecutionPlanProperties};
use datafusion::prelude::{SessionConfig, SessionContext};
use std::sync::Arc;
use std::time::Duration;

pub fn make_context(rate: u64, duration_secs: u64, ordering: RowOrdering) -> Result<SessionContext> {
    let mut config = SessionConfig::new()
        .with_target_partitions(1)
        .with_coalesce_batches(false);
    config.options_mut().optimizer.prefer_hash_join = false;
    config.options_mut().optimizer.enable_piecewise_merge_join = true;

    let ctx = SessionContext::new_with_config(config);

    let table = Arc::new(GeneratedTableProvider::new(
        rate,
        duration_secs,
        ordering,
    ));
    ctx.register_table("people", table)?;
    Ok(ctx)
}

pub async fn format_physical_plan(df: DataFrame) -> Result<String> {
    let physical_plan = df.create_physical_plan().await?;

    let mut output = String::new();

    output.push_str(&format!("Optimized Physical Plan:\n{}\n",
        displayable(physical_plan.as_ref()).indent(true)));

    output.push_str("Plan with Output Orderings:\n");
    format_plan_with_orderings(physical_plan.as_ref(), 0, &mut output);
    output.push('\n');

    Ok(output)
}

fn format_plan_with_orderings(plan: &dyn ExecutionPlan, indent: usize, output: &mut String) {
    use std::fmt::Write;

    let indent_str = "  ".repeat(indent);
    write!(output, "{}{}", indent_str, plan.name()).ok();

    let output_ordering = plan.equivalence_properties().output_ordering();
    if let Some(ordering) = output_ordering {
        if !ordering.is_empty() {
            write!(output, " [ordering: ").ok();
            for (i, sort_expr) in ordering.iter().enumerate() {
                if i > 0 {
                    write!(output, ", ").ok();
                }
                write!(output, "{}", sort_expr).ok();
            }
            write!(output, "]").ok();
        }
    }
    writeln!(output).ok();

    for child in plan.children() {
        format_plan_with_orderings(child.as_ref(), indent + 1, output);
    }
}

pub fn format_incremental_status(time_to_first_item: &Duration) -> String {
    let status = if time_to_first_item < &Duration::from_secs(1) {
        format!("✅ Incremental, time to first item: {}ms\n", time_to_first_item.as_millis())
    } else {
        format!("❌ Incremental, time to first item: {}ms\n", time_to_first_item.as_millis())
    };
    format!("{}\n", status)
}

pub fn format_first_and_last_batches(batches: &[RecordBatch]) -> Result<String> {
    let mut output = String::new();

    if let Some(first_batch) = batches.first() {
        output.push_str("First batch\n");
        let display_batch = if first_batch.num_rows() > 10 {
            first_batch.slice(0, 10)
        } else {
            first_batch.clone()
        };
        output.push_str(&format!("{}\n", pretty_format_batches(&[display_batch])?));
    }

    if let Some(last_batch) = batches.last() {
        output.push_str("Last batch\n");
        let display_batch = if last_batch.num_rows() > 10 {
            last_batch.slice(last_batch.num_rows() - 10, 10)
        } else {
            last_batch.clone()
        };
        output.push_str(&format!("{}\n", pretty_format_batches(&[display_batch])?));
    }

    Ok(output)
}
