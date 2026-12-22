//! Processor and catch-up status shared by GraphQL and Connect RPC.
use crate::{Result, Runner, Value, json};

/// `failed` tells whether the task that runs a processor has stopped.
pub async fn inspect_processors(
    field: &str,
    thread: &str,
    head: u64,
    runners: &[Runner],
    failed: impl Fn(&str) -> bool,
) -> Result<Value> {
    let mut results = Vec::new();
    for r in runners {
        if field == "catchUpStatus" {
            // Parked processors do not catch up. Their own status shows them.
            let cp = r.checkpoint().await?.ordinal;
            let active = r.records().await?.into_iter().filter(|r| r.error.is_none());
            let applied = active.map(|r| r.ordinal).min().unwrap_or(cp).min(cp);
            let timing = r.timing(cp, head);
            results.push(json!({"consumerId":r.name(),"thread":thread,"appliedThrough":applied,"trackedAbove":0,
                "lastAdvanceUtcMs":timing["lastBatch"]["atUtcMs"].as_u64().unwrap_or_default()}));
            continue;
        }
        let stopped = failed(r.name());
        for mut record in r.records().await? {
            if stopped && record.error.is_none() {
                record.error = Some(r.last_error().unwrap_or("processor failed".into()));
            }
            results.push(if field == "processorTiming" {
                let mut timing = if record.drive_id.is_empty() {
                    r.timing(record.ordinal, head)
                } else {
                    r.record_timing(&record.processor_id)
                        .snapshot(&record.processor_id, record.ordinal, head)
                };
                timing["name"] = json!(record.name);
                timing["factoryId"] = json!(r.name());
                timing["driveId"] = json!(record.drive_id);
                timing["phase"] = json!(record.phase(head));
                timing["runFrom"] = json!(record.run_from);
                timing["lastErrorTimestampUtcMs"] = json!(record.error_at_ms);
                timing
            } else {
                json!({"processorId":record.processor_id,"factoryId":r.name(),"driveId":record.drive_id,
                    "processorIndex":record.index,"lastOrdinal":record.ordinal,"status":record.status(),
                    "lastError":record.error,"lastErrorTimestampUtcMs":record.error_at_ms,"floor":record.floor,
                    "clearable":record.clearable,"runFrom":record.run_from,"phase":record.phase(head)})
            });
        }
    }
    Ok(match field {
        "processorTiming" => {
            json!({"level":"full","windowMs":60000,"head":head,"headKnown":true,"processors":results})
        }
        "catchUpStatus" => {
            json!({"watermark":{"head":head,"settledThrough":head,"waitingOn":[]},"consumers":results})
        }
        _ => Value::Array(results),
    })
}
