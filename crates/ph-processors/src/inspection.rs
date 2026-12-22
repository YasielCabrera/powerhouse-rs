//! Processor and catch-up status shared by GraphQL and Connect RPC.
use crate::{Result, Runner, Value, json};

pub async fn inspect_processors(
    field: &str,
    thread: &str,
    head: u64,
    runners: &[Runner],
    failed: impl Fn(&str) -> bool,
) -> Result<Value> {
    let mut results = Vec::new();
    for (index, r) in runners.iter().enumerate() {
        let cp = r.checkpoint().await?;
        let name = r.name();
        let timing = r.timing(cp.ordinal, head);
        let failing = !timing["lastErrorTimestampUtcMs"].is_null() || failed(name);
        results.push(match field{
                "processorTiming"=>timing,
                "catchUpStatus"=>json!({"consumerId":name,"thread":thread,"appliedThrough":cp.ordinal,
                    "trackedAbove":0,"lastAdvanceUtcMs":timing["lastBatch"]["atUtcMs"].as_u64().unwrap_or_default()}),
                _=>json!({"processorId":name,"factoryId":name,"driveId":"","processorIndex":index,
                    "lastOrdinal":cp.ordinal,"status":if failing{"error"}else{"active"},
                    "lastError":failing.then_some("processor failed"),"lastErrorTimestampUtcMs":timing["lastErrorTimestampUtcMs"],
                    "floor":0,"clearable":true,"runFrom":timing["runFrom"],"phase":timing["phase"]})
            });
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
