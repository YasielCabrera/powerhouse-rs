//! For the tests of the limits, also the ones inside of the crate.
use ph_model::{Change, Edit, Model, ModelError, Value, json};
use std::collections::BTreeMap;

/// Reduce these actions alone and in batches, until the model refuses one with
/// an error of the host. Both give the same. The result has the answers of each
/// action and the number of rows of each batch.
pub fn both_ways(
    model: &Model,
    actions: &[Value],
) -> (Vec<ph_model::Result<Vec<Value>>>, Vec<usize>) {
    let first = json!({"global":model.initial("global"), "local":model.initial("local")});
    let scope = |action: &Value| action["scope"].as_str().unwrap().to_owned();
    let stops = |error: &ModelError| matches!(error, ModelError::Host(_));

    let (mut state, mut checked) = (first.clone(), BTreeMap::new());
    let (mut alone, mut texts) = (vec![], vec![]);
    for action in actions {
        let checked = checked.entry(scope(action)).or_default();
        let own = &mut state[scope(action)];
        let next = model.reduce_checked(own, checked, action, &Value::Null);
        alone.push(next.map(|next| {
            *own = next.state;
            next.dispatches
        }));
        texts.push(own.to_string());
        if alone.last().unwrap().as_ref().is_err_and(stops) {
            break;
        }
    }

    let (mut state, mut checked) = (first, BTreeMap::new());
    let (mut rows, mut batches) = (vec![], vec![]);
    while rows.len() < alone.len() {
        let rest = &actions[rows.len()..];
        // After no answer, the replay uses single calls.
        let mut answers = match batches.last() {
            Some(0) => vec![],
            _ => model.reduce_batch(&state, rest),
        };
        batches.push(answers.len());
        if answers.is_empty() {
            let action = &rest[0];
            let own = &state[scope(action)];
            let next = model.reduce(own, action, &Value::Null);
            answers.push(next.map(|next| Edit {
                change: Change::between(own, &next.state),
                dispatches: next.dispatches,
            }));
        }
        for (action, answer) in rest.iter().zip(answers) {
            let checked = checked.entry(scope(action)).or_default();
            let own = &mut state[scope(action)];
            let row = model.apply(own, checked, action, answer);
            assert_eq!(Some(&row), alone.get(rows.len()), "row {}", rows.len());
            let stop = row.as_ref().is_err_and(stops);
            // `==` takes -0.0 for 0.0.
            let text = own.to_string();
            assert!(stop || text == texts[rows.len()]);
            rows.push(row);
            if stop {
                break;
            }
        }
    }
    (alone, batches)
}
