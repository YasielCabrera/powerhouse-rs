use ledger::{Action, Entry, Ledger};

fn main() -> Result<(), &'static str> {
    let mut sprint = Ledger::default();
    sprint.apply(Action::SetTitle {
        title: "Iteration 1".into(),
    })?;
    sprint.apply(Action::AddEntry(Entry {
        id: "p1".into(),
        label: "Ship the prototype".into(),
        points: 5,
    }))?;
    assert_eq!(sprint.total, 5);
    println!("{}", serde_json::json!(sprint));
    Ok(())
}
