use ph_extensions::{Priority, Result};
use std::io::{self, BufRead};
fn main() -> Result<()> {
    let c = Priority::default();
    for line in io::stdin().lock().lines() {
        c.tick(serde_json::from_str(&line?)?);
        println!("{}", c.status());
    }
    Ok(())
}
