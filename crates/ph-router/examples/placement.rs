use ph_router::{DocumentKey, Result, bucket, collection};
use std::io::{self, BufRead};
fn main() -> Result<()> {
    for line in io::stdin().lock().lines() {
        let (drive, branch, n): (String, String, usize) = serde_json::from_str(&line?)?;
        let key = collection(&DocumentKey::new(drive, branch))?;
        println!("{}", serde_json::to_string(&(&key, bucket(&key, n)?))?);
    }
    Ok(())
}
