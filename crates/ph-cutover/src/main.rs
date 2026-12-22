//! Read-only inspector. Traffic management belongs to the embedding ingress.
use anyhow::{Context, Result, ensure};
use clap::Parser;
use ph_cutover::{Scope, compare};
use ph_remote::{Client, Graphql};
use std::path::PathBuf;
#[derive(Parser)]
#[command(about = "Compare a closed collection on two Reactor GraphQL endpoints")]
struct Args {
    /// JSON profile with drive, include, models and optional pageSize.
    #[arg(long)]
    profile: PathBuf,
    #[arg(long)]
    primary: String,
    #[arg(long)]
    candidate: String,
    /// Environment variable names, each containing an Authorization header.
    #[arg(long)]
    primary_auth_env: Option<String>,
    #[arg(long)]
    candidate_auth_env: Option<String>,
}
fn peer(url: &str, auth: Option<String>) -> Result<Client> {
    let mut transport = Graphql::new(url)?;
    if let Some(key) = auth {
        transport = transport
            .authenticated(move || std::env::var(&key).context("authorization not available"));
    }
    Ok(Client::from(transport))
}
#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let scope: Scope = serde_json::from_slice(&std::fs::read(args.profile)?)?;
    let primary = peer(&args.primary, args.primary_auth_env)?;
    let candidate = peer(&args.candidate, args.candidate_auth_env)?;
    ensure!(
        primary.transport().endpoint() != candidate.transport().endpoint(),
        "identical endpoints"
    );
    let checkpoint = compare(&primary, &candidate, &scope).await?;
    println!("{}", serde_json::to_string_pretty(&checkpoint)?);
    Ok(())
}
