// Compile just the board family into this standalone guest.
#[cfg(target_arch = "wasm32")]
#[path = "../src/board.rs"]
mod board;

ph_model::export_models!(board::models);
