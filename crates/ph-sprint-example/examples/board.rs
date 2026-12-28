// Compile just the board family into this standalone guest.
#[path = "../src/board.rs"]
mod board;

ph_model::export_models!(board::models);
