// crates/domain/src/lib.rs
pub mod error;
pub mod models {
    pub mod account;
    pub mod entry;
    pub mod payment;
}

pub mod services {
    pub mod transfer;
}

pub mod ports {
    pub mod repository;
    pub use repository::LedgerRepository;
}
