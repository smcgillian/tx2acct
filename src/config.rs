/// Application configuration values.
pub struct Config {
    /// Controls how input transactions are loaded.
    ///
    /// - `-1`: read the entire input to EOF
    /// - `0`: invalid configuration
    /// - `> 0`: read that many records per batch
    pub read_batch_size: i32,
}

impl Config {
    /// Loads the application configuration.
    ///
    /// This currently returns a hard-coded configuration value.
    pub fn load() -> Self {
        Self { read_batch_size: 1 }
    }
}
