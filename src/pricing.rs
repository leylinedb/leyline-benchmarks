//! Customer list prices used for the cost estimates in reports.
//!
//! These are Leyline's published rates, the ones an organization is billed at
//! and the `ListRates` API returns. They are list prices: an estimate here
//! applies no free monthly allowance and no discount, so an invoice can only be
//! lower. Storage and import use decimal gigabytes (10^9 bytes), as billing does.

use serde::{Deserialize, Serialize};

/// Stored graph data and indexes, per decimal GB-month.
pub const STORAGE_USD_PER_GB_MONTH: f64 = 0.10;
/// Imported source bytes, per decimal GB.
pub const IMPORT_USD_PER_GB: f64 = 0.02;
/// Read units metered by queries and algorithms, per million.
pub const READ_UNIT_USD_PER_MILLION: f64 = 0.04;
/// Read requests, per million.
pub const READ_REQUEST_USD_PER_MILLION: f64 = 3.00;
/// Write requests, synchronous or queued, per million.
pub const WRITE_REQUEST_USD_PER_MILLION: f64 = 10.00;
/// Write units (nodes and relationships a statement wrote), per million.
pub const WRITE_UNIT_USD_PER_MILLION: f64 = 1.00;
/// Exported graphs, per decimal GB of the stored snapshot the export read.
pub const EXPORT_USD_PER_GB: f64 = 0.02;

const BYTES_PER_GB: f64 = 1e9;

/// The rates behind every estimate, written into each report that prices something.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct RateCard {
    pub storage_usd_per_gb_month: f64,
    pub import_usd_per_gb: f64,
    pub read_unit_usd_per_million: f64,
    pub read_request_usd_per_million: f64,
    pub write_request_usd_per_million: f64,
    pub write_unit_usd_per_million: f64,
    pub export_usd_per_gb: f64,
    pub basis: String,
}

impl RateCard {
    pub fn published() -> Self {
        Self {
            storage_usd_per_gb_month: STORAGE_USD_PER_GB_MONTH,
            import_usd_per_gb: IMPORT_USD_PER_GB,
            read_unit_usd_per_million: READ_UNIT_USD_PER_MILLION,
            read_request_usd_per_million: READ_REQUEST_USD_PER_MILLION,
            write_request_usd_per_million: WRITE_REQUEST_USD_PER_MILLION,
            write_unit_usd_per_million: WRITE_UNIT_USD_PER_MILLION,
            export_usd_per_gb: EXPORT_USD_PER_GB,
            basis: "Leyline published customer list prices; decimal GB; before free allowances and discounts"
                .to_string(),
        }
    }
}

/// Monthly storage charge for a graph's data plus its indexes.
pub fn storage_usd_per_month(stored_bytes: u64) -> f64 {
    stored_bytes as f64 / BYTES_PER_GB * STORAGE_USD_PER_GB_MONTH
}

/// One-time charge for importing `source_bytes` of source data.
pub fn import_usd(source_bytes: u64) -> f64 {
    source_bytes as f64 / BYTES_PER_GB * IMPORT_USD_PER_GB
}

/// Charge for `read_units` metered read units.
pub fn read_units_usd(read_units: u64) -> f64 {
    read_units as f64 / 1e6 * READ_UNIT_USD_PER_MILLION
}

/// Charge for `requests` read requests.
pub fn read_requests_usd(requests: u64) -> f64 {
    requests as f64 / 1e6 * READ_REQUEST_USD_PER_MILLION
}

/// Charge for `requests` write requests.
pub fn write_requests_usd(requests: u64) -> f64 {
    requests as f64 / 1e6 * WRITE_REQUEST_USD_PER_MILLION
}

/// Charge for `write_units` metered write units.
pub fn write_units_usd(write_units: u64) -> f64 {
    write_units as f64 / 1e6 * WRITE_UNIT_USD_PER_MILLION
}

/// Charge for exporting a graph whose stored snapshot (data plus indexes) is
/// `stored_bytes`. An export is billed on what it read, not on what it wrote.
pub fn export_usd(stored_bytes: u64) -> f64 {
    stored_bytes as f64 / BYTES_PER_GB * EXPORT_USD_PER_GB
}

/// What a set of queries metered.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct QueryUsage {
    pub read_requests: u64,
    pub write_requests: u64,
    /// Read units of reads and writes together.
    pub read_units: u64,
    pub write_units: u64,
}

impl QueryUsage {
    pub fn requests(&self) -> u64 {
        self.read_requests + self.write_requests
    }

    /// The list price of this usage: its requests plus the units they metered.
    pub fn usd(&self) -> f64 {
        read_requests_usd(self.read_requests)
            + write_requests_usd(self.write_requests)
            + read_units_usd(self.read_units)
            + write_units_usd(self.write_units)
    }

    /// The list price of a million requests shaped like these. Absent when
    /// there were no requests to average over.
    pub fn usd_per_million_requests(&self) -> Option<f64> {
        let requests = self.requests();
        (requests > 0).then(|| self.usd() / requests as f64 * 1e6)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() < 1e-9
    }

    #[test]
    fn storage_is_ten_cents_per_gb_month() {
        assert!(close(storage_usd_per_month(1_000_000_000), 0.10));
        assert!(close(storage_usd_per_month(100_000_000_000), 10.0));
        assert!(close(storage_usd_per_month(0), 0.0));
    }

    #[test]
    fn storage_uses_decimal_gigabytes() {
        // 50 GB is 50 * 10^9 bytes, not 50 GiB.
        assert!(close(storage_usd_per_month(50_000_000_000), 5.0));
        assert!(storage_usd_per_month(50 * (1 << 30)) > 5.0);
    }

    #[test]
    fn import_read_units_and_requests_use_the_rate_card() {
        assert!(close(import_usd(156_000_000_000), 3.12));
        assert!(close(read_units_usd(1_000_000), 0.04));
        assert!(close(read_units_usd(250_000_000), 10.0));
        assert!(close(read_requests_usd(1_000_000), 3.0));
        assert!(close(read_requests_usd(1_500), 0.0045));
    }

    #[test]
    fn published_card_matches_the_constants() {
        let card = RateCard::published();
        assert_eq!(card.storage_usd_per_gb_month, 0.10);
        assert_eq!(card.import_usd_per_gb, 0.02);
        assert_eq!(card.read_unit_usd_per_million, 0.04);
        assert_eq!(card.read_request_usd_per_million, 3.00);
        assert_eq!(card.write_request_usd_per_million, 10.00);
        assert_eq!(card.write_unit_usd_per_million, 1.00);
        assert_eq!(card.export_usd_per_gb, 0.02);
    }

    #[test]
    fn writes_and_exports_use_the_rate_card() {
        assert!(close(write_requests_usd(1_000_000), 10.0));
        assert!(close(write_units_usd(1_000_000), 1.0));
        // A 465 GB stored graph costs $9.30 to export, whatever the export wrote.
        assert!(close(export_usd(465_000_000_000), 9.30));
    }

    #[test]
    fn a_million_reads_cost_the_request_charge_plus_their_read_units() {
        // Point lookups at 3 read units each: $3.00 + 3M * $0.04/M = $3.12.
        let reads = QueryUsage {
            read_requests: 2_000,
            read_units: 6_000,
            ..QueryUsage::default()
        };
        assert!(close(reads.usd_per_million_requests().unwrap(), 3.12));
        // The estimate does not depend on how many requests the stage happened to send.
        let more = QueryUsage {
            read_requests: 2_000_000,
            read_units: 6_000_000,
            ..QueryUsage::default()
        };
        assert!(close(more.usd_per_million_requests().unwrap(), 3.12));
        assert!(close(more.usd(), 6.24));
    }

    #[test]
    fn a_million_writes_cost_more_than_a_million_reads() {
        // One write unit and two read units a write: $10 + $1 + $0.08.
        let writes = QueryUsage {
            write_requests: 1_000,
            read_units: 2_000,
            write_units: 1_000,
            ..QueryUsage::default()
        };
        assert!(close(writes.usd_per_million_requests().unwrap(), 11.08));
        // A mix is priced by its own proportions: 3 reads to 1 write.
        let mixed = QueryUsage {
            read_requests: 3_000,
            write_requests: 1_000,
            read_units: 8_000,
            write_units: 1_000,
        };
        let expected = (3.0 * 3.0 + 10.0 + 8.0 * 0.04 + 1.0) / 4.0;
        assert!(close(mixed.usd_per_million_requests().unwrap(), expected));
        assert_eq!(QueryUsage::default().usd_per_million_requests(), None);
    }
}
