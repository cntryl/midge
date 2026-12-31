#![no_main]

use cntryl_midge::__internal::sst::{decoder::validate_table, types::decode_range_tombstones};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = validate_table(data);
    let _ = decode_range_tombstones(data);
});
