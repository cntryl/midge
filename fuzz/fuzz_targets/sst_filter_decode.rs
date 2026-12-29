#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let key = &data[data.len().saturating_sub(16)..];
    let _ = cntryl_midge::__internal::sst::decoder::validate_filter(data, key);
});
