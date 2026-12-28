//! FORMAT 11 selection primitives. Engine admission stays on the current
//! formats until all readers, writers and recovery paths can switch together.

pub mod namespace;

const ROOT: &str = "ROOT";
const STAGED_ROOT: &str = "ROOT.tmp";
pub(crate) const RESERVED_NAMES: [&str; 3] = [namespace::NAMESPACE, ROOT, STAGED_ROOT];

#[cfg(test)]
mod tests;
