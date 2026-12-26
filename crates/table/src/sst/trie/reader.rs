//! Trie reader for SST lookups

use crate::sst::trie::node::TrieNode;
use crate::sst::trie::{encoding, lcp};
use cntryl_midge_core::common::{MidgeError, MidgeResult};

/// Reader for trie index lookups
pub struct TrieReader {
    /// Flat array of nodes
    nodes: Vec<TrieNode>,

    /// Root node index (always 0)
    root_index: usize,
}

impl TrieReader {
    /// Create a new trie reader from serialized data
    ///
    /// # Errors
    ///
    /// Returns an error if the serialized trie cannot be decoded or is empty.
    pub fn new(data: &[u8]) -> MidgeResult<Self> {
        let nodes = encoding::decode_trie(data)?;

        if nodes.is_empty() {
            return Err(MidgeError::Corruption("Empty trie".into()));
        }

        Self::validate_graph(&nodes)?;

        Ok(Self {
            nodes,
            root_index: 0,
        })
    }

    /// Bytes this trie keeps allocated while a reader retains it.
    #[must_use]
    pub(crate) fn memory_usage(&self) -> usize {
        self.nodes.iter().fold(
            std::mem::size_of::<Self>().saturating_add(
                self.nodes
                    .capacity()
                    .saturating_mul(std::mem::size_of::<TrieNode>()),
            ),
            |total, node| {
                total
                    .saturating_add(node.key_delta.capacity())
                    .saturating_add(
                    node.children
                        .capacity()
                        .saturating_mul(std::mem::size_of::<crate::sst::trie::node::TrieEdge>()),
                )
            },
        )
    }

    fn validate_graph(nodes: &[TrieNode]) -> MidgeResult<()> {
        let mut inbound_edges = vec![0usize; nodes.len()];
        for (node_index, node) in nodes.iter().enumerate() {
            if node_index > 0 && node.key_delta.is_empty() {
                return Err(MidgeError::Corruption(format!(
                    "Trie node {node_index} has an empty key delta"
                )));
            }
            if node
                .children
                .windows(2)
                .any(|pair| pair[0].first_byte >= pair[1].first_byte)
            {
                return Err(MidgeError::Corruption(format!(
                    "Trie node {node_index} has duplicate or unsorted child edges"
                )));
            }
            for edge in &node.children {
                let child_index = usize::try_from(edge.child_index).unwrap_or(usize::MAX);
                let child = nodes.get(child_index).ok_or_else(|| {
                    MidgeError::Corruption(format!(
                        "Trie node {node_index} references missing child {child_index}"
                    ))
                })?;
                if child.key_delta.first().copied() != Some(edge.first_byte) {
                    return Err(MidgeError::Corruption(format!(
                        "Trie edge from node {node_index} does not match its child key delta"
                    )));
                }
                inbound_edges[child_index] = inbound_edges[child_index]
                    .checked_add(1)
                    .ok_or_else(|| MidgeError::Corruption("Trie inbound edge overflow".into()))?;
            }
        }

        if inbound_edges[0] != 0
            || inbound_edges
                .iter()
                .enumerate()
                .skip(1)
                .any(|(_, count)| *count != 1)
        {
            return Err(MidgeError::Corruption(
                "Trie graph is cyclic, shared, or disconnected".into(),
            ));
        }

        let mut visited = vec![false; nodes.len()];
        let mut stack = vec![0usize];
        while let Some(node_index) = stack.pop() {
            if std::mem::replace(&mut visited[node_index], true) {
                return Err(MidgeError::Corruption("Trie graph contains a cycle".into()));
            }
            stack.extend(
                nodes[node_index]
                    .children
                    .iter()
                    .map(|edge| usize::try_from(edge.child_index).unwrap_or(usize::MAX)),
            );
        }
        if visited.iter().any(|visited| !visited) {
            return Err(MidgeError::Corruption(
                "Trie graph contains unreachable nodes".into(),
            ));
        }
        Ok(())
    }

    /// Find block ID for exact key lookup
    ///
    /// Returns None if key not found in trie.
    #[must_use]
    pub fn find_block(&self, key: &[u8]) -> Option<u32> {
        if key.is_empty() {
            return None;
        }

        let mut current_index = self.root_index;
        let mut matched_len = 0;

        while matched_len < key.len() {
            let remaining = &key[matched_len..];
            let node = &self.nodes[current_index];

            // Try to find matching child
            let edge = node.find_child(remaining[0])?;
            let child_index = edge.child_index as usize;
            if child_index >= self.nodes.len() {
                return None; // Invalid index
            }

            let child = &self.nodes[child_index];

            // Check if remaining key matches child's key_delta
            let child_match_len = lcp(&child.key_delta, remaining);

            if child_match_len == child.key_delta.len() {
                // Full match of this node's key
                matched_len += child_match_len;
                current_index = child_index;
            } else {
                // Partial match, key not in trie
                return None;
            }
        }

        // Found exact match
        self.nodes[current_index].block_id
    }

    /// Find block IDs for prefix range
    ///
    /// Returns all block IDs that contain keys with the given prefix.
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn find_prefix_range(&self, prefix: &[u8]) -> Vec<u32> {
        let mut result = Vec::new();

        if prefix.is_empty() {
            // Empty prefix matches everything, collect all leaf blocks
            self.collect_all_leaves(&mut result);
            return result;
        }

        // Navigate to prefix node
        let mut current_index = self.root_index;
        let mut matched_len = 0;

        while matched_len < prefix.len() {
            let remaining = &prefix[matched_len..];
            let node = &self.nodes[current_index];

            if let Some(edge) = node.find_child(remaining[0]) {
                let child_index = edge.child_index as usize;
                if child_index >= self.nodes.len() {
                    return result; // Invalid index
                }

                let child = &self.nodes[child_index];
                let child_match_len = lcp(&child.key_delta, remaining);

                if child_match_len == child.key_delta.len() {
                    // Full match, continue
                    matched_len += child_match_len;
                    current_index = child_index;
                } else if child_match_len == remaining.len() {
                    // Prefix ends in middle of this node's key
                    // Collect all descendants
                    self.collect_subtree(child_index, &mut result);
                    return result;
                } else {
                    // Partial match, no keys with this prefix
                    return result;
                }
            } else {
                // No matching child
                return result;
            }
        }

        // Found prefix node, collect all descendants
        self.collect_subtree(current_index, &mut result);
        result
    }

    #[cfg(any(test, feature = "internal-testing"))]
    fn collect_subtree(&self, node_index: usize, result: &mut Vec<u32>) {
        // The graph was validated at open. Iteration preserves traversal order
        // without imposing a key-depth limit on valid writer-generated tries.
        let mut stack = vec![node_index];
        while let Some(index) = stack.pop() {
            let Some(node) = self.nodes.get(index) else {
                continue;
            };
            if let Some(block_id) = node.block_id {
                result.push(block_id);
            }
            stack.extend(
                node.children
                    .iter()
                    .rev()
                    .map(|edge| edge.child_index as usize),
            );
        }
    }

    #[cfg(any(test, feature = "internal-testing"))]
    fn collect_all_leaves(&self, result: &mut Vec<u32>) {
        for node in &self.nodes {
            if let Some(block_id) = node.block_id {
                result.push(block_id);
            }
        }
    }

    /// Seek to next key >= target
    ///
    /// Returns the block ID of the node that contains the smallest key
    /// `>=` `key`. This is used by range scan iterators to find the starting
    /// block when the exact key may not exist in the trie.
    ///
    /// Algorithm:
    /// 1. Walk down the trie matching as much of `key` as possible.
    /// 2. If an exact match is found, return its `block_id`.
    /// 3. If we diverge (child byte > remaining key byte), the subtree
    ///    rooted at that child contains the next key — return its leftmost leaf.
    /// 4. If no child >= remaining byte exists, backtrack to the nearest
    ///    ancestor that has a successor edge.
    #[must_use]
    pub fn seek_next(&self, key: &[u8]) -> Option<u32> {
        if key.is_empty() {
            // Empty key: return the leftmost leaf in the entire trie
            return self.leftmost_leaf(self.root_index);
        }

        // Stack of (node_index, child_position) for backtracking
        let mut stack: Vec<(usize, usize)> = Vec::new();
        let mut current_index = self.root_index;
        let mut matched_len = 0;

        while matched_len < key.len() {
            let remaining = &key[matched_len..];
            let node = &self.nodes[current_index];

            // Binary search for the child whose first_byte >= remaining[0]
            let search_byte = remaining[0];
            match node
                .children
                .binary_search_by_key(&search_byte, |e| e.first_byte)
            {
                Ok(idx) => {
                    // Exact first-byte match found
                    let edge = &node.children[idx];
                    let child_index = edge.child_index as usize;
                    if child_index >= self.nodes.len() {
                        return None;
                    }

                    let child = &self.nodes[child_index];
                    let child_match_len = lcp(&child.key_delta, remaining);

                    if child_match_len == child.key_delta.len() {
                        // Full match of child's key_delta — continue deeper
                        stack.push((current_index, idx));
                        matched_len += child_match_len;
                        current_index = child_index;
                    } else if child_match_len == remaining.len() {
                        // Key is a prefix of child's key_delta.
                        // child's full key > our key, so child (or its leftmost leaf) is the answer.
                        return self.leftmost_leaf(child_index);
                    } else if remaining[child_match_len] < child.key_delta[child_match_len] {
                        // key < child at divergence point → child subtree contains next key
                        return self.leftmost_leaf(child_index);
                    } else {
                        // key > child at divergence point → need successor of this child
                        // Try the next sibling edge at this level
                        return self.find_successor_from_stack(&stack, current_index, idx + 1);
                    }
                }
                Err(insert_pos) => {
                    // No exact match. insert_pos is where search_byte would be inserted.
                    // If insert_pos < children.len(), children[insert_pos].first_byte > search_byte.
                    if insert_pos < node.children.len() {
                        let next_child_index = node.children[insert_pos].child_index as usize;
                        if next_child_index < self.nodes.len() {
                            return self.leftmost_leaf(next_child_index);
                        }
                    }
                    // No child >= search_byte at this level, backtrack
                    return self.find_successor_from_stack(
                        &stack,
                        current_index,
                        node.children.len(),
                    );
                }
            }
        }

        // Exact match: we consumed all of key
        let node = &self.nodes[current_index];
        if node.block_id.is_some() {
            return node.block_id;
        }
        // Key matched a non-leaf node — the leftmost descendant leaf is >= key
        self.leftmost_leaf(current_index)
    }

    /// Find the leftmost (smallest key) leaf in the subtree rooted at `node_index`.
    fn leftmost_leaf(&self, node_index: usize) -> Option<u32> {
        let mut current = node_index;
        loop {
            let node = self.nodes.get(current)?;
            if let Some(block_id) = node.block_id {
                return Some(block_id);
            }
            current = node.children.first()?.child_index as usize;
        }
    }

    /// Backtrack through the ancestor stack to find the next successor subtree.
    fn find_successor_from_stack(
        &self,
        stack: &[(usize, usize)],
        current_node: usize,
        start_child_pos: usize,
    ) -> Option<u32> {
        // First check siblings at the current level
        let node = &self.nodes[current_node];
        if start_child_pos < node.children.len() {
            let next_child = node.children[start_child_pos].child_index as usize;
            if next_child < self.nodes.len() {
                return self.leftmost_leaf(next_child);
            }
        }

        // Backtrack through ancestors
        for &(ancestor_index, child_pos) in stack.iter().rev() {
            let ancestor = &self.nodes[ancestor_index];
            let next_pos = child_pos + 1;
            if next_pos < ancestor.children.len() {
                let next_child = ancestor.children[next_pos].child_index as usize;
                if next_child < self.nodes.len() {
                    return self.leftmost_leaf(next_child);
                }
            }
        }

        None
    }

    /// Get number of nodes in trie
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sst::trie::encoding::encode_trie;
    use crate::sst::trie::node::{TrieEdge, TrieNode};
    use crate::sst::trie::TrieBuilder;

    #[test]
    fn should_skip_missing_subtree_node_without_panicking() {
        // Arrange: exercise the defensive traversal guard independently of
        // open-time graph validation, which rejects malformed persisted tries.
        let reader = TrieReader {
            nodes: vec![TrieNode::new(0, Vec::new(), Some(7))],
            root_index: 0,
        };
        let mut result = Vec::new();
        // Act
        reader.collect_subtree(usize::MAX, &mut result);
        reader.collect_subtree(0, &mut result);
        // Assert
        assert_eq!(result, vec![7]);
    }

    #[test]
    fn should_reject_cyclic_trie_before_lookup() {
        // Arrange
        let mut root = TrieNode::new(0, Vec::new(), None);
        root.add_child(TrieEdge::new(b'a', 1));
        let mut child = TrieNode::new(0, b"a".to_vec(), None);
        child.add_child(TrieEdge::new(b'a', 1));
        let encoded = encode_trie(&[root, child]);

        // Act
        let result = TrieReader::new(&encoded);

        // Assert
        assert!(matches!(result, Err(MidgeError::Corruption(_))));
    }

    #[test]
    fn should_reject_empty_child_delta_before_lookup() {
        // Arrange
        let mut root = TrieNode::new(0, Vec::new(), None);
        root.add_child(TrieEdge::new(b'a', 1));
        let encoded = encode_trie(&[root, TrieNode::new(0, Vec::new(), Some(1))]);

        // Act
        let result = TrieReader::new(&encoded);

        // Assert
        assert!(matches!(result, Err(MidgeError::Corruption(_))));
    }

    fn build_test_trie() -> Vec<u8> {
        let mut builder = TrieBuilder::new();
        builder.add_key(b"apple", 0).unwrap();
        builder.add_key(b"application", 1).unwrap();
        builder.add_key(b"banana", 2).unwrap();
        builder.add_key(b"cherry", 3).unwrap();
        builder.finish()
    }

    fn build_large_test_trie() -> Vec<u8> {
        let mut builder = TrieBuilder::new();
        for i in 0..100 {
            let key = format!("key_{i:04}").into_bytes();
            builder
                .add_key(&key, u32::try_from(i).unwrap_or(u32::MAX))
                .unwrap();
        }
        builder.finish()
    }

    #[test]
    fn should_create_reader_from_valid_trie() {
        // Arrange
        let data = build_test_trie();

        // Act
        let reader = TrieReader::new(&data);

        // Assert
        assert!(reader.is_ok());
    }

    #[test]
    fn should_reject_empty_trie_data() {
        // Arrange
        // Act
        let reader = TrieReader::new(&[]);

        // Assert
        assert!(reader.is_err());
    }

    #[test]
    fn should_find_exact_keys() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act

        // Assert
        assert_eq!(reader.find_block(b"apple"), Some(0));
        assert_eq!(reader.find_block(b"application"), Some(1));
        assert_eq!(reader.find_block(b"banana"), Some(2));
        assert_eq!(reader.find_block(b"cherry"), Some(3));
    }

    #[test]
    fn should_return_none_for_missing_keys() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act

        // Assert
        assert_eq!(reader.find_block(b"apricot"), None);
        assert_eq!(reader.find_block(b"zoo"), None);
        assert_eq!(reader.find_block(b""), None);
        assert_eq!(reader.find_block(b"app"), None);
    }

    #[test]
    fn should_return_none_for_partial_matches() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act

        // Assert
        assert_eq!(reader.find_block(b"app"), None);
        assert_eq!(reader.find_block(b"appl"), None);
        assert_eq!(reader.find_block(b"ban"), None);
    }

    #[test]
    fn should_find_first_key() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act

        // Assert
        assert_eq!(reader.find_block(b"apple"), Some(0));
    }

    #[test]
    fn should_find_last_key() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act

        // Assert
        assert_eq!(reader.find_block(b"cherry"), Some(3));
    }

    #[test]
    fn should_find_block_in_large_trie() {
        // Arrange
        let data = build_large_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act

        // Assert
        assert_eq!(reader.find_block(b"key_0000"), Some(0));
        assert_eq!(reader.find_block(b"key_0050"), Some(50));
        assert_eq!(reader.find_block(b"key_0099"), Some(99));
    }

    #[test]
    fn should_find_prefix_range_for_single_key() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act
        let blocks = reader.find_prefix_range(b"apple");

        // Assert
        assert_eq!(blocks.len(), 1);
        assert!(blocks.contains(&0));
    }

    #[test]
    fn should_find_prefix_range_for_multiple_keys() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act
        let blocks = reader.find_prefix_range(b"app");

        // Assert
        assert!(blocks.contains(&0)); // apple
        assert!(blocks.contains(&1)); // application
        assert!(!blocks.contains(&2)); // banana
        assert!(!blocks.contains(&3)); // cherry
    }

    #[test]
    fn should_find_single_prefix_match() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act
        let ban_blocks = reader.find_prefix_range(b"ban");

        // Assert
        assert_eq!(ban_blocks, vec![2]); // banana
    }

    #[test]
    fn should_handle_empty_prefix() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act
        let all_blocks = reader.find_prefix_range(b"");

        // Assert
        assert!(all_blocks.len() >= 4); // All blocks
        assert!(all_blocks.contains(&0));
        assert!(all_blocks.contains(&1));
        assert!(all_blocks.contains(&2));
        assert!(all_blocks.contains(&3));
    }

    #[test]
    fn should_return_empty_for_no_prefix_match() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act
        let blocks = reader.find_prefix_range(b"xyz");

        // Assert
        assert_eq!(blocks.len(), 0);
    }

    #[test]
    fn should_return_empty_for_partial_non_matching_prefix() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act
        let blocks = reader.find_prefix_range(b"zz");

        // Assert
        assert_eq!(blocks.len(), 0);
    }

    #[test]
    fn should_find_prefix_in_large_trie() {
        // Arrange
        let data = build_large_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act
        let blocks = reader.find_prefix_range(b"key_00");

        // Assert
        assert!(blocks.contains(&0));
        assert!(blocks.contains(&9));
    }

    #[test]
    fn should_seek_next_with_find_block() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act

        // Assert
        assert_eq!(reader.seek_next(b"apple"), Some(0));
        assert_eq!(reader.seek_next(b"banana"), Some(2));
    }

    #[test]
    fn should_seek_next_missing_key() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act

        // Assert
        assert_eq!(reader.seek_next(b"missing"), None);
    }

    fn all_byte_strings(alphabet: &[u8], max_len: usize) -> Vec<Vec<u8>> {
        fn append_byte_strings(
            alphabet: &[u8],
            max_len: usize,
            current: &mut Vec<u8>,
            strings: &mut Vec<Vec<u8>>,
        ) {
            if current.len() == max_len {
                return;
            }
            for &byte in alphabet {
                current.push(byte);
                strings.push(current.clone());
                append_byte_strings(alphabet, max_len, current, strings);
                current.pop();
            }
        }

        let mut strings = vec![Vec::new()];
        append_byte_strings(alphabet, max_len, &mut Vec::new(), &mut strings);
        strings
    }

    #[test]
    fn should_seek_next_as_first_stored_key_at_or_after_query() {
        // Arrange
        let key_alphabet = [0x00, 0x01, 0x7f, 0x80, 0xff];
        let query_alphabet = [0x00, 0x01, 0x02, 0x7f, 0x80, 0xfe, 0xff];
        let mut keys: Vec<_> = all_byte_strings(&key_alphabet, 3)
            .into_iter()
            .filter(|key| key.len() == 3)
            .collect();
        keys.extend([vec![0x00], vec![0x00, 0x01], vec![0x80, 0x7f]]);
        keys.sort();
        keys.dedup();

        let mut builder = TrieBuilder::new();
        for (block_id, key) in keys.iter().enumerate() {
            builder
                .add_key(key, u32::try_from(block_id).unwrap())
                .unwrap();
        }
        let reader = TrieReader::new(&builder.finish()).unwrap();

        // Act
        for query in all_byte_strings(&query_alphabet, 4) {
            let expected = keys
                .iter()
                .position(|stored| stored.as_slice() >= query.as_slice())
                .map(|block_id| u32::try_from(block_id).unwrap());
            // Assert
            assert_eq!(
                reader.seek_next(&query),
                expected,
                "seek_next returned the wrong lower bound for {query:?}"
            );
        }
    }

    #[test]
    fn should_get_node_count() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act
        let count = reader.node_count();

        // Assert
        assert!(count > 0);
    }

    #[test]
    fn should_get_node_count_for_large_trie() {
        // Arrange
        let data = build_large_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act
        let count = reader.node_count();

        // Assert
        assert!(count >= 100);
    }

    #[test]
    fn should_find_exact_match_in_prefix_range() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act
        let blocks = reader.find_prefix_range(b"cherry");

        // Assert
        assert!(blocks.contains(&3));
    }

    #[test]
    fn should_find_all_keys_with_common_prefix() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act
        let app_blocks = reader.find_prefix_range(b"a");

        // Assert
        assert!(app_blocks.contains(&0)); // apple
        assert!(app_blocks.contains(&1)); // application
        assert!(!app_blocks.contains(&2)); // banana
    }

    #[test]
    fn should_handle_single_character_prefix() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act
        let b_blocks = reader.find_prefix_range(b"b");

        // Assert
        assert!(b_blocks.contains(&2)); // banana
        assert!(!b_blocks.contains(&0)); // apple
    }

    #[test]
    fn should_handle_prefix_longer_than_key() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act
        let blocks = reader.find_prefix_range(b"applezzzz");

        // Assert
        assert_eq!(blocks.len(), 0);
    }

    #[test]
    fn should_maintain_block_id_values() {
        // Arrange
        let data = build_test_trie();
        let reader = TrieReader::new(&data).unwrap();

        // Act

        // Assert
        assert_eq!(reader.find_block(b"apple"), Some(0));
        assert_eq!(reader.find_block(b"application"), Some(1));
        assert_eq!(reader.find_block(b"banana"), Some(2));
        assert_eq!(reader.find_block(b"cherry"), Some(3));
    }

    #[test]
    fn should_find_keys_with_special_characters() {
        // Arrange
        let mut builder = TrieBuilder::new();
        builder.add_key(b"key-with-dash", 0).unwrap();
        builder.add_key(b"key.with.dot", 1).unwrap();
        builder.add_key(b"key_with_underscore", 2).unwrap();
        let data = builder.finish();
        let reader = TrieReader::new(&data).unwrap();

        // Act

        // Assert
        assert_eq!(reader.find_block(b"key-with-dash"), Some(0));
        assert_eq!(reader.find_block(b"key.with.dot"), Some(1));
        assert_eq!(reader.find_block(b"key_with_underscore"), Some(2));
    }

    #[test]
    fn should_preserve_binary_keys_given_trie_prefix_compression_when_roundtripping() {
        // Arrange
        let mut builder = TrieBuilder::new();
        builder.add_key(&[0, 1, 2], 0).unwrap();
        builder.add_key(&[0, 1, 3], 1).unwrap();
        builder.add_key(&[5, 6, 7], 2).unwrap();
        let data = builder.finish();
        let reader = TrieReader::new(&data).unwrap();

        // Act

        // Assert
        assert_eq!(reader.find_block(&[0, 1, 2]), Some(0));
        assert_eq!(reader.find_block(&[0, 1, 3]), Some(1));
        assert_eq!(reader.find_block(&[5, 6, 7]), Some(2));
    }

    #[test]
    fn should_find_maximum_block_ids() {
        // Arrange
        let mut builder = TrieBuilder::new();
        builder.add_key(b"key1", u32::MAX - 1).unwrap();
        builder.add_key(b"key2", 0).unwrap();
        let data = builder.finish();
        let reader = TrieReader::new(&data).unwrap();

        // Act

        // Assert
        assert_eq!(reader.find_block(b"key1"), Some(u32::MAX - 1));
        assert_eq!(reader.find_block(b"key2"), Some(0));
    }

    #[test]
    fn should_handle_deeply_nested_trie() {
        // Arrange
        let mut builder = TrieBuilder::new();
        builder.add_key(b"a", 0).unwrap();
        builder.add_key(b"ab", 1).unwrap();
        builder.add_key(b"abc", 2).unwrap();
        builder.add_key(b"abcd", 3).unwrap();
        builder.add_key(b"abcde", 4).unwrap();
        let data = builder.finish();
        let reader = TrieReader::new(&data).unwrap();

        // Act

        // Assert
        assert_eq!(reader.find_block(b"a"), Some(0));
        assert_eq!(reader.find_block(b"ab"), Some(1));
        assert_eq!(reader.find_block(b"abc"), Some(2));
        assert_eq!(reader.find_block(b"abcd"), Some(3));
        assert_eq!(reader.find_block(b"abcde"), Some(4));
    }
}
