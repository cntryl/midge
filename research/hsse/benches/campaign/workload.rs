use hsse::{Key, Mutation, Row};

pub const SEED: u64 = 0x9e37_79b9_7f4a_7c15;
pub const ROWS: u32 = 100_000;
const STREAMS: u16 = 32;
const OFFSETS: u16 = 64;
const TITLES: u8 = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Workload {
    Fitz,
    Cassie,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Read {
    Replay {
        scope: u8,
        stream: u16,
        from: u16,
        limit: usize,
    },
    Point(u32),
    Equality(u8),
    IndexedRange {
        title: u8,
        start: u32,
        end: u32,
    },
    Ordered(u32, usize),
    Count,
    Checkpoint,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Answer {
    Rows(Vec<Row>),
    Count(usize),
}

pub trait Reader {
    fn get(&mut self, key: &[u8]) -> Option<Vec<u8>>;
    fn scan(&mut self, start: &[u8], end: &[u8], limit: usize) -> Vec<Row>;
}

impl Reader for hsse::Query<'_> {
    fn get(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        hsse::Query::get(self, key).unwrap()
    }

    fn scan(&mut self, start: &[u8], end: &[u8], limit: usize) -> Vec<Row> {
        hsse::Query::scan(self, start, end, limit).unwrap()
    }
}

impl Reader for &cntryl_midge::Transaction {
    fn get(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        cntryl_midge::Transaction::get(self, key)
            .unwrap()
            .map(|v| v.to_vec())
    }

    fn scan(&mut self, start: &[u8], end: &[u8], limit: usize) -> Vec<Row> {
        let mut query = cntryl_midge::Query::new()
            .start_key(start.to_vec().into())
            .end_key(end.to_vec().into());
        if limit != usize::MAX {
            query = query.limit(limit);
        }
        cntryl_midge::Transaction::scan(self, &query)
            .unwrap()
            .map(|row| {
                let (key, value) = row.unwrap();
                (key.to_vec(), value.to_vec())
            })
            .collect()
    }
}

fn payload(id: u64, len: usize) -> Vec<u8> {
    let mut state = SEED ^ id;
    let mut bytes = vec![0; len];
    for chunk in bytes.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_le_bytes()[..chunk.len()]);
    }
    bytes
}

fn event_key(kind: u8, stream: u16, offset: u16) -> Key {
    let mut key = vec![kind];
    key.extend(stream.to_be_bytes());
    key.extend(offset.to_be_bytes());
    key
}

// Each area has two streams and each realm has four. The global index
// interleaves all streams, preserving order within every resource.
fn scope_width(scope: u8) -> u16 {
    [1, 2, 4, STREAMS][scope as usize]
}

fn fitz_partition(key: &[u8]) -> u32 {
    let group = u16::from_be_bytes([key[1], key[2]]);
    let offset = u16::from_be_bytes([key[3], key[4]]);
    let width = if key[0] < 4 { scope_width(key[0]) } else { 1 };
    u32::from(group * width + offset % width)
}

fn fitz_batch(stream: u16) -> Vec<Mutation> {
    let mut batch = Vec::new();
    for offset in 0..OFFSETS {
        let id = u64::from(stream * OFFSETS + offset);
        let event = event_key(4, stream, offset);
        let body = if stream.is_multiple_of(2) {
            payload(id, 256)
        } else {
            let blob = event_key(5, stream, offset);
            batch.push(Mutation::Put(blob.clone(), payload(id, 17 * 1024), None));
            blob
        };
        batch.push(Mutation::Put(event.clone(), body, None));
        for scope in 0..4 {
            let width = scope_width(scope);
            let index = event_key(scope, stream / width, offset * width + stream % width);
            batch.push(Mutation::Put(index, event.clone(), None));
        }
    }
    batch
}

fn replay(reader: &mut impl Reader, scope: u8, stream: u16, from: u16, limit: usize) -> Vec<Row> {
    let width = scope_width(scope);
    let group = stream / width;
    let start = event_key(scope, group, from);
    let end = event_key(scope, group, OFFSETS * width);
    reader
        .scan(&start, &end, limit)
        .into_iter()
        .map(|(key, event)| {
            let mut value = reader.get(&event).expect("referenced event");
            if value.len() == 5 {
                value = reader.get(&value).expect("referenced blob");
            }
            (key, value)
        })
        .collect()
}

fn row_key(id: u32) -> Key {
    let mut key = vec![1];
    key.extend(id.to_be_bytes());
    key
}

fn index_key(title: u8, id: u32) -> Key {
    let mut key = vec![2, title];
    key.extend(id.to_be_bytes());
    key
}

fn cassie_partition(key: &[u8]) -> u32 {
    if key[0] == 0 {
        return u32::MAX;
    }
    let id = u32::from_be_bytes(key[key.len() - 4..].try_into().unwrap());
    id / 512
}

fn project(start: u32, end: u32, update: bool) -> Vec<Mutation> {
    let mut batch = Vec::new();
    for position in start..end {
        let id = if update {
            position * 7919 % ROWS
        } else {
            position
        };
        let old = u8::try_from(id % u32::from(TITLES)).unwrap();
        let title = if update { (old + 7) % TITLES } else { old };
        if update {
            batch.push(Mutation::Delete(index_key(old, id)));
        }
        let mut row = payload(
            u64::from(id) + if update { u64::from(ROWS) } else { 0 },
            160,
        );
        row[0] = title;
        batch.push(Mutation::Put(row_key(id), row, None));
        batch.push(Mutation::Put(index_key(title, id), row_key(id), None));
    }
    let checkpoint = if update { ROWS + end } else { end };
    batch.push(Mutation::Put(
        vec![0],
        checkpoint.to_be_bytes().to_vec(),
        None,
    ));
    batch
}

fn indexed_rows(reader: &mut impl Reader, title: u8, start: u32, end: u32) -> Vec<Row> {
    reader
        .scan(&index_key(title, start), &index_key(title, end), usize::MAX)
        .into_iter()
        .map(|(_, key)| {
            let row = reader.get(&key).expect("indexed row");
            assert_eq!(row[0], title);
            (key, row)
        })
        .collect()
}

impl Read {
    pub fn run(self, reader: &mut impl Reader) -> Answer {
        let rows = match self {
            Self::Replay {
                scope,
                stream,
                from,
                limit,
            } => replay(reader, scope, stream, from, limit),
            Self::Point(id) => {
                let key = row_key(id);
                vec![(key.clone(), reader.get(&key).expect("projected row"))]
            }
            Self::Equality(title) => indexed_rows(reader, title, 0, ROWS),
            Self::IndexedRange { title, start, end } => indexed_rows(reader, title, start, end),
            Self::Ordered(id, limit) => reader.scan(&row_key(id), &row_key(ROWS), limit),
            Self::Count => return Answer::Count(reader.scan(&[1], &[2], usize::MAX).len()),
            Self::Checkpoint => vec![(vec![0], reader.get(&[0]).expect("projection checkpoint"))],
        };
        Answer::Rows(rows)
    }
}

impl Workload {
    pub fn partition(self) -> fn(&[u8]) -> u32 {
        match self {
            Self::Fitz => fitz_partition,
            Self::Cassie => cassie_partition,
        }
    }

    pub fn batches(self, stage: usize) -> Vec<Vec<Mutation>> {
        match (self, stage) {
            (Self::Fitz, 0) => (0..STREAMS).map(fitz_batch).collect(),
            (Self::Cassie, 0) => (0..ROWS)
                .step_by(5000)
                .map(|start| project(start, start + 5000, false))
                .collect(),
            (Self::Cassie, 1) => vec![project(0, 1000, true)],
            (Self::Cassie, 2) => vec![project(1000, 5000, true)],
            _ => unreachable!(),
        }
    }

    pub fn stages(self) -> usize {
        if self == Self::Fitz {
            1
        } else {
            3
        }
    }

    pub fn train(self) -> Vec<Read> {
        let mut reads = Vec::new();
        match self {
            Self::Fitz => {
                for stream in 0..24 {
                    for (from, limit) in [(31, 3), (0, 8), (8, 8), (16, 8)] {
                        reads.push(Read::Replay {
                            scope: 0,
                            stream,
                            from,
                            limit,
                        });
                    }
                }
            }
            Self::Cassie => {
                for i in 0..24 {
                    reads.push(Read::Point((i * 7919) % ROWS));
                    reads.push(Read::Ordered((i * 4231) % ROWS, 32));
                    if i % 4 == 0 {
                        reads.push(Read::Equality((i / 4 % 3) as u8));
                    }
                }
            }
        }
        reads
    }

    pub fn held_out(self) -> Vec<Read> {
        let mut reads = Vec::new();
        match self {
            Self::Fitz => {
                for stream in 0..STREAMS {
                    for scope in 0..4 {
                        for limit in [1, 3] {
                            reads.push(Read::Replay {
                                scope,
                                stream,
                                from: 31,
                                limit,
                            });
                        }
                    }
                    for from in (0..OFFSETS).step_by(8) {
                        reads.push(Read::Replay {
                            scope: 0,
                            stream,
                            from,
                            limit: 8,
                        });
                    }
                }
            }
            Self::Cassie => {
                for i in 0..128 {
                    reads.push(Read::Point((i * 54321 + 17) % ROWS));
                    reads.push(Read::Ordered((i * 12347 + 29) % ROWS, 64));
                    if i % 16 == 0 {
                        reads.push(Read::Equality(8 + (i / 16 % 4) as u8));
                    }
                }
                for title in 0..TITLES {
                    reads.push(Read::Equality(title));
                }
                reads.push(Read::Count);
                reads.push(Read::Checkpoint);
            }
        }
        reads
    }
}
