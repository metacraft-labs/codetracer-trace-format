//! A write that fails ends the publication (`ctfs-container.md` §6,
//! "Durability", rule 7): `CtfsWriter` stores nothing after it, whatever the
//! caller does with the error, and the container reads up to its last good
//! publication.
//!
//! The store fails ONE operation and works again afterwards, as a disk that
//! was full and has room again. A disk that stays full hides the fault, since
//! then the entries cannot be written either.
//!
//! The same script runs once without a failure, which counts its operations
//! on the store, and then once per operation with that one failing: every
//! data block, mapping block, mapping pointer and root entry, and every seek,
//! read and flush between them. The caller goes on after the error, writes,
//! publishes and closes. Then
//!
//! * the bytes of the container are those it had when the operation failed;
//! * every member reads, and holds exactly what it was given up to its last
//!   good publication. Where the failure fell among the entries of a
//!   publication, whose data is all stored by then, a member may hold that
//!   publication's bytes as well;
//! * no offset published in the index lies past the published data;
//! * the close reports the failure.
//!
//! No mock of the writer or the reader: the store is a `CtfsStore`, the
//! writer's own extension point, over a `Vec<u8>`.

use std::io::{Error, Read, Result as IoResult, Seek, SeekFrom, Write};
use std::sync::{Arc, Mutex, OnceLock};

use codetracer_ctfs::{CompressionMethod, CtfsError, CtfsReader, CtfsStore, CtfsWriter};

const BLOCK: usize = 1024;
/// Enough appends for `a.dat` to outgrow the 127 blocks of mapping level 1.
const APPENDS: usize = 15;
const APPEND_BYTES: usize = 9000;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Op {
    Write { at: usize, len: usize },
    Seek,
    Read,
    Flush,
}

#[derive(Default)]
struct State {
    bytes: Vec<u8>,
    at: usize,
    ops: Vec<Op>,
    fail_at: Option<usize>,
    /// The container's bytes when the operation failed.
    when_failed: Option<Vec<u8>>,
}

impl State {
    fn step(&mut self, op: Op) -> IoResult<()> {
        let n = self.ops.len();
        self.ops.push(op);
        if self.fail_at == Some(n) {
            self.when_failed = Some(self.bytes.clone());
            return Err(Error::other("no space left"));
        }
        Ok(())
    }
}

#[derive(Clone, Default)]
struct Store(Arc<Mutex<State>>);

impl Write for Store {
    fn write(&mut self, buf: &[u8]) -> IoResult<usize> {
        let mut s = self.0.lock().unwrap();
        let at = s.at;
        s.step(Op::Write { at, len: buf.len() })?;
        let end = at + buf.len();
        if s.bytes.len() < end {
            s.bytes.resize(end, 0);
        }
        s.bytes[at..end].copy_from_slice(buf);
        s.at = end;
        Ok(buf.len())
    }
    fn flush(&mut self) -> IoResult<()> {
        self.0.lock().unwrap().step(Op::Flush)
    }
}

impl Seek for Store {
    fn seek(&mut self, pos: SeekFrom) -> IoResult<u64> {
        let SeekFrom::Start(at) = pos else {
            panic!("the writer seeks from the start")
        };
        let mut s = self.0.lock().unwrap();
        s.step(Op::Seek)?;
        s.at = at as usize;
        Ok(at)
    }
}

impl Read for Store {
    fn read(&mut self, buf: &mut [u8]) -> IoResult<usize> {
        let mut s = self.0.lock().unwrap();
        s.step(Op::Read)?;
        let from = s.at.min(s.bytes.len());
        let n = buf.len().min(s.bytes.len() - from);
        buf[..n].copy_from_slice(&s.bytes[from..from + n]);
        s.at = from + n;
        Ok(n)
    }
}

impl CtfsStore for Store {}

/// All of `a.dat`: bytes that differ from block to block, so one read from the
/// wrong place shows.
fn data() -> &'static [u8] {
    static DATA: OnceLock<Vec<u8>> = OnceLock::new();
    DATA.get_or_init(|| {
        let len = (APPENDS + 1) * APPEND_BYTES;
        (0..len).map(|i| ((i / 8) >> (8 * (i % 8))) as u8 ^ 0x5a).collect()
    })
}

/// What each member may hold.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Lengths {
    dat: usize,
    idx: usize,
}

struct Outcome {
    ops: Vec<Op>,
    image: Vec<u8>,
    when_failed: Option<Vec<u8>>,
    published: Lengths,
    /// The publication during which the operation failed, when all its data
    /// was stored by then.
    reached: Option<Lengths>,
    closed: Result<(), CtfsError>,
}

/// Append to `a.dat` and, per append, its end to `a.idx`, and publish both, as
/// a stream and its index are. Errors are passed over. The last append is left
/// for the close to publish.
fn run(fail_at: Option<usize>) -> Outcome {
    let store = Store::default();
    let mut w = CtfsWriter::create_in_store(Box::new(store.clone()), BLOCK as u32, 31, CompressionMethod::None).unwrap();
    {
        // The script's operations are counted from here.
        let mut s = store.0.lock().unwrap();
        s.ops.clear();
        s.fail_at = fail_at;
    }
    let failed = || store.0.lock().unwrap().when_failed.is_some();
    let dat = w.add_file("a.dat").unwrap();
    let idx = w.add_file("a.idx").unwrap();
    let (mut given, mut published, mut reached) = (Lengths::default(), Lengths::default(), None);
    for i in 0..=APPENDS {
        let before = failed();
        let _ = w.write(dat, &data()[given.dat..given.dat + APPEND_BYTES]);
        given.dat += APPEND_BYTES;
        let _ = w.write(idx, &(given.dat as u64).to_le_bytes());
        given.idx += 8;
        if i == APPENDS {
            break;
        }
        let _ = w.write_pending(dat);
        let _ = w.write_pending(idx);
        let stored = !failed();
        let _ = w.publish_entry(dat);
        let _ = w.publish_entry(idx);
        let _ = w.flush();
        if !failed() {
            published = given;
        } else if !before && stored {
            reached = Some(given);
        }
    }
    let before = failed();
    let close_from = store.0.lock().unwrap().ops.len();
    let closed = w.close();
    let s = store.0.lock().unwrap();
    if !before {
        match fail_at.and_then(|n| s.ops.get(n)) {
            None => published = given,
            // `close` stores a member's last block and then the three words of
            // its entry, member by member: when a block write fails, only the
            // members before it have their entries.
            Some(Op::Write { at, .. }) if *at >= BLOCK => {
                let words = s.ops[close_from..fail_at.unwrap()]
                    .iter()
                    .filter(|op| matches!(op, Op::Write { at, .. } if *at < BLOCK))
                    .count();
                if words == 3 {
                    published.dat = given.dat;
                }
            }
            Some(_) => reached = Some(given),
        }
    }
    Outcome {
        ops: s.ops.clone(),
        image: s.bytes.clone(),
        when_failed: s.when_failed.clone(),
        published,
        reached,
        closed,
    }
}

/// "" when the container holds what `o` allows.
fn wrong(o: &Outcome) -> String {
    let mut r = match CtfsReader::from_bytes(o.image.clone()) {
        Ok(r) => r,
        Err(e) => return format!("the container does not open: {e}"),
    };
    // Every entry, whichever of its words were stored: none is without a name.
    if let Err(e) = r.members() {
        return format!("not every member of the container reads: {e}");
    }
    let mut offsets = Vec::new();
    for i in 1..=APPENDS + 1 {
        offsets.extend_from_slice(&((i * APPEND_BYTES) as u64).to_le_bytes());
    }
    let mut got = Vec::new();
    for (name, whole, good, reached) in [
        ("a.dat", data(), o.published.dat, o.reached.map(|l| l.dat)),
        ("a.idx", &offsets, o.published.idx, o.reached.map(|l| l.idx)),
    ] {
        let bytes = match r.read_file(name) {
            Ok(b) => b,
            // Before its first publication a member is not in the container.
            Err(CtfsError::FileNotFound(_)) if good == 0 => Vec::new(),
            Err(e) => return format!("{name} does not read: {e}"),
        };
        if bytes.len() != good && Some(bytes.len()) != reached {
            return format!("{name} has {} bytes; {good} were published, {reached:?} reached", bytes.len());
        }
        if bytes != whole[..bytes.len()] {
            return format!("{name} holds other bytes than it was given");
        }
        got.push(bytes);
    }
    for end in got[1].chunks_exact(8) {
        let end = u64::from_le_bytes(end.try_into().unwrap()) as usize;
        if end > got[0].len() {
            return format!("a.idx publishes the offset {end}, and a.dat holds {} bytes", got[0].len());
        }
    }
    String::new()
}

#[test]
fn without_a_failure_every_byte_reads_back() {
    let o = run(None);
    assert!(o.closed.is_ok(), "{:?}", o.closed);
    assert_eq!(o.published.dat, (APPENDS + 1) * APPEND_BYTES);
    assert_eq!(wrong(&o), "");
}

#[test]
fn whichever_operation_fails_nothing_is_stored_after_it() {
    let ops = run(None).ops;
    let (mut blocks, mut pointers, mut entries, mut others) = (0, 0, 0, 0);
    let mut bad = Vec::new();
    for (n, op) in ops.iter().enumerate() {
        match *op {
            Op::Write { at, .. } if at < BLOCK => entries += 1,
            Op::Write { len: BLOCK, .. } => blocks += 1,
            Op::Write { .. } => pointers += 1,
            _ => others += 1,
        }
        let o = run(Some(n));
        let mut why = wrong(&o);
        if o.when_failed.is_none() {
            why = "the operation was never reached".to_string();
        } else if why.is_empty() && o.when_failed.as_deref() != Some(&o.image[..]) {
            why = "the container changed after the failure".to_string();
        } else if why.is_empty() && o.closed.is_ok() {
            why = "the close reported success".to_string();
        }
        if !why.is_empty() {
            bad.push(format!("operation {n}, {op:?}: {why}"));
        }
    }
    // Level 1 maps 127 blocks, so the script also makes level 2.
    assert!(
        blocks > 135 && pointers > 135 && entries > 90 && others > 400,
        "{blocks} blocks, {pointers} pointers, {entries} entry words, {others} others"
    );
    assert!(
        bad.is_empty(),
        "{} of {} failures were not contained; the first:\n{}",
        bad.len(),
        ops.len(),
        bad[..bad.len().min(8)].join("\n")
    );
}

/// The caller is told at once, by every call that stores, what failed first.
#[test]
fn every_later_call_reports_the_first_failure() {
    let store = Store::default();
    let mut w = CtfsWriter::create_in_store(Box::new(store.clone()), BLOCK as u32, 31, CompressionMethod::None).unwrap();
    let h = w.add_file("a.dat").unwrap();
    w.write(h, &data()[..100]).unwrap();
    w.sync_entry(h).unwrap();
    {
        let mut s = store.0.lock().unwrap();
        s.fail_at = Some(s.ops.len());
    }
    let first = w.write(h, &data()[100..5100]).unwrap_err().to_string();
    assert!(first.contains("no space left"), "{first}");
    for (call, r) in [
        ("write", w.write(h, b"x").map(|_| ())),
        ("write_pending", w.write_pending(h)),
        ("publish_entry", w.publish_entry(h)),
        ("sync_entry", w.sync_entry(h)),
        ("flush", w.flush()),
        ("close", w.close()),
    ] {
        let said = r.expect_err(call).to_string();
        assert!(said.contains("no space left") && said.contains("earlier write"), "{call}: {said}");
    }
}
