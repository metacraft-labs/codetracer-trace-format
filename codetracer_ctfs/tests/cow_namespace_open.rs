//! `CowNamespace::open` refuses every image a lookup could not trust, naming
//! what is wrong with it, and answers from the committed slot: the one of the
//! header's two root slots with the higher commit id.
//!
//! Each image is built by the production `bulk_load` or `payload_namespace`
//! and then changed in exactly one field, at the offsets the `cow_namespace`
//! module documents (the page-0 header and the node page layout), so every
//! refusal below is the refusal of that one field. No mocks.

use codetracer_ctfs::cow_namespace::{bulk_load, payload_namespace, CowNamespace, LeafType};

const PAGE: usize = 4096;
// Page-0 header fields (module docs, "Image").
const ROOT0: usize = 4;
const ROOT1: usize = 12;
const COMMIT0: usize = 20;
const COMMIT1: usize = 28;
const FLAGS: usize = 36;
const PAGE_COUNT: usize = 53;
// Node page fields.
const NODE_HEADER: usize = 8;

fn get_u64(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

fn put_u64(b: &mut [u8], at: usize, v: u64) {
    b[at..at + 8].copy_from_slice(&v.to_le_bytes());
}

fn page(p: u64) -> usize {
    p as usize * PAGE
}

/// The key count of node page `p`.
fn count(image: &[u8], p: u64) -> usize {
    u16::from_le_bytes([image[page(p) + 2], image[page(p) + 3]]) as usize
}

/// Where key `i` of node page `p` is.
fn key_at(p: u64, i: usize) -> usize {
    page(p) + NODE_HEADER + i * 8
}

/// Where child pointer `i` of internal page `p` is.
fn child_at(image: &[u8], p: u64, i: usize) -> usize {
    page(p) + NODE_HEADER + count(image, p) * 8 + i * 8
}

fn desc(i: u64) -> Vec<u8> {
    let mut d = i.to_le_bytes().to_vec();
    d.extend_from_slice(&0u64.to_le_bytes());
    d
}

/// A Type-B image holding the keys 0, 3, 6, ... (`n` of them). With 400 keys
/// it is three leaves (pages 1-3, 170 keys a leaf) under one internal root
/// (page 4) whose separators are 510 and 1020.
fn image(n: u64) -> Vec<u8> {
    let entries: Vec<(u64, Vec<u8>)> = (0..n).map(|k| (k * 3, desc(k))).collect();
    bulk_load(LeafType::B, true, &entries).unwrap()
}

fn open(image: Vec<u8>) -> CowNamespace {
    CowNamespace::open(image, LeafType::B).expect("a well-formed image opens")
}

/// The refusal of `image`, which must name `what`.
fn refused(image: Vec<u8>, what: &str) {
    match CowNamespace::open(image, LeafType::B) {
        Ok(ns) => panic!("opened an image that must be refused for {what:?} ({} keys)", ns.len()),
        Err(e) => assert!(e.contains(what), "refusal {e:?} does not name {what:?}"),
    }
}

#[test]
fn the_images_the_builder_makes_open() {
    for n in [0, 1, 400] {
        assert_eq!(open(image(n)).len(), n);
    }
}

#[test]
fn an_image_that_is_not_a_whole_number_of_pages_is_refused() {
    let mut img = image(1);
    img.push(0);
    refused(img, "page-aligned");
    refused(vec![0u8; PAGE - 1], "shorter than its header page");
}

#[test]
fn flag_bits_other_than_the_leaf_type_and_skip_sub_blocks_are_refused() {
    for bit in 2..8 {
        let mut img = image(1);
        img[FLAGS] |= 1 << bit;
        refused(img, "unknown flag bits");
    }
}

#[test]
fn an_image_of_the_other_leaf_type_is_refused() {
    let err = CowNamespace::open(image(1), LeafType::A).expect_err("a Type-B image opened as Type A");
    assert!(err.contains("leaf type"), "{err}");
    let a = bulk_load(LeafType::A, false, &[(7, 9u64.to_le_bytes().to_vec())]).unwrap();
    let err = CowNamespace::open(a.clone(), LeafType::B).expect_err("a Type-A image opened as Type B");
    assert!(err.contains("leaf type"), "{err}");
    let ns = CowNamespace::open(a, LeafType::A).unwrap();
    assert_eq!(ns.lookup(7), Some(&9u64.to_le_bytes()[..]));
}

#[test]
fn a_page_count_the_image_does_not_hold_is_refused() {
    let img = image(400);
    let pages = (img.len() / PAGE) as u64;
    assert_eq!(get_u64(&img, PAGE_COUNT), pages, "bulk_load counts every page it filled");
    for bad in [0, pages + 1, pages + 2] {
        let mut img = img.clone();
        put_u64(&mut img, PAGE_COUNT, bad);
        refused(img, "page_count");
    }
}

#[test]
fn the_committed_root_is_the_slot_with_the_higher_commit_id() {
    // Slot 1 commits the first leaf alone, over slot 0's whole tree.
    let mut img = image(400);
    assert_eq!((get_u64(&img, ROOT0), get_u64(&img, COMMIT0)), (4, 1));
    put_u64(&mut img, ROOT1, 1);
    put_u64(&mut img, COMMIT1, 2);
    let ns = open(img.clone());
    assert_eq!(ns.len(), 170);
    assert_eq!(ns.keys(), (0..170).map(|k| k * 3).collect::<Vec<_>>());
    assert_eq!(ns.lookup(507), Some(desc(169).as_slice()));
    assert_eq!(ns.lookup(510), None, "a key only slot 0's tree holds");

    // The same image with slot 0 committed later reads slot 0's tree.
    put_u64(&mut img, COMMIT0, 3);
    let ns = open(img);
    assert_eq!(ns.len(), 400);
    assert_eq!(ns.lookup(510), Some(desc(170).as_slice()));
}

#[test]
fn a_commit_that_names_no_root_is_refused() {
    let mut img = image(1);
    put_u64(&mut img, ROOT0, 0);
    refused(img, "names no root");

    let mut img = image(1);
    put_u64(&mut img, COMMIT1, 2);
    refused(img, "names no root");
}

#[test]
fn a_tree_that_reaches_a_page_outside_its_page_count_is_refused() {
    // A copy of the one leaf, as page 2 of a three-page image whose
    // page_count is still 2: the bytes are there, but not inside the tree.
    let mut img = image(1);
    assert_eq!(get_u64(&img, PAGE_COUNT), 2);
    let leaf = img[page(1)..page(2)].to_vec();
    img.extend_from_slice(&leaf);
    put_u64(&mut img, ROOT0, 2);
    refused(img.clone(), "outside the tree");

    // The same page is a tree once page_count says it is one.
    put_u64(&mut img, PAGE_COUNT, 3);
    assert_eq!(open(img).len(), 1);
}

#[test]
fn a_page_reached_twice_is_refused() {
    // The root's third child replaced by its second.
    let mut img = image(400);
    let second = get_u64(&img, child_at(&img, 4, 1));
    let at = child_at(&img, 4, 2);
    put_u64(&mut img, at, second);
    refused(img, "reached twice");
}

#[test]
fn non_zero_reserved_node_header_bytes_are_refused() {
    for at in [1, 4, 5, 6, 7] {
        let mut img = image(1);
        img[page(1) + at] = 1;
        refused(img, "reserved");
    }
}

#[test]
fn a_node_without_keys_is_refused() {
    let mut img = image(1);
    img[page(1) + 2..page(1) + 4].copy_from_slice(&0u16.to_le_bytes());
    refused(img, "holds no keys");
}

#[test]
fn a_node_of_unknown_kind_is_refused() {
    let mut img = image(1);
    img[page(1)] = 2;
    refused(img, "node kind 2");
}

#[test]
fn a_node_claiming_more_keys_than_a_page_holds_is_refused() {
    // A full Type-A leaf holds 255 keys (8 + 255 * 16 bytes). Claiming one
    // more puts the claimed descriptors 8 bytes past the page; the 256th
    // "key" is the first descriptor, which is made to ascend.
    let entries: Vec<(u64, Vec<u8>)> = (0..255u64).map(|k| (k, (1u64 << 40).to_le_bytes().to_vec())).collect();
    let mut img = bulk_load(LeafType::A, false, &entries).unwrap();
    assert_eq!(count(&img, 1), 255);
    img[page(1) + 2..page(1) + 4].copy_from_slice(&256u16.to_le_bytes());
    let err = CowNamespace::open(img, LeafType::A).expect_err("a leaf claiming 256 keys opened");
    assert!(err.contains("more than a page holds"), "{err}");
}

#[test]
fn keys_that_do_not_ascend_within_a_node_are_refused() {
    let mut img = image(2);
    put_u64(&mut img, key_at(1, 1), 0);
    refused(img, "do not ascend");
}

#[test]
fn a_key_outside_the_range_its_parent_gives_it_is_refused() {
    // The first leaf's last key raised to the root's first separator (510):
    // still ascending in the leaf, but a key under child 0 is below it.
    let mut img = image(400);
    assert_eq!(get_u64(&img, key_at(4, 0)), 510);
    put_u64(&mut img, key_at(1, 169), 510);
    refused(img, "outside the range");

    // The second leaf's first key lowered below the separator before it.
    let mut img = image(400);
    put_u64(&mut img, key_at(2, 0), 509);
    refused(img, "outside the range");
}

#[test]
fn leaves_at_different_depths_are_refused() {
    // 30000 keys are three levels: 177 leaves, two internal nodes, a root.
    // The root's second child, an internal node, replaced by that node's own
    // first leaf: every key is still in range, but that leaf is one level up.
    let mut img = image(30_000);
    let root = get_u64(&img, ROOT0);
    let second = get_u64(&img, child_at(&img, root, 1));
    assert_eq!(img[page(second)], 0, "the root's children are internal");
    let its_first_leaf = get_u64(&img, child_at(&img, second, 0));
    assert_eq!(img[page(its_first_leaf)], 1);
    let at = child_at(&img, root, 1);
    put_u64(&mut img, at, its_first_leaf);
    refused(img, "leaves at depths");
}

#[test]
fn a_payload_is_served_only_when_it_lies_inside_the_image() {
    let ns = open(image(1));
    let len = ns.image().len() as u64;
    let descriptor = |off: u64, n: u64| [off.to_le_bytes(), n.to_le_bytes()].concat();
    assert_eq!(ns.payload(&descriptor(len - 4, 4)).unwrap(), &ns.image()[len as usize - 4..]);
    assert_eq!(ns.payload(&descriptor(len, 0)).unwrap(), &[] as &[u8]);
    assert!(ns.payload(&descriptor(len - 4, 5)).is_err());
    assert!(ns.payload(&descriptor(len + 1, 0)).is_err());
    assert!(ns.payload(&descriptor(1, u64::MAX)).is_err());
    for n in [0, 8, 15, 17, 24] {
        assert!(ns.payload(&vec![0u8; n]).is_err(), "a {n}-byte descriptor");
    }
}

#[test]
fn a_payload_namespace_is_whole_pages_and_serves_every_payload() {
    let payloads: [(u64, &[u8]); 3] = [(1, b"abc"), (5, b""), (9, &[7u8; 5000])];
    let img = payload_namespace(&payloads).unwrap();
    assert_eq!(img.len() % PAGE, 0);
    let ns = open(img);
    assert_eq!(ns.keys(), vec![1, 5, 9]);
    for (key, data) in payloads {
        assert_eq!(ns.payload(ns.lookup(key).unwrap()).unwrap(), data, "key {key}");
    }
}

#[test]
fn the_flags_declare_the_leaf_type_and_skip_sub_blocks() {
    assert_eq!(bulk_load(LeafType::B, true, &[]).unwrap()[FLAGS], 0b11);
    assert_eq!(bulk_load(LeafType::B, false, &[]).unwrap()[FLAGS], 0b01);
    assert_eq!(bulk_load(LeafType::A, true, &[]).unwrap()[FLAGS], 0b10);
    assert_eq!(bulk_load(LeafType::A, false, &[]).unwrap()[FLAGS], 0b00);
}

#[test]
fn an_empty_tree_is_empty_and_answers_nothing() {
    let ns = open(image(0));
    assert!(ns.is_empty());
    assert_eq!(ns.len(), 0);
    assert_eq!(ns.keys(), Vec::<u64>::new());
    assert_eq!(ns.lookup(0), None);
    assert!(!open(image(1)).is_empty());
}
