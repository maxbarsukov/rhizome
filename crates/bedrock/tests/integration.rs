//! End-to-end tests against a real `RocksDB` instance in a tempdir.

use bedrock::BedrockEngine;
use rhizome_proto::v1::{property_value, Edge, Hlc, Property, PropertyValue, Vertex};
use tempfile::TempDir;

fn engine() -> (BedrockEngine, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let e = BedrockEngine::open(dir.path()).unwrap();
    (e, dir)
}

fn vertex(id: u64, vtype: &str) -> Vertex {
    Vertex {
        id,
        vertex_type: vtype.into(),
        properties: vec![Property {
            name: "n".into(),
            value: Some(PropertyValue {
                value: Some(property_value::Value::IntVal(i64::try_from(id).unwrap())),
            }),
        }],
        embedding: None,
        updated_at: Some(Hlc {
            physical: 1,
            logical: 0,
        }),
    }
}

fn edge(from: u64, to: u64, et: &str) -> Edge {
    Edge {
        from,
        to,
        edge_type: et.into(),
        weight: 1.0,
        properties: vec![],
        updated_at: Some(Hlc::default()),
    }
}

#[test]
fn open_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    {
        let _e = BedrockEngine::open(dir.path()).unwrap();
    }
    // Reopen: existing CFs must not cause an error.
    let _e2 = BedrockEngine::open(dir.path()).unwrap();
}

#[test]
fn put_and_get_vertex() {
    let (e, _d) = engine();
    assert!(e.get_vertex(1).unwrap().is_none());

    let v = vertex(1, "Person");
    let mut b = e.batch();
    b.put_vertex(&v).unwrap();
    e.apply(b).unwrap();

    assert_eq!(e.get_vertex(1).unwrap(), Some(v));
}

#[test]
fn delete_vertex_removes_row() {
    let (e, _d) = engine();
    let mut b = e.batch();
    b.put_vertex(&vertex(7, "X")).unwrap();
    e.apply(b).unwrap();

    let mut b = e.batch();
    b.delete_vertex(7).unwrap();
    e.apply(b).unwrap();

    assert!(e.get_vertex(7).unwrap().is_none());
}

#[test]
fn put_edge_is_readable_via_out_cf() {
    let (e, _d) = engine();
    let ed = edge(1, 2, "FRIEND");
    let mut b = e.batch();
    b.put_edge(&ed).unwrap();
    e.apply(b).unwrap();

    assert_eq!(e.get_edge(1, "FRIEND", 2).unwrap(), Some(ed));
    assert!(e.get_edge(1, "FRIEND", 3).unwrap().is_none());
    assert!(e.get_edge(2, "FRIEND", 1).unwrap().is_none());
}

#[test]
fn delete_edge_removes_both_mirrors() {
    let (e, _d) = engine();
    let ed = edge(1, 2, "FRIEND");
    let mut b = e.batch();
    b.put_edge(&ed).unwrap();
    e.apply(b).unwrap();
    assert!(e.get_edge(1, "FRIEND", 2).unwrap().is_some());

    let mut b = e.batch();
    b.delete_edge(1, "FRIEND", 2).unwrap();
    e.apply(b).unwrap();

    assert!(e.get_edge(1, "FRIEND", 2).unwrap().is_none());
}

#[test]
fn batch_is_atomic_across_multiple_puts() {
    let (e, _d) = engine();
    let mut b = e.batch();
    b.put_vertex(&vertex(10, "A")).unwrap();
    b.put_vertex(&vertex(11, "A")).unwrap();
    b.put_edge(&edge(10, 11, "LINK")).unwrap();
    e.apply(b).unwrap();

    assert!(e.get_vertex(10).unwrap().is_some());
    assert!(e.get_vertex(11).unwrap().is_some());
    assert!(e.get_edge(10, "LINK", 11).unwrap().is_some());
}

#[test]
fn scan_out_edges_returns_only_matching_from() {
    let (e, _d) = engine();
    let mut b = e.batch();
    b.put_edge(&edge(1, 2, "FRIEND")).unwrap();
    b.put_edge(&edge(1, 3, "FRIEND")).unwrap();
    b.put_edge(&edge(1, 4, "LIKES")).unwrap();
    b.put_edge(&edge(9, 2, "FRIEND")).unwrap();
    e.apply(b).unwrap();

    let out = e.scan_out_edges(1).unwrap();
    assert_eq!(out.len(), 3);
    assert!(out.iter().all(|e| e.from == 1));

    let out_typed = e.scan_out_edges_typed(1, "FRIEND").unwrap();
    assert_eq!(out_typed.len(), 2);
    assert!(out_typed.iter().all(|e| e.edge_type == "FRIEND"));

    assert_eq!(e.scan_out_edges(42).unwrap().len(), 0);
}

#[test]
fn scan_in_edges_uses_in_mirror() {
    // Direct proof that the CF_EDGES_IN write path is correct: if we
    // only ever wrote the out-mirror, this scan would come back empty.
    let (e, _d) = engine();
    let mut b = e.batch();
    b.put_edge(&edge(1, 5, "FOLLOWS")).unwrap();
    b.put_edge(&edge(2, 5, "FOLLOWS")).unwrap();
    b.put_edge(&edge(3, 5, "BLOCKS")).unwrap();
    b.put_edge(&edge(1, 6, "FOLLOWS")).unwrap();
    e.apply(b).unwrap();

    let inn = e.scan_in_edges(5).unwrap();
    assert_eq!(inn.len(), 3);
    assert!(inn.iter().all(|e| e.to == 5));

    assert_eq!(e.scan_in_edges(6).unwrap().len(), 1);
    assert_eq!(e.scan_in_edges(999).unwrap().len(), 0);
}

#[test]
fn delete_edge_is_visible_in_both_scans() {
    let (e, _d) = engine();
    let mut b = e.batch();
    b.put_edge(&edge(1, 2, "R")).unwrap();
    b.put_edge(&edge(1, 3, "R")).unwrap();
    e.apply(b).unwrap();

    let mut b = e.batch();
    b.delete_edge(1, "R", 2).unwrap();
    e.apply(b).unwrap();

    assert_eq!(e.scan_out_edges(1).unwrap().len(), 1);
    assert_eq!(e.scan_in_edges(2).unwrap().len(), 0);
    assert_eq!(e.scan_in_edges(3).unwrap().len(), 1);
}

#[test]
fn cascade_delete_removes_vertex_and_all_adjacent_edges() {
    let (e, _d) = engine();
    let mut b = e.batch();
    b.put_vertex(&vertex(1, "Hub")).unwrap();
    b.put_vertex(&vertex(2, "Leaf")).unwrap();
    b.put_vertex(&vertex(3, "Leaf")).unwrap();
    b.put_vertex(&vertex(4, "Leaf")).unwrap();
    b.put_edge(&edge(1, 2, "OUT")).unwrap();
    b.put_edge(&edge(1, 3, "OUT")).unwrap();
    b.put_edge(&edge(4, 1, "IN")).unwrap();
    e.apply(b).unwrap();

    let mut b = e.batch();
    b.delete_vertex_cascade(1).unwrap();
    e.apply(b).unwrap();

    assert!(e.get_vertex(1).unwrap().is_none());
    assert!(e.get_vertex(2).unwrap().is_some());
    assert!(e.get_vertex(4).unwrap().is_some());

    // No edge - in either mirror - still references vertex 1.
    assert_eq!(e.scan_out_edges(1).unwrap().len(), 0);
    assert_eq!(e.scan_in_edges(1).unwrap().len(), 0);
    assert_eq!(e.scan_in_edges(2).unwrap().len(), 0);
    assert_eq!(e.scan_in_edges(3).unwrap().len(), 0);
    assert_eq!(e.scan_out_edges(4).unwrap().len(), 0);
}

#[test]
fn vector_put_get_and_knn_linear_scan() {
    let (e, _d) = engine();
    assert!(e.get_vector(1).unwrap().is_none());

    let mut b = e.batch();
    b.put_vector(1, &[0.0, 0.0]).unwrap();
    b.put_vector(2, &[1.0, 0.0]).unwrap();
    b.put_vector(3, &[0.0, 10.0]).unwrap();
    b.put_vector(4, &[0.1, 0.1]).unwrap();
    e.apply(b).unwrap();

    assert_eq!(e.get_vector(2).unwrap(), Some(vec![1.0, 0.0]));

    let top = e.knn(&[0.0, 0.0], 2).unwrap();
    assert_eq!(top.len(), 2);
    // Nearest should be vertex 1 (self, dist 0), then 4 (dist 0.02).
    assert_eq!(top[0].0, 1);
    assert!((top[0].1 - 0.0).abs() < 1e-6);
    assert_eq!(top[1].0, 4);
}

#[test]
fn knn_returns_all_when_k_exceeds_count() {
    let (e, _d) = engine();
    let mut b = e.batch();
    b.put_vector(10, &[1.0]).unwrap();
    b.put_vector(11, &[2.0]).unwrap();
    e.apply(b).unwrap();

    let top = e.knn(&[0.0], 10).unwrap();
    assert_eq!(top.len(), 2);
    assert_eq!(top[0].0, 10);
    assert_eq!(top[1].0, 11);

    assert!(e.knn(&[0.0], 0).unwrap().is_empty());
}

#[test]
fn knn_rejects_dimension_mismatch() {
    let (e, _d) = engine();
    let mut b = e.batch();
    b.put_vector(1, &[1.0, 2.0, 3.0]).unwrap();
    e.apply(b).unwrap();

    assert!(e.knn(&[1.0, 2.0], 1).is_err());
}

#[test]
fn delete_vector_removes_row() {
    let (e, _d) = engine();
    let mut b = e.batch();
    b.put_vector(1, &[1.0, 1.0]).unwrap();
    e.apply(b).unwrap();
    assert!(e.get_vector(1).unwrap().is_some());

    let mut b = e.batch();
    b.delete_vector(1).unwrap();
    e.apply(b).unwrap();

    assert!(e.get_vector(1).unwrap().is_none());
    assert!(e.knn(&[0.0, 0.0], 1).unwrap().is_empty());
}

#[test]
fn checkpoint_produces_readable_snapshot() {
    use bedrock::BedrockEngine;

    let src_dir = tempfile::tempdir().unwrap();
    let cp_parent = tempfile::tempdir().unwrap();
    let cp_path = cp_parent.path().join("snap-001");

    {
        let e = BedrockEngine::open(src_dir.path()).unwrap();
        let mut b = e.batch();
        b.put_vertex(&vertex(1, "P")).unwrap();
        b.put_edge(&edge(1, 2, "R")).unwrap();
        b.put_vector(1, &[3.0, 4.0]).unwrap();
        e.apply(b).unwrap();

        // Target must not exist; RocksDB creates it.
        assert!(!cp_path.exists());
        e.create_checkpoint(&cp_path).unwrap();
        assert!(cp_path.is_dir());
    }

    // Open the checkpoint as its own database and verify contents.
    let e2 = BedrockEngine::open(&cp_path).unwrap();
    assert!(e2.get_vertex(1).unwrap().is_some());
    assert!(e2.get_edge(1, "R", 2).unwrap().is_some());
    assert_eq!(e2.get_vector(1).unwrap(), Some(vec![3.0, 4.0]));
}

#[test]
fn data_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let e = BedrockEngine::open(dir.path()).unwrap();
        let mut b = e.batch();
        b.put_vertex(&vertex(99, "P")).unwrap();
        b.put_edge(&edge(99, 100, "R")).unwrap();
        e.apply(b).unwrap();
    }
    let e = BedrockEngine::open(dir.path()).unwrap();
    assert!(e.get_vertex(99).unwrap().is_some());
    assert!(e.get_edge(99, "R", 100).unwrap().is_some());
}
