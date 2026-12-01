use serial_test::serial;
use tempfile::tempdir;
use umadb_client::UmaDbClient;
use umadb_core::db::UmaDb;
use umadb_dcb::{DcbAppendCondition, DcbError, DcbEvent, DcbEventStoreSync, DcbQuery, DcbQueryItem, TrackingInfo};
use uuid::Uuid;
use tests_integration::TempServer;

// Helper function to run the test with implementations of the DCBEventStoreSync trait
pub fn dcb_event_store_test<T: DcbEventStoreSync>(event_store: &T) {
    // Test head() method on empty store
    let head_position = event_store.head().unwrap();
    assert_eq!(None, head_position);

    // Read all, expect no results.
    let (result, head) = event_store.read_with_head(None, None, false, None).unwrap();
    assert_eq!(0, result.len());
    assert_eq!(None, head);

    // Read all backwards, expect no results.
    let (result, head) = event_store.read_with_head(None, None, true, None).unwrap();
    assert_eq!(0, result.len());
    assert_eq!(None, head);

    // Append one event, carrying non-empty metadata.
    let mut event1_metadata = Vec::new();
    event1_metadata.push(("source".to_string(), "integration-test".to_string()));
    event1_metadata.push(("correlation_id".to_string(), "abc-123".to_string()));
    let event1 = DcbEvent {
        event_type: "type1".to_string(),
        data: b"data1".to_vec(),
        tags: vec!["tagX".to_string()],
        uuid: None,
        metadata: event1_metadata.clone(),
    };
    let position = event_store
        .append(vec![event1.clone()], None, None)
        .unwrap();

    // Check the returned position is 1.
    assert_eq!(1, position);

    // Test head() method after appending one event
    let head_position = event_store.head().unwrap();
    assert_eq!(Some(1), head_position);

    // Read all, expect one event. Metadata must survive the round-trip
    // (through the core persistence layer and, for the gRPC client, the wire).
    let (result, head) = event_store.read_with_head(None, None, false, None).unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event1.data, result[0].event.data);
    assert_eq!(event1.uuid, result[0].event.uuid);
    assert_eq!(event1_metadata, result[0].event.metadata);
    assert_eq!(head_position, head);

    // Read all backwards, expect one event.
    let (result, head) = event_store.read_with_head(None, None, true, None).unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event1.data, result[0].event.data);
    assert_eq!(event1.uuid, result[0].event.uuid);
    assert_eq!(head_position, head);

    // Read all after position 1, expect no events (and head is None).
    let (result, head) = event_store
        .read_with_head(None, Some(1), false, None)
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(None, head);

    // Read all backwards before position 3, expect one event (and head is Some(1)).
    let (result, head) = event_store
        .read_with_head(None, Some(3), true, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(head_position, head);

    // Read all backwards before position 2, expect one event (and head is Some(1)).
    let (result, head) = event_store
        .read_with_head(None, Some(2), true, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(Some(1), head);

    // Read all backwards before position 1, expect no events (and head is Some(0)).
    let (result, head) = event_store
        .read_with_head(None, Some(1), true, None)
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(Some(0), head);

    // Read all limit 1, expect one event (and head is Some(1)).
    let (result, head) = event_store
        .read_with_head(None, None, false, Some(1))
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event1.data, result[0].event.data);
    assert_eq!(Some(1), head);

    // Read all backwards limit 1, expect one event (and head is None).
    let (result, head) = event_store
        .read_with_head(None, None, true, Some(1))
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event1.data, result[0].event.data);
    assert_eq!(None, head);

    // Read all limit 0, expect no events (and head is None).
    let (result, head) = event_store
        .read_with_head(None, None, false, Some(0))
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(None, head);

    // Read all, backwards, limit 0, expect no events (and head is None).
    let (result, head) = event_store
        .read_with_head(None, None, true, Some(0))
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(None, head);

    // Read events with type1, expect 1 event.
    let query_type1 = DcbQuery {
        items: vec![DcbQueryItem {
            types: vec!["type1".to_string()],
            tags: vec![],
        }],
    };
    let (result, head) = event_store
        .read_with_head(Some(query_type1.clone()), None, false, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event1.data, result[0].event.data);
    assert_eq!(head_position, head);

    // Read events with type1 backwards, expect 1 event.
    let (result, head) = event_store
        .read_with_head(Some(query_type1.clone()), None, true, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event1.data, result[0].event.data);
    assert_eq!(head_position, head);

    // Read events with type2, expect no events.
    let query_type2 = DcbQuery {
        items: vec![DcbQueryItem {
            types: vec!["type2".to_string()],
            tags: vec![],
        }],
    };
    let (result, head) = event_store
        .read_with_head(Some(query_type2.clone()), None, false, None)
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(head_position, head);

    // Read events with type2 backwards, expect no events.
    let (result, head) = event_store
        .read_with_head(Some(query_type2.clone()), None, true, None)
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(head_position, head);

    // Read events with tagX, expect one event.
    let query_tag_x = DcbQuery {
        items: vec![DcbQueryItem {
            types: vec![],
            tags: vec!["tagX".to_string()],
        }],
    };
    let (result, head) = event_store
        .read_with_head(Some(query_tag_x.clone()), None, false, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event1.data, result[0].event.data);
    assert_eq!(head_position, head);

    // Backwards
    let (result, head) = event_store
        .read_with_head(Some(query_tag_x.clone()), None, true, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event1.data, result[0].event.data);
    assert_eq!(head_position, head);

    // Read events with tagY, expect no events.
    let query_tag_y = DcbQuery {
        items: vec![DcbQueryItem {
            types: vec![],
            tags: vec!["tagY".to_string()],
        }],
    };
    let (result, head) = event_store
        .read_with_head(Some(query_tag_y.clone()), None, false, None)
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(head_position, head);

    let (result, head) = event_store
        .read_with_head(Some(query_tag_y.clone()), None, true, None)
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(head_position, head);

    // Read events with type1 and tagX, expect one event.
    let query_type1_tag_x = DcbQuery {
        items: vec![DcbQueryItem {
            types: vec!["type1".to_string()],
            tags: vec!["tagX".to_string()],
        }],
    };
    let (result, head) = event_store
        .read_with_head(Some(query_type1_tag_x.clone()), None, false, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(head_position, head);

    // Backwards
    let (result, head) = event_store
        .read_with_head(Some(query_type1_tag_x.clone()), None, true, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(head_position, head);

    // Read events with type1 and tagY, expect no events.
    let query_type1_tag_y = DcbQuery {
        items: vec![DcbQueryItem {
            types: vec!["type1".to_string()],
            tags: vec!["tagY".to_string()],
        }],
    };
    let (result, head) = event_store
        .read_with_head(Some(query_type1_tag_y.clone()), None, false, None)
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(head_position, head);

    let (result, head) = event_store
        .read_with_head(Some(query_type1_tag_y.clone()), None, true, None)
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(head_position, head);

    // Read events with type2 and tagX, expect no events.
    let query_type2_tag_x = DcbQuery {
        items: vec![DcbQueryItem {
            types: vec!["type2".to_string()],
            tags: vec!["tagX".to_string()],
        }],
    };
    let (result, head) = event_store
        .read_with_head(Some(query_type2_tag_x.clone()), None, false, None)
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(head_position, head);

    let (result, head) = event_store
        .read_with_head(Some(query_type2_tag_x.clone()), None, true, None)
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(head_position, head);

    // Append two more events.
    let event2 = DcbEvent {
        event_type: "type2".to_string(),
        data: b"data2".to_vec(),
        tags: vec!["tagA".to_string(), "tagB".to_string()],
        uuid: None,
        metadata: Vec::new(),
    };
    let event3 = DcbEvent {
        event_type: "type3".to_string(),
        data: b"data3".to_vec(),
        tags: vec!["tagA".to_string(), "tagC".to_string()],
        uuid: None,
        metadata: Vec::new(),
    };
    let position = event_store
        .append(vec![event2.clone(), event3.clone()], None, None)
        .unwrap();

    // Check the returned position is 3
    assert_eq!(3, position);

    // Test head() method after appending more events
    let head_position = event_store.head().unwrap();
    assert_eq!(Some(3), head_position);

    // Read all, expect 3 events (in ascending order).
    let (result, head) = event_store.read_with_head(None, None, false, None).unwrap();
    assert_eq!(3, result.len());
    assert_eq!(event1.data, result[0].event.data);
    assert_eq!(event2.data, result[1].event.data);
    assert_eq!(event3.data, result[2].event.data);
    assert_eq!(head_position, head);

    // Read all backwards, expect 3 events (in descending order).
    let (result, head) = event_store.read_with_head(None, None, true, None).unwrap();
    assert_eq!(3, result.len());
    assert_eq!(event3.data, result[0].event.data);
    assert_eq!(event2.data, result[1].event.data);
    assert_eq!(event1.data, result[2].event.data);
    assert_eq!(head_position, head);

    // Read all after 1, expect two events.
    let (result, head) = event_store
        .read_with_head(None, Some(1), false, None)
        .unwrap();
    assert_eq!(2, result.len());
    assert_eq!(event2.data, result[0].event.data);
    assert_eq!(event3.data, result[1].event.data);
    assert_eq!(None, head);

    // Read all backwards before 3, expect two events.
    let (result, head) = event_store
        .read_with_head(None, Some(3), true, None)
        .unwrap();
    assert_eq!(2, result.len());
    assert_eq!(event2.data, result[0].event.data);
    assert_eq!(event1.data, result[1].event.data);
    assert_eq!(Some(2), head);

    // Read all after 2, expect one event.
    let (result, head) = event_store
        .read_with_head(None, Some(2), false, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event3.data, result[0].event.data);
    assert_eq!(None, head);

    // Read all backwards before 4, expect three events.
    let (result, head) = event_store
        .read_with_head(None, Some(4), true, None)
        .unwrap();
    assert_eq!(3, result.len());
    assert_eq!(event3.data, result[0].event.data);
    assert_eq!(event2.data, result[1].event.data);
    assert_eq!(event1.data, result[2].event.data);
    assert_eq!(head_position, head);

    // Read all after 1, limit 1, expect one event.
    let (result, head) = event_store
        .read_with_head(None, Some(1), false, Some(1))
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event2.data, result[0].event.data);
    assert_eq!(None, head);

    // Read all before 3, backwards, limit 1, expect one event.
    let (result, head) = event_store
        .read_with_head(None, Some(3), true, Some(1))
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event2.data, result[0].event.data);
    assert_eq!(None, head);

    // Read all after 10, limit 10, expect zero events.
    let (result, head) = event_store
        .read_with_head(None, Some(10), false, Some(10))
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(None, head);

    // Read all before 12, backwards, limit 10, expect three events.
    let (result, head) = event_store
        .read_with_head(None, Some(12), true, Some(10))
        .unwrap();
    assert_eq!(3, result.len());
    assert_eq!(event3.data, result[0].event.data);
    assert_eq!(event2.data, result[1].event.data);
    assert_eq!(event1.data, result[2].event.data);
    assert_eq!(None, head);

    // Read type1 after 1, expect no events.
    let (result, head) = event_store
        .read_with_head(Some(query_type1.clone()), Some(1), false, None)
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(None, head);

    // Read type1 backwards before 3, expect one event.
    let (result, head) = event_store
        .read_with_head(Some(query_type1.clone()), Some(3), true, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event1.data, result[0].event.data);
    assert_eq!(Some(2), head);

    // Read tagX after 1, expect no events.
    let (result, head) = event_store
        .read_with_head(Some(query_tag_x.clone()), Some(1), false, None)
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(None, head);

    // Read tagX before 3, backwards, expect no events.
    let (result, head) = event_store
        .read_with_head(Some(query_tag_x.clone()), Some(3), true, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event1.data, result[0].event.data);
    assert_eq!(Some(2), head);

    // Read tagX after 1, limit 1 expect no events.
    let (result, head) = event_store
        .read_with_head(Some(query_tag_x.clone()), Some(1), false, Some(1))
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(None, head);

    // Read tagX backwards before 3, limit 1 expect one event.
    let (result, head) = event_store
        .read_with_head(Some(query_tag_x.clone()), Some(3), true, Some(1))
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event1.data, result[0].event.data);
    assert_eq!(None, head);

    // Read type1 and tagX after 1, expect no events.
    let (result, head) = event_store
        .read_with_head(Some(query_type1_tag_x.clone()), Some(1), false, None)
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(None, head);

    // Read type1 and tagX, before 3, backwards, expect no events.
    let (result, head) = event_store
        .read_with_head(Some(query_type1_tag_x.clone()), Some(3), true, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event1.data, result[0].event.data);
    assert_eq!(Some(2), head);

    // Read events with tagA, expect two events.
    let query_tag_a = DcbQuery {
        items: vec![DcbQueryItem {
            types: vec![],
            tags: vec!["tagA".to_string()],
        }],
    };
    let (result, head) = event_store
        .read_with_head(Some(query_tag_a.clone()), None, false, None)
        .unwrap();
    assert_eq!(2, result.len());
    assert_eq!(event2.data, result[0].event.data);
    assert_eq!(event3.data, result[1].event.data);
    assert_eq!(head_position, head);

    // Backwards
    let (result, head) = event_store
        .read_with_head(Some(query_tag_a.clone()), None, true, None)
        .unwrap();
    assert_eq!(2, result.len());
    assert_eq!(event3.data, result[0].event.data);
    assert_eq!(event2.data, result[1].event.data);
    assert_eq!(head_position, head);

    // Read events with tagA and tagB, expect one event.
    let query_tag_a_and_b = DcbQuery {
        items: vec![DcbQueryItem {
            types: vec![],
            tags: vec!["tagA".to_string(), "tagB".to_string()],
        }],
    };
    let (result, head) = event_store
        .read_with_head(Some(query_tag_a_and_b.clone()), None, false, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event2.data, result[0].event.data);
    assert_eq!(head_position, head);

    // Backwards
    let (result, head) = event_store
        .read_with_head(Some(query_tag_a_and_b.clone()), None, true, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event2.data, result[0].event.data);
    assert_eq!(head_position, head);

    // Read events with tagB or tagC, expect two events.
    let query_tag_b_or_c = DcbQuery {
        items: vec![
            DcbQueryItem {
                types: vec![],
                tags: vec!["tagB".to_string()],
            },
            DcbQueryItem {
                types: vec![],
                tags: vec!["tagC".to_string()],
            },
        ],
    };
    let (result, head) = event_store
        .read_with_head(Some(query_tag_b_or_c.clone()), None, false, None)
        .unwrap();
    assert_eq!(2, result.len());
    assert_eq!(event2.data, result[0].event.data);
    assert_eq!(event3.data, result[1].event.data);
    assert_eq!(head_position, head);

    // Backwards
    let (result, head) = event_store
        .read_with_head(Some(query_tag_b_or_c.clone()), None, true, None)
        .unwrap();
    assert_eq!(2, result.len());
    assert_eq!(event3.data, result[0].event.data);
    assert_eq!(event2.data, result[1].event.data);
    assert_eq!(head_position, head);

    // Read events with tagX or tagY, expect one event.
    let query_tag_x_or_y = DcbQuery {
        items: vec![
            DcbQueryItem {
                types: vec![],
                tags: vec!["tagX".to_string()],
            },
            DcbQueryItem {
                types: vec![],
                tags: vec!["tagY".to_string()],
            },
        ],
    };
    let (result, head) = event_store
        .read_with_head(Some(query_tag_x_or_y.clone()), None, false, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event1.data, result[0].event.data);
    assert_eq!(head_position, head);

    // Backwards
    let (result, head) = event_store
        .read_with_head(Some(query_tag_x_or_y.clone()), None, true, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event1.data, result[0].event.data);
    assert_eq!(head_position, head);

    // Read events with type2 and tagA, expect one event.
    let query_type2_tag_a = DcbQuery {
        items: vec![DcbQueryItem {
            types: vec!["type2".to_string()],
            tags: vec!["tagA".to_string()],
        }],
    };
    let (result, head) = event_store
        .read_with_head(Some(query_type2_tag_a.clone()), None, false, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event2.data, result[0].event.data);
    assert_eq!(head_position, head);

    // Backwards
    let (result, head) = event_store
        .read_with_head(Some(query_type2_tag_a.clone()), None, true, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event2.data, result[0].event.data);
    assert_eq!(head_position, head);

    // Read events with type2 and tagA after 2, expect no events.
    let (result, head) = event_store
        .read_with_head(Some(query_type2_tag_a.clone()), Some(2), false, None)
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(None, head);

    // Backwards
    let (result, head) = event_store
        .read_with_head(Some(query_type2_tag_a.clone()), Some(4), true, None)
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event2.data, result[0].event.data);
    assert_eq!(head_position, head);

    // Read events with type2 and tagB, or with type3 and tagC, expect two events.
    let query_type2_tag_b_or_type3_tagc = DcbQuery {
        items: vec![
            DcbQueryItem {
                types: vec!["type2".to_string()],
                tags: vec!["tagB".to_string()],
            },
            DcbQueryItem {
                types: vec!["type3".to_string()],
                tags: vec!["tagC".to_string()],
            },
        ],
    };
    let (result, head) = event_store
        .read_with_head(
            Some(query_type2_tag_b_or_type3_tagc.clone()),
            None,
            false,
            None,
        )
        .unwrap();
    assert_eq!(2, result.len());
    assert_eq!(event2.data, result[0].event.data);
    assert_eq!(event3.data, result[1].event.data);
    assert_eq!(head_position, head);

    // Backwards
    let (result, head) = event_store
        .read_with_head(
            Some(query_type2_tag_b_or_type3_tagc.clone()),
            None,
            true,
            None,
        )
        .unwrap();
    assert_eq!(2, result.len());
    assert_eq!(event3.data, result[0].event.data);
    assert_eq!(event2.data, result[1].event.data);
    assert_eq!(head_position, head);

    // Backwards limit 1
    let (result, head) = event_store
        .read_with_head(
            Some(query_type2_tag_b_or_type3_tagc.clone()),
            None,
            true,
            Some(1),
        )
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event3.data, result[0].event.data);
    assert_eq!(None, head);

    // Repeat with query items in different order, expect events in ascending order.
    let query_type3_tag_c_or_type2_tag_b = DcbQuery {
        items: vec![
            DcbQueryItem {
                types: vec!["type3".to_string()],
                tags: vec!["tagC".to_string()],
            },
            DcbQueryItem {
                types: vec!["type2".to_string()],
                tags: vec!["tagB".to_string()],
            },
        ],
    };
    let (result, head) = event_store
        .read_with_head(
            Some(query_type3_tag_c_or_type2_tag_b.clone()),
            None,
            false,
            None,
        )
        .unwrap();
    assert_eq!(2, result.len());
    assert_eq!(event2.data, result[0].event.data);
    assert_eq!(event3.data, result[1].event.data);
    assert_eq!(head_position, head);

    // Backwards
    let (result, head) = event_store
        .read_with_head(
            Some(query_type3_tag_c_or_type2_tag_b.clone()),
            None,
            true,
            None,
        )
        .unwrap();
    assert_eq!(2, result.len());
    assert_eq!(event3.data, result[0].event.data);
    assert_eq!(event2.data, result[1].event.data);
    assert_eq!(head_position, head);

    // Backwards limit 1
    let (result, head) = event_store
        .read_with_head(
            Some(query_type3_tag_c_or_type2_tag_b.clone()),
            None,
            true,
            Some(1),
        )
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(event3.data, result[0].event.data);
    assert_eq!(None, head);

    // Append must fail if recorded events match condition.
    let event4 = DcbEvent {
        event_type: "type4".to_string(),
        data: b"data4".to_vec(),
        tags: vec![],
        uuid: None,
        metadata: Vec::new(),
    };

    // Fail because condition matches all.
    let new = vec![event4.clone()];
    let result = event_store.append(new.clone(), Some(DcbAppendCondition::default()), None);
    assert!(matches!(result, Err(DcbError::IntegrityError(_))));

    // Fail because condition matches all after 1.
    let result = event_store.append(
        new.clone(),
        Some(DcbAppendCondition {
            fail_if_events_match: DcbQuery::default(),
            after: Some(1),
        }),
        None,
    );
    assert!(matches!(result, Err(DcbError::IntegrityError(_))));

    // Fail because condition matches type1.
    let result = event_store.append(
        new.clone(),
        Some(DcbAppendCondition {
            fail_if_events_match: query_type1.clone(),
            after: None,
        }),
        None,
    );
    assert!(matches!(result, Err(DcbError::IntegrityError(_))));

    // Fail because condition matches type2 after 1.
    let result = event_store.append(
        new.clone(),
        Some(DcbAppendCondition {
            fail_if_events_match: query_type2.clone(),
            after: Some(1),
        }),
        None,
    );
    assert!(matches!(result, Err(DcbError::IntegrityError(_))));

    // Fail because condition matches tagX.
    let result = event_store.append(
        new.clone(),
        Some(DcbAppendCondition {
            fail_if_events_match: query_tag_x.clone(),
            after: None,
        }),
        None,
    );
    assert!(matches!(result, Err(DcbError::IntegrityError(_))));

    // Fail because condition matches tagA after 1.
    let result = event_store.append(
        new.clone(),
        Some(DcbAppendCondition {
            fail_if_events_match: query_tag_a.clone(),
            after: Some(1),
        }),
        None,
    );
    assert!(matches!(result, Err(DcbError::IntegrityError(_))));

    // Fail because condition matches type1 and tagX.
    let result = event_store.append(
        new.clone(),
        Some(DcbAppendCondition {
            fail_if_events_match: query_type1_tag_x.clone(),
            after: None,
        }),
        None,
    );
    assert!(matches!(result, Err(DcbError::IntegrityError(_))));

    // Fail because condition matches type2 and tagA after 1.
    let result = event_store.append(
        new.clone(),
        Some(DcbAppendCondition {
            fail_if_events_match: query_type2_tag_a.clone(),
            after: Some(1),
        }),
        None,
    );
    assert!(matches!(result, Err(DcbError::IntegrityError(_))));

    // Fail because condition matches tagA and tagB.
    let result = event_store.append(
        new.clone(),
        Some(DcbAppendCondition {
            fail_if_events_match: query_tag_a_and_b.clone(),
            after: None,
        }),
        None,
    );
    assert!(matches!(result, Err(DcbError::IntegrityError(_))));

    // Fail because condition matches tagB or tagC.
    let result = event_store.append(
        new.clone(),
        Some(DcbAppendCondition {
            fail_if_events_match: query_tag_b_or_c.clone(),
            after: None,
        }),
        None,
    );
    assert!(matches!(result, Err(DcbError::IntegrityError(_))));

    // Fail because condition matches tagX or tagY.
    let result = event_store.append(
        new.clone(),
        Some(DcbAppendCondition {
            fail_if_events_match: query_tag_x_or_y.clone(),
            after: None,
        }),
        None,
    );
    assert!(matches!(result, Err(DcbError::IntegrityError(_))));

    // Fail because condition matches with type2 and tagB, or with type3 and tagC.
    let result = event_store.append(
        new.clone(),
        Some(DcbAppendCondition {
            fail_if_events_match: query_type2_tag_b_or_type3_tagc.clone(),
            after: None,
        }),
        None,
    );
    assert!(matches!(result, Err(DcbError::IntegrityError(_))));

    // Can append after 3.
    let position = event_store.append(new.clone(), None, None).unwrap();
    assert_eq!(4, position);

    // Can append match type_n.
    let query_type_n = DcbQuery {
        items: vec![DcbQueryItem {
            types: vec!["typeN".to_string()],
            tags: vec![],
        }],
    };
    let position = event_store
        .append(
            new.clone(),
            Some(DcbAppendCondition {
                fail_if_events_match: query_type_n,
                after: None,
            }),
            None,
        )
        .unwrap();
    assert_eq!(5, position);

    // Can append match tagY.
    let position = event_store
        .append(
            new.clone(),
            Some(DcbAppendCondition {
                fail_if_events_match: query_tag_y.clone(),
                after: None,
            }),
            None,
        )
        .unwrap();
    assert_eq!(6, position);

    // Can append match type1 after 1.
    let position = event_store
        .append(
            new.clone(),
            Some(DcbAppendCondition {
                fail_if_events_match: query_type1.clone(),
                after: Some(1),
            }),
            None,
        )
        .unwrap();
    assert_eq!(7, position);

    // Can append match tagX after 1.
    let position = event_store
        .append(
            new.clone(),
            Some(DcbAppendCondition {
                fail_if_events_match: query_tag_x.clone(),
                after: Some(1),
            }),
            None,
        )
        .unwrap();
    assert_eq!(8, position);

    // Can append match type1 and tagX after 1.
    let position = event_store
        .append(
            new.clone(),
            Some(DcbAppendCondition {
                fail_if_events_match: query_type1_tag_x.clone(),
                after: Some(1),
            }),
            None,
        )
        .unwrap();
    assert_eq!(9, position);

    // Can append match tagX, after 1.
    let position = event_store
        .append(
            new.clone(),
            Some(DcbAppendCondition {
                fail_if_events_match: query_tag_x.clone(),
                after: Some(1),
            }),
            None,
        )
        .unwrap();
    assert_eq!(10, position);

    // Check it works with course subscription consistency boundaries and events.
    let student_id = format!("student1-{}", Uuid::new_v4());
    let student_registered = DcbEvent {
        event_type: "StudentRegistered".to_string(),
        data: format!(r#"{{"name": "Student1", "max_courses": 10}}"#).into_bytes(),
        tags: vec![student_id.clone()],
        uuid: None,
        metadata: Vec::new(),
    };

    let course_id = format!("course1-{}", Uuid::new_v4());
    let course_registered = DcbEvent {
        event_type: "CourseRegistered".to_string(),
        data: format!(r#"{{"name": "Course1", "places": 10}}"#).into_bytes(),
        tags: vec![course_id.clone()],
        uuid: None,
        metadata: Vec::new(),
    };

    let student_joined_course = DcbEvent {
        event_type: "StudentJoinedCourse".to_string(),
        data: format!(
            r#"{{"student_id": "{}", "course_id": "{}"}}"#,
            student_id, course_id
        )
        .into_bytes(),
        tags: vec![course_id.clone(), student_id.clone()],
        uuid: None,
        metadata: Vec::new(),
    };

    let _position = event_store
        .append(
            vec![student_registered.clone()],
            Some(DcbAppendCondition {
                fail_if_events_match: DcbQuery {
                    items: vec![DcbQueryItem {
                        types: vec!["StudentRegistered".to_string()],
                        tags: student_registered.tags.clone(),
                    }],
                },
                after: Some(3),
            }),
            None,
        )
        .unwrap();

    let _position = event_store
        .append(
            vec![course_registered.clone()],
            Some(DcbAppendCondition {
                fail_if_events_match: DcbQuery {
                    items: vec![DcbQueryItem {
                        types: vec![],
                        tags: course_registered.tags.clone(),
                    }],
                },
                after: Some(3),
            }),
            None,
        )
        .unwrap();

    let _position = event_store
        .append(
            vec![student_joined_course.clone()],
            Some(DcbAppendCondition {
                fail_if_events_match: DcbQuery {
                    items: vec![DcbQueryItem {
                        types: vec![],
                        tags: student_joined_course.tags.clone(),
                    }],
                },
                after: Some(3),
            }),
            None,
        )
        .unwrap();

    let head_position = event_store.head().unwrap();

    // Read all
    let (result, head) = event_store.read_with_head(None, None, false, None).unwrap();
    assert_eq!(13, result.len());
    assert_eq!(result[10].event.event_type, student_registered.event_type);
    assert_eq!(result[11].event.event_type, course_registered.event_type);
    assert_eq!(
        result[12].event.event_type,
        student_joined_course.event_type
    );
    assert_eq!(result[10].event.data, student_registered.data);
    assert_eq!(result[11].event.data, course_registered.data);
    assert_eq!(result[12].event.data, student_joined_course.data);
    assert_eq!(result[10].event.tags, student_registered.tags);
    assert_eq!(result[11].event.tags, course_registered.tags);
    assert_eq!(result[12].event.tags, student_joined_course.tags);
    assert_eq!(head_position, head);

    // Read all backwards
    let (result, head) = event_store.read_with_head(None, None, true, None).unwrap();
    assert_eq!(13, result.len());
    assert_eq!(result[2].event.event_type, student_registered.event_type);
    assert_eq!(result[1].event.event_type, course_registered.event_type);
    assert_eq!(result[0].event.event_type, student_joined_course.event_type);
    assert_eq!(result[2].event.data, student_registered.data);
    assert_eq!(result[1].event.data, course_registered.data);
    assert_eq!(result[0].event.data, student_joined_course.data);
    assert_eq!(result[2].event.tags, student_registered.tags);
    assert_eq!(result[1].event.tags, course_registered.tags);
    assert_eq!(result[0].event.tags, student_joined_course.tags);
    assert_eq!(head_position, head);

    // Read student
    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![student_id.clone()],
                }],
            }),
            None,
            false,
            None,
        )
        .unwrap();
    assert_eq!(2, result.len());
    assert_eq!(result[0].event.data, student_registered.data);
    assert_eq!(result[1].event.data, student_joined_course.data);
    assert_eq!(head_position, head);

    // Read student backwards
    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![student_id.clone()],
                }],
            }),
            None,
            true,
            None,
        )
        .unwrap();
    assert_eq!(2, result.len());
    assert_eq!(result[1].event.data, student_registered.data);
    assert_eq!(result[0].event.data, student_joined_course.data);
    assert_eq!(head_position, head);

    // Read course
    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![course_id.clone()],
                }],
            }),
            None,
            false,
            None,
        )
        .unwrap();
    assert_eq!(2, result.len());
    assert_eq!(result[0].event.data, course_registered.data);
    assert_eq!(result[1].event.data, student_joined_course.data);
    assert_eq!(head_position, head);

    // Read course backwards
    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![course_id.clone()],
                }],
            }),
            None,
            true,
            None,
        )
        .unwrap();
    assert_eq!(2, result.len());
    assert_eq!(result[1].event.data, course_registered.data);
    assert_eq!(result[0].event.data, student_joined_course.data);
    assert_eq!(head_position, head);

    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![
                        student_joined_course.tags[0].clone(),
                        student_joined_course.tags[1].clone(),
                    ],
                }],
            }),
            None,
            false,
            None,
        )
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(head_position, head);

    // Read student after position 2
    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![student_id.clone()],
                }],
            }),
            Some(2),
            false,
            None,
        )
        .unwrap();
    assert_eq!(2, result.len());
    assert_eq!(None, head);

    // Read student backwards before position 4
    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![student_id.clone()],
                }],
            }),
            Some(4),
            true,
            None,
        )
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(Some(3), head);

    // Read course start after 2
    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![course_id.clone()],
                }],
            }),
            Some(2),
            false,
            None,
        )
        .unwrap();
    assert_eq!(2, result.len());
    assert_eq!(None, head);

    // Read course backwards before position 4
    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![course_id.clone()],
                }],
            }),
            Some(4),
            true,
            None,
        )
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(Some(3), head);

    // Read joined course after position 2
    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![
                        student_joined_course.tags[0].clone(),
                        student_joined_course.tags[1].clone(),
                    ],
                }],
            }),
            Some(2),
            false,
            None,
        )
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(None, head);

    // Read joined course backwards before position 4
    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![
                        student_joined_course.tags[0].clone(),
                        student_joined_course.tags[1].clone(),
                    ],
                }],
            }),
            Some(4),
            true,
            None,
        )
        .unwrap();
    assert_eq!(0, result.len());
    assert_eq!(Some(3), head);

    // Read student after position 2 limit 1
    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![student_id.clone()],
                }],
            }),
            Some(2),
            false,
            Some(1),
        )
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(None, head);

    // Read student backwards before position 14 limit 1
    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![student_id.clone()],
                }],
            }),
            Some(14),
            true,
            Some(1),
        )
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(None, head);

    // Read course after position 2 limit 1
    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![course_id.clone()],
                }],
            }),
            Some(2),
            false,
            Some(1),
        )
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(None, head);

    // Read course backwards before position 14 limit 1
    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![course_id.clone()],
                }],
            }),
            Some(14),
            true,
            Some(1),
        )
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(None, head);

    // Read joined course after position 2 limit 1
    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![
                        student_joined_course.tags[0].clone(),
                        student_joined_course.tags[1].clone(),
                    ],
                }],
            }),
            Some(2),
            false,
            Some(1),
        )
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(None, head);

    // Read joined course backwards before position 14 limit 1
    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![
                        student_joined_course.tags[0].clone(),
                        student_joined_course.tags[1].clone(),
                    ],
                }],
            }),
            Some(14),
            true,
            Some(1),
        )
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(None, head);

    // Read both students
    let consistency_boundary = DcbQuery {
        items: vec![
            DcbQueryItem {
                types: vec![
                    "StudentRegistered".to_string(),
                    "StudentJoinedCourse".to_string(),
                ],
                tags: vec![student_id.clone()],
            },
            DcbQueryItem {
                types: vec![
                    "CourseRegistered".to_string(),
                    "StudentJoinedCourse".to_string(),
                ],
                tags: vec![course_id.clone()],
            },
        ],
    };
    let (result, head) = event_store
        .read_with_head(Some(consistency_boundary.clone()), None, false, None)
        .unwrap();
    assert_eq!(3, result.len());
    assert_eq!(result[0].event.data, student_registered.data);
    assert_eq!(result[1].event.data, course_registered.data);
    assert_eq!(result[2].event.data, student_joined_course.data);
    assert_eq!(head_position, head);

    // Read both students backwards
    let (result, head) = event_store
        .read_with_head(Some(consistency_boundary.clone()), None, true, None)
        .unwrap();
    assert_eq!(3, result.len());
    assert_eq!(result[2].event.data, student_registered.data);
    assert_eq!(result[1].event.data, course_registered.data);
    assert_eq!(result[0].event.data, student_joined_course.data);
    assert_eq!(head_position, head);

    // Final test of head() method after all operations
    let head_position = event_store.head().unwrap();
    assert_eq!(Some(13), head_position);

    // Test UUID attribute is maintained.
    let event5 = DcbEvent {
        event_type: "type5".to_string(),
        data: b"data5".to_vec(),
        tags: vec!["tag5".to_string()],
        uuid: Some(Uuid::new_v4()),
        metadata: Vec::new(),
    };

    let commit_position5 = event_store
        .append(
            vec![event5.clone()],
            Some(DcbAppendCondition {
                fail_if_events_match: DcbQuery {
                    items: vec![DcbQueryItem {
                        types: vec![],
                        tags: event5.tags.clone(),
                    }],
                },
                after: Some(13),
            }),
            None,
        )
        .unwrap();

    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: event5.tags.clone(),
                }],
            }),
            Some(13),
            false,
            None,
        )
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(None, head);
    assert_eq!(event5.data, result[0].event.data);
    assert_eq!(event5.uuid, result[0].event.uuid);

    // Check UUID activates idempotency.
    let commit_position6 = event_store
        .append(
            vec![event5.clone()],
            Some(DcbAppendCondition {
                fail_if_events_match: DcbQuery {
                    items: vec![DcbQueryItem {
                        types: vec![],
                        tags: event5.tags.clone(),
                    }],
                },
                after: Some(13),
            }),
            None,
        )
        .unwrap();

    assert_eq!(commit_position5, commit_position6);

    let (result, head) = event_store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: event5.tags.clone(),
                }],
            }),
            Some(13),
            false,
            None,
        )
        .unwrap();
    assert_eq!(1, result.len());
    assert_eq!(None, head);
    assert_eq!(event5.data, result[0].event.data);
    assert_eq!(event5.uuid, result[0].event.uuid);
}

pub fn dcb_event_store_edge_cases_test<T: DcbEventStoreSync>(event_store: &T) {
    // --- 1. Empty store read_with_head edge cases ---
    assert_eq!((0, None), {
        let (e, h) = event_store.read_with_head(None, Some(0), false, None).unwrap();
        (e.len(), h)
    });
    assert_eq!((0, None), {
        let (e, h) = event_store.read_with_head(None, Some(5), false, None).unwrap();
        (e.len(), h)
    });
    assert_eq!((0, None), {
        let (e, h) = event_store.read_with_head(None, Some(5), true, None).unwrap();
        (e.len(), h)
    });
    assert_eq!((0, None), {
        let (e, h) = event_store.read_with_head(None, None, false, Some(5)).unwrap();
        (e.len(), h)
    });
    assert_eq!((0, None), {
        let (e, h) = event_store.read_with_head(None, Some(5), true, Some(5)).unwrap();
        (e.len(), h)
    });

    // Baseline empty append (no condition, no tracking) -> Ok(0)
    assert_eq!(0, event_store.append(vec![], None, None).unwrap());
    assert_eq!(None, event_store.head().unwrap());

    // Empty append WITH tracking on empty store must record tracking!
    // (Catches Bug 2 in UmaDb::append where `if events.is_empty() { return Ok(0); }` skipped tracking)
    assert_eq!(None, event_store.get_tracking_info("upstream-a").unwrap());
    let pos = event_store
        .append(
            vec![],
            None,
            Some(TrackingInfo {
                source: "upstream-a".to_string(),
                position: 10,
            }),
        )
        .unwrap();
    assert_eq!(0, pos);
    assert_eq!(
        Some(10),
        event_store.get_tracking_info("upstream-a").unwrap()
    );

    // --- 2. Populate events covering untagged, multi-tag, and duplicate-tag cases ---
    let e1 = DcbEvent {
        event_type: "TypeA".to_string(),
        data: b"1".to_vec(),
        tags: vec!["tag1".to_string()],
        uuid: Some(Uuid::new_v4()),
        metadata: Vec::new(),
    };
    let e2 = DcbEvent {
        event_type: "TypeB".to_string(),
        data: b"2".to_vec(),
        tags: vec!["tag1".to_string(), "tag2".to_string()],
        uuid: Some(Uuid::new_v4()),
        metadata: Vec::new(),
    };
    let e3 = DcbEvent {
        event_type: "TypeC".to_string(),
        data: b"3".to_vec(),
        tags: vec![], // untagged event
        uuid: Some(Uuid::new_v4()),
        metadata: Vec::new(),
    };
    let e4 = DcbEvent {
        event_type: "TypeD".to_string(),
        data: b"4".to_vec(),
        // Duplicate tag on event: verify tags_tree handles it and read doesn't duplicate the event
        tags: vec!["tag2".to_string(), "tag3".to_string(), "tag2".to_string()],
        uuid: Some(Uuid::new_v4()),
        metadata: Vec::new(),
    };
    assert_eq!(
        4,
        event_store
            .append(
                vec![e1.clone(), e2.clone(), e3.clone(), e4.clone()],
                None,
                None,
            )
            .unwrap()
    );

    // --- 3. Empty events with failing and passing DcbAppendCondition ---
    // (Catches Bug 1: panic in `is_request_idempotent` on empty `events` slice!)
    let failing_cond = DcbAppendCondition {
        fail_if_events_match: DcbQuery {
            items: vec![DcbQueryItem {
                types: vec![],
                tags: vec!["tag1".to_string()],
            }],
        },
        after: None,
    };
    let passing_cond = DcbAppendCondition {
        fail_if_events_match: DcbQuery {
            items: vec![DcbQueryItem {
                types: vec![],
                tags: vec!["tag1".to_string()],
            }],
        },
        after: Some(2),
    };

    let err = event_store.append(vec![], Some(failing_cond.clone()), None);
    assert!(
        matches!(err, Err(DcbError::IntegrityError(_))),
        "Expected IntegrityError for empty events with failing condition, got {:?}",
        err
    );

    // Empty events + failing condition + tracking MUST NOT commit tracking!
    let err = event_store.append(
        vec![],
        Some(failing_cond.clone()),
        Some(TrackingInfo {
            source: "upstream-a".to_string(),
            position: 20,
        }),
    );
    assert!(matches!(err, Err(DcbError::IntegrityError(_))));
    assert_eq!(
        Some(10),
        event_store.get_tracking_info("upstream-a").unwrap()
    );

    // Empty events + passing condition + tracking MUST advance tracking and return Ok(0)
    let pos = event_store
        .append(
            vec![],
            Some(passing_cond.clone()),
            Some(TrackingInfo {
                source: "upstream-a".to_string(),
                position: 20,
            }),
        )
        .unwrap();
    assert_eq!(0, pos);
    assert_eq!(
        Some(20),
        event_store.get_tracking_info("upstream-a").unwrap()
    );

    // Non-empty events + passing condition + non-increasing tracking MUST fail and NOT append events!
    let err = event_store.append(
        vec![DcbEvent {
            event_type: "TypeE".to_string(),
            data: b"5".to_vec(),
            tags: vec![],
            uuid: None,
            metadata: Vec::new(),
        }],
        Some(passing_cond),
        Some(TrackingInfo {
            source: "upstream-a".to_string(),
            position: 20, // duplicate/non-increasing!
        }),
    );
    assert!(matches!(err, Err(DcbError::IntegrityError(_))));
    assert_eq!(Some(4), event_store.head().unwrap());

    // --- 4. Forward limit `head` semantics when last_event_position != db_head ---
    let q_tag1 = DcbQuery {
        items: vec![DcbQueryItem {
            types: vec![],
            tags: vec!["tag1".to_string()], // matches pos 1 and 2, while db_head is 4
        }],
    };
    let (res, head) = event_store
        .read_with_head(Some(q_tag1.clone()), None, false, Some(1))
        .unwrap();
    assert_eq!(1, res.len());
    assert_eq!(Some(1), head); // last_event_position (1), NOT db_head (4)

    let (res, head) = event_store
        .read_with_head(Some(q_tag1), None, false, Some(2))
        .unwrap();
    assert_eq!(2, res.len());
    assert_eq!(Some(2), head); // last_event_position (2), NOT db_head (4)

    let q_missing = DcbQuery {
        items: vec![DcbQueryItem {
            types: vec![],
            tags: vec!["nonexistent".to_string()],
        }],
    };
    let (res, head) = event_store
        .read_with_head(Some(q_missing.clone()), None, false, Some(5))
        .unwrap();
    assert_eq!(0, res.len());
    assert_eq!(None, head); // 0 matched with a limit -> None!

    // --- 5. Mixed tagged + untagged query, multi-type query, wildcard item, duplicate tags ---
    // Duplicate tag on e4 should return e4 once, both forwards and backwards
    let q_tag2 = DcbQuery {
        items: vec![DcbQueryItem {
            types: vec![],
            tags: vec!["tag2".to_string()],
        }],
    };
    let (res_fwd, _) = event_store
        .read_with_head(Some(q_tag2.clone()), None, false, None)
        .unwrap();
    assert_eq!(vec![2, 4], res_fwd.iter().map(|e| e.position).collect::<Vec<_>>());
    let (res_bwd, _) = event_store
        .read_with_head(Some(q_tag2), None, true, None)
        .unwrap();
    assert_eq!(vec![4, 2], res_bwd.iter().map(|e| e.position).collect::<Vec<_>>());

    // Duplicate tags in DcbQueryItem
    let q_dup_query_tags = DcbQuery {
        items: vec![DcbQueryItem {
            types: vec![],
            tags: vec!["tag1".to_string(), "tag1".to_string(), "tag2".to_string()],
        }],
    };
    let (res, _) = event_store
        .read_with_head(Some(q_dup_query_tags), None, false, None)
        .unwrap();
    assert_eq!(vec![2], res.iter().map(|e| e.position).collect::<Vec<_>>());

    // Mixed tagged item + untagged type-only item (triggers fallback scan in UmaDb)
    let q_mixed = DcbQuery {
        items: vec![
            DcbQueryItem {
                types: vec![],
                tags: vec!["tag1".to_string(), "tag2".to_string()], // matches e2 (pos 2)
            },
            DcbQueryItem {
                types: vec!["TypeC".to_string()],
                tags: vec![], // matches e3 (pos 3)
            },
        ],
    };
    let (res_fwd, _) = event_store
        .read_with_head(Some(q_mixed.clone()), None, false, None)
        .unwrap();
    assert_eq!(vec![2, 3], res_fwd.iter().map(|e| e.position).collect::<Vec<_>>());
    let (res_bwd, _) = event_store
        .read_with_head(Some(q_mixed.clone()), None, true, None)
        .unwrap();
    assert_eq!(vec![3, 2], res_bwd.iter().map(|e| e.position).collect::<Vec<_>>());

    // Mixed query in DcbAppendCondition
    let err = event_store.append(
        vec![DcbEvent {
            event_type: "TypeE".to_string(),
            data: b"5".to_vec(),
            tags: vec![],
            uuid: None,
            metadata: Vec::new(),
        }],
        Some(DcbAppendCondition {
            fail_if_events_match: q_mixed,
            after: Some(2), // pos 3 (TypeC) still conflicts!
        }),
        None,
    );
    assert!(matches!(err, Err(DcbError::IntegrityError(_))));

    // Wildcard item alongside non-matching item matches ALL events
    let q_wildcard = DcbQuery {
        items: vec![
            q_missing.items[0].clone(),
            DcbQueryItem {
                types: vec![],
                tags: vec![],
            },
        ],
    };
    let (res, _) = event_store
        .read_with_head(Some(q_wildcard), None, true, None)
        .unwrap();
    assert_eq!(vec![4, 3, 2, 1], res.iter().map(|e| e.position).collect::<Vec<_>>());
}

#[test]
fn test_direct_event_store() {
    let temp_dir = tempdir().unwrap();
    let event_store = UmaDb::new(temp_dir.path()).unwrap();
    dcb_event_store_test(&event_store);
}

// Also test gRPC by wrapping the async client with a small sync adapter used only in tests.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn test_client_server_event_store() {
    let server = TempServer::start_insecure().await;
    let http_url = server.url.clone();

    tokio::task::spawn_blocking(move || {
        // Build client with small batch_size so we can test next_batch
        let client = UmaDbClient::new(http_url)
            .connect()
            .expect("connect sync client");

        dcb_event_store_test(&client);
    }).await.unwrap();

    // Shutdown server
    server.shutdown().await;
}

#[test]
fn test_direct_event_store_edge_cases() {
    let temp_dir = tempdir().unwrap();
    let event_store = UmaDb::new(temp_dir.path()).unwrap();
    dcb_event_store_edge_cases_test(&event_store);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn test_client_server_event_store_edge_cases() {
    let server = TempServer::start_insecure().await;
    let http_url = server.url.clone();

    tokio::task::spawn_blocking(move || {
        let client = UmaDbClient::new(http_url)
            .batch_size(2) // also exercises multi-batch gRPC streaming!
            .connect()
            .expect("connect sync client");

        dcb_event_store_edge_cases_test(&client);
    })
        .await
        .unwrap();

    server.shutdown().await;
}

#[test]
fn test_tag_hash_collision() {
    // Known colliding tags (by the system's tag hashing scheme)
    let student_tag = "student-1a5c7f43-c0cb-465f-a9ad-8e452cce2b38".to_string();
    let course_tag = "course-2b99b9c4-9031-43fd-a7e5-dceda7cab3ea".to_string();

    // Use a local EventStore backed by a temporary directory
    let temp_dir = tempdir().unwrap();
    let store = UmaDb::new(temp_dir.path()).unwrap();

    // Append two events, one per colliding tag
    let ev_student = DcbEvent {
        event_type: "StudentEvent".to_string(),
        data: b"student-data".to_vec(),
        tags: vec![student_tag.clone()],
        uuid: None,
        metadata: Vec::new(),
    };
    let ev_course = DcbEvent {
        event_type: "CourseEvent".to_string(),
        data: b"course-data".to_vec(),
        tags: vec![course_tag.clone()],
        uuid: None,
        metadata: Vec::new(),
    };

    let _ = store.append(vec![ev_student.clone()], None, None).unwrap();
    let _ = store.append(vec![ev_course.clone()], None, None).unwrap();

    // Query by student tag: should return only the student event
    let (result, _head) = store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![student_tag.clone()],
                }],
            }),
            None,
            false,
            None,
        )
        .unwrap();
    assert_eq!(
        1,
        result.len(),
        "Query by student tag should return exactly 1 event"
    );
    assert_eq!(ev_student.event_type, result[0].event.event_type);
    assert_eq!(ev_student.tags, result[0].event.tags);

    // Query by course tag: should return only the course event
    let (result, _head) = store
        .read_with_head(
            Some(DcbQuery {
                items: vec![DcbQueryItem {
                    types: vec![],
                    tags: vec![course_tag.clone()],
                }],
            }),
            None,
            false,
            None,
        )
        .unwrap();
    assert_eq!(
        1,
        result.len(),
        "Query by course tag should return exactly 1 event"
    );
    assert_eq!(ev_course.event_type, result[0].event.event_type);
    assert_eq!(ev_course.tags, result[0].event.tags);

    // Query with two items (student tag OR course tag): should return both events
    let (result, _head) = store
        .read_with_head(
            Some(DcbQuery {
                items: vec![
                    DcbQueryItem {
                        types: vec![],
                        tags: vec![student_tag.clone()],
                    },
                    DcbQueryItem {
                        types: vec![],
                        tags: vec![course_tag.clone()],
                    },
                ],
            }),
            None,
            false,
            None,
        )
        .unwrap();
    assert_eq!(
        2,
        result.len(),
        "OR query across both tags should return 2 events"
    );
    let types: Vec<String> = result.into_iter().map(|e| e.event.event_type).collect();
    assert!(types.contains(&"StudentEvent".to_string()));
    assert!(types.contains(&"CourseEvent".to_string()));
}
