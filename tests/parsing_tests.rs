use rusty_mirrors::live_timings::{F1Action, parse_f1_message};

#[test]
fn test_parsing_from_external_crate() {
    // This test ensures that the public API is accessible and works as expected.
    let msg = "{}";
    assert_eq!(parse_f1_message(msg), F1Action::Ignore);

    let disconnect_msg = "{\"type\": 7}";
    match parse_f1_message(disconnect_msg) {
        F1Action::Close(_) => {}
        _ => panic!("Expected Close action"),
    }
}
