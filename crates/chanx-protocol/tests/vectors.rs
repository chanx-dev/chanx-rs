//! Golden vectors recorded from Python chanx and pyhumps.

use std::collections::BTreeMap;

use chanx_protocol::*;
use serde_json::Value;

fn load(name: &str) -> Value {
    let path = format!("{}/../../testdata/{name}", env!("CARGO_MANIFEST_DIR"));
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

#[test]
fn safe_group_names_match_python() {
    for case in load("safe_group_name.json").as_array().unwrap() {
        let parts: Vec<&str> = case["parts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p.as_str().unwrap())
            .collect();
        let namespace = case["namespace"].as_str().unwrap_or("");
        assert_eq!(
            safe_group_name(namespace, &parts).as_deref(),
            case["name"].as_str(),
            "{case}"
        );
    }
    assert_eq!(safe_group_name("", &["--", ""]), None);
}

#[test]
fn patterns_match_python() {
    for case in load("patterns.json").as_array().unwrap() {
        let pattern = Pattern::parse(case["pattern"].as_str().unwrap()).unwrap();
        let params: Vec<String> = serde_json::from_value(case["params"].clone()).unwrap();
        assert_eq!(pattern.params(), params);
        for parse in case["parse"].as_array().unwrap() {
            let want: Option<BTreeMap<String, String>> =
                serde_json::from_value(parse["params"].clone()).unwrap();
            let topic = parse["topic"].as_str().unwrap();
            assert_eq!(pattern.matches(topic), want, "{pattern} on {topic}");
            if let Some(p) = want {
                assert_eq!(pattern.format(&p).unwrap(), topic);
            }
        }
    }
}

#[test]
fn malformed_patterns_are_refused() {
    for bad in ["", "room:{a}:{a}", "room:{", "room:}x", "room:{a b}", "{}"] {
        assert!(Pattern::parse(bad).is_err(), "{bad}");
    }
    assert!(
        Pattern::parse("room:{a}")
            .unwrap()
            .format(&BTreeMap::new())
            .is_err()
    );
}

#[test]
fn humps_match_pyhumps() {
    let v = load("humps.json");
    for w in v["words"].as_array().unwrap() {
        let input = w["in"].as_str().unwrap();
        assert_eq!(
            camelize(input),
            w["camelize"].as_str().unwrap(),
            "camelize {input:?}"
        );
        assert_eq!(
            decamelize(input),
            w["decamelize"].as_str().unwrap(),
            "decamelize {input:?}"
        );
        assert_eq!(
            pascalize(input),
            w["pascalize"].as_str().unwrap(),
            "pascalize {input:?}"
        );
    }
    for n in v["nested"].as_array().unwrap() {
        assert_eq!(camelize_keys(n["in"].clone()), n["camelize"]);
        assert_eq!(decamelize_keys(n["in"].clone()), n["decamelize"]);
    }
}

#[test]
fn paths() {
    assert!(validate_path("/ws/chat/{room}").is_ok());
    for bad in ["ws", "/ws/{a}/{a}", "/ws/x{a}", "/ws/{rest...}"] {
        assert!(validate_path(bad).is_err(), "{bad}");
    }
    assert_eq!(path_params("/ws/{a}/x/{b}"), ["a", "b"]);
    assert_eq!(colon_path("/ws/{a}/x/{b}"), "/ws/:a/x/:b");
    let p = PathPattern::parse("/ws/chat/{room}").unwrap();
    assert_eq!(p.matches("/ws/chat/lobby").unwrap()["room"], "lobby");
    assert_eq!(p.matches("/ws/chat/lobby/").unwrap()["room"], "lobby");
    assert!(p.matches("/ws/chat").is_none());
    assert!(p.matches("/api/ws/chat/lobby").is_none());
    assert_eq!(p.matches_suffix("/api/ws/chat/lobby").unwrap()["room"], "lobby");
    assert!(PathPattern::parse("/").unwrap().matches("/").is_some());
}

#[test]
fn registered_trailing_slash_is_part_of_the_path() {
    let route = PathPattern::parse("/ws/chat/{room}/").unwrap();
    assert_eq!(route.matches("/ws/chat/lobby/").unwrap()["room"], "lobby");
    assert_eq!(
        route.matches_suffix("/api/ws/chat/lobby/").unwrap()["room"],
        "lobby"
    );
    assert!(route.matches("/ws/chat/lobby").is_none());
    assert!(route.matches_suffix("/api/ws/chat/lobby").is_none());
}

#[test]
fn problems() {
    let p = ProblemDetails::validation(vec![
        ValidationFailure::new("required", "/payload", "Field required").property("message"),
    ]);
    let v = serde_json::to_value(&p).unwrap();
    assert_eq!(v["detail"], "1 validation error");
    assert_eq!(ProblemDetails::parse(&v), Some(p));
    assert_eq!(
        ProblemDetails::parse(&serde_json::json!([{"type": "missing"}])),
        None
    );
    assert_eq!(json_pointer(&["a/b".into(), 2.into(), "~".into()]), "/a~1b/2/~0");
    let data = serde_json::json!({"payload": {"items": [{"x": 1}]}});
    let (path, missing) = instance_path(
        &[
            "chat".into(),
            "payload".into(),
            "items".into(),
            0.into(),
            "y".into(),
        ],
        &data,
    );
    assert_eq!(json_pointer(&path), "/payload/items/0");
    assert_eq!(missing, Some("y".into()));
}
