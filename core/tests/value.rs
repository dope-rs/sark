//! whatever is done to a document, it says what a plain tree says to which the same was done

pub mod common;

use sark::json;

/// a value as a tree; a leaf has its letters
#[derive(Clone, Debug, PartialEq)]
enum Node {
    Leaf(String),
    List(Vec<Node>),
    Object(Vec<(String, Node)>),
}

/// a path leads nowhere
#[derive(Debug)]
struct Lost;

const NAMES: [&str; 12] = [
    "a",
    "b",
    "c",
    "",
    "a/b",
    "~",
    "~1",
    "\"\\",
    "\u{fc}\u{1f680}",
    "x\ny",
    "0",
    "1",
];

fn read(text: &str) -> json::Document {
    use sark::json::Reader;
    Reader::parse(text.as_bytes()).expect("document")
}

fn quoted(text: &str) -> String {
    use sark::json::Writer;
    Writer::text(text).expect("text")
}

/// why a document was not changed
fn cause(done: Result<(), json::Misfit>) -> String {
    done.err()
        .map_or_else(String::new, |error| error.to_string())
}

/// a place in a list
fn place(name: &str) -> Option<usize> {
    let at = name.parse::<usize>().ok()?;
    (at.to_string() == name).then_some(at)
}

impl Node {
    fn write(&self) -> String {
        match self {
            Self::Leaf(letters) => letters.clone(),
            Self::List(items) => {
                let items = items.iter().map(Self::write).collect::<Vec<_>>();
                format!("[{}]", items.join(","))
            }
            Self::Object(fields) => {
                let fields = fields.iter().map(|(name, value)| {
                    let name = quoted(name);
                    format!("{name}:{}", value.write())
                });
                format!("{{{}}}", fields.collect::<Vec<_>>().join(","))
            }
        }
    }

    fn get(&self, path: &[String]) -> Option<&Self> {
        let Some((name, rest)) = path.split_first() else {
            return Some(self);
        };
        let next = match self {
            Self::Leaf(_) => None,
            Self::List(items) => items.get(place(name)?),
            Self::Object(fields) => {
                let field = fields.iter().rfind(|(known, _)| known == name);
                field.map(|(_, value)| value)
            }
        };
        next?.get(rest)
    }

    /// the value that holds the last step, with one member of each name on the way
    fn reach(&mut self, path: &[String]) -> Option<&mut Self> {
        let Some((name, rest)) = path.split_first() else {
            return Some(self);
        };
        let next = match self {
            Self::Leaf(_) => None,
            Self::List(items) => items.get_mut(place(name)?),
            Self::Object(fields) => {
                single(fields, name);
                let field = fields.iter_mut().find(|(known, _)| known == name);
                field.map(|(_, value)| value)
            }
        };
        next?.reach(rest)
    }

    fn set(&mut self, path: &[String], value: Self) -> Result<(), Lost> {
        let Some((last, front)) = path.split_last() else {
            *self = value;
            return Ok(());
        };
        match self.get(front).ok_or(Lost)? {
            Self::Leaf(_) => return Err(Lost),
            Self::List(items) => {
                if last != "-" && place(last).is_none_or(|at| at >= items.len()) {
                    return Err(Lost);
                }
            }
            Self::Object(_) => {}
        }
        match self.reach(front).ok_or(Lost)? {
            Self::Leaf(_) => return Err(Lost),
            Self::List(items) => match place(last) {
                Some(at) => items[at] = value,
                None => items.push(value),
            },
            Self::Object(fields) => {
                single(fields, last);
                match fields.iter_mut().find(|(name, _)| name == last) {
                    Some((_, known)) => *known = value,
                    None => fields.push((last.clone(), value)),
                }
            }
        }
        Ok(())
    }

    fn remove(&mut self, path: &[String]) -> Result<(), Lost> {
        self.get(path).ok_or(Lost)?;
        let (last, front) = path.split_last().ok_or(Lost)?;
        match self.reach(front).ok_or(Lost)? {
            Self::Leaf(_) => return Err(Lost),
            Self::List(items) => {
                items.remove(place(last).ok_or(Lost)?);
            }
            Self::Object(fields) => fields.retain(|(name, _)| name != last),
        }
        Ok(())
    }

    /// each of its lists
    fn lists(&mut self, to: &mut impl FnMut(&mut Vec<Self>)) {
        match self {
            Self::Leaf(_) => {}
            Self::List(items) => {
                for item in &mut *items {
                    item.lists(to);
                }
                to(items);
            }
            Self::Object(fields) => {
                for (_, value) in fields {
                    value.lists(to);
                }
            }
        }
    }
}

fn single(fields: &mut Vec<(String, Node)>, name: &str) {
    let last = fields.iter().rposition(|(known, _)| known == name);
    let mut at = 0;
    fields.retain(|(known, _)| {
        at += 1;
        known != name || Some(at - 1) == last
    });
}

struct Game {
    dice: dope_test::Dice,
}

impl Game {
    fn leaf(&mut self) -> Node {
        let leaf = match self.dice.roll(8) {
            0 => "null".into(),
            1 => "true".into(),
            2 => "false".into(),
            3 => self
                .dice
                .pick(&["0", "-0.0", "1e5", "12", "3.25", "-7"])
                .into(),
            4 => quoted(&"long ".repeat(self.dice.roll(12))),
            5 => quoted("quote \" and \\ and \u{1} \u{fc}"),
            _ => self.dice.roll(1000).to_string(),
        };
        Node::Leaf(leaf)
    }

    fn node(&mut self, depth: usize) -> Node {
        let count = self.dice.roll(5);
        match self.dice.roll(if depth == 0 { 1 } else { 4 }) {
            2 => Node::List((0..count).map(|_| self.node(depth - 1)).collect()),
            3 => {
                let fields = (0..count).map(|_| {
                    let name = self.dice.pick(&NAMES).to_owned();
                    (name, self.node(depth - 1))
                });
                Node::Object(fields.collect())
            }
            _ => self.leaf(),
        }
    }

    /// steps that lead somewhere most of the time
    fn path(&mut self, mut node: &Node) -> Vec<String> {
        let mut path = Vec::new();
        while self.dice.roll(6) != 0 {
            let name = match node {
                Node::List(items) if !items.is_empty() && self.dice.roll(6) != 0 => {
                    self.dice.roll(items.len()).to_string()
                }
                Node::List(_) => self.dice.pick(&["-", "00", "9", "a", "-"]).to_owned(),
                Node::Object(fields) if !fields.is_empty() && self.dice.roll(5) != 0 => {
                    fields[self.dice.roll(fields.len())].0.clone()
                }
                Node::Object(_) => self.dice.pick(&NAMES).to_owned(),
                Node::Leaf(_) if self.dice.roll(4) == 0 => "a".to_owned(),
                Node::Leaf(_) => break,
            };
            path.push(name);
            use std::slice::from_ref;
            let step = path.last().map(from_ref);
            let Some(next) = step.and_then(|step| node.get(step)) else {
                break;
            };
            node = next;
        }
        path
    }
}

fn spelled(path: &[String]) -> String {
    let steps = path
        .iter()
        .map(|name| format!("/{}", name.replace('~', "~0").replace('/', "~1")));
    steps.collect()
}

/// what a walk over all of it finds
fn walked(value: json::Value<'_>) -> Node {
    match value {
        json::Value::Null => Node::Leaf("null".into()),
        json::Value::Bool(value) => Node::Leaf(value.to_string()),
        json::Value::Number(number) => Node::Leaf(number.as_str().into()),
        json::Value::Text(text) => Node::Leaf(quoted(text)),
        json::Value::Array(items) => {
            let len = items.len();
            let list = items.map(walked).collect::<Vec<_>>();
            assert_eq!(list.len(), len);
            Node::List(list)
        }
        json::Value::Object(fields) => {
            let len = fields.len();
            let list = fields.map(|(name, value)| (name.to_owned(), walked(value)));
            let list = list.collect::<Vec<_>>();
            assert_eq!(list.len(), len);
            Node::Object(list)
        }
    }
}

fn check(doc: &json::Document, tree: &Node, what: &str) {
    use sark::Encode as _;
    let text = tree.write();
    assert_eq!(common::Text::write(doc), text, "{what}");
    assert!(
        doc.least() <= text.len(),
        "{what}: {} of {}",
        doc.least(),
        text.len()
    );
    let whole = doc.get("").expect("all of it");
    assert_eq!(common::Text::write(&whole), text, "{what}");
    assert_eq!(walked(whole), *tree, "{what}");
}

#[test]
fn random() {
    for seed in 1..=200 {
        let dice = dope_test::Dice(seed);
        let mut game = Game { dice };
        let mut tree = game.node(5);
        let mut doc = read(&tree.write());
        check(&doc, &tree, "read");
        for step in 0..60 {
            let path = game.path(&tree);
            let line = spelled(&path);
            let what = format!("seed {seed}, step {step}, {line:?}");
            match game.dice.roll(8) {
                0 | 1 => {
                    let found = doc.get(&line);
                    let known = tree.get(&path);
                    assert_eq!(found.is_some(), known.is_some(), "get {what}");
                    if let (Some(found), Some(known)) = (found, known) {
                        assert_eq!(common::Text::write(&found), known.write(), "get {what}");
                        let part = json::Document::from(found);
                        check(&part, known, &what);
                    }
                }
                2 | 3 => {
                    let value = game.node(2);
                    let done = doc.set(&line, read(&value.write()));
                    assert_eq!(done.is_ok(), tree.set(&path, value).is_ok(), "set {what}");
                }
                4 => {
                    let done = doc.remove(&line);
                    assert_eq!(done.is_ok(), tree.remove(&path).is_ok(), "remove {what}");
                }
                5 | 6 => {
                    let found = doc.array(&line);
                    let is_list = matches!(tree.get(&path), Some(Node::List(_)));
                    assert_eq!(found.is_some(), is_list, "array {what}");
                    if let Some(array) = found
                        && let Some(Node::List(items)) = tree.reach(&path)
                    {
                        turn(&mut game.dice, array, items);
                    }
                }
                _ => {
                    let count = game.dice.roll(7);
                    for mut array in doc.arrays() {
                        array.reverse();
                        array.rotate_right(count);
                    }
                    tree.lists(&mut |items| {
                        items.reverse();
                        let len = items.len().max(1);
                        items.rotate_right(count % len);
                    });
                }
            }
            println!("{what}\n  {}", tree.write());
            check(&doc, &tree, &what);
        }
    }
}

fn turn(dice: &mut dope_test::Dice, mut array: json::Array<'_>, items: &mut Vec<Node>) {
    for _ in 0..=dice.roll(4) {
        assert_eq!(
            (array.len(), array.is_empty()),
            (items.len(), items.is_empty())
        );
        let count = dice.roll(9);
        let round = count % items.len().max(1);
        match dice.roll(5) {
            0 => {
                array.reverse();
                items.reverse();
            }
            1 => {
                array.rotate_left(count);
                items.rotate_left(round);
            }
            2 => {
                array.rotate_right(count);
                items.rotate_right(round);
            }
            3 => {
                let other = dice.roll(9);
                let is_there = count.max(other) < items.len();
                assert_eq!(array.swap(count, other).is_ok(), is_there);
                if is_there {
                    items.swap(count, other);
                }
            }
            _ => {
                array.truncate(count);
                items.truncate(count);
            }
        }
    }
}

#[test]
fn paths() {
    let doc = read(r#"{"a":[7,{"b":null}],"":1,"/":2,"~":3,"~1":4,"-":5,"01":6}"#);
    for (path, want) in [
        ("", None),
        ("/a/0", Some("7")),
        ("/a/1/b", Some("null")),
        ("/", Some("1")),
        ("/~1", Some("2")),
        ("/~0", Some("3")),
        ("/~01", Some("4")),
        ("/-", Some("5")),
        ("/01", Some("6")),
    ] {
        let value = doc.get(path).expect(path);
        let text = common::Text::write(&value);
        assert_eq!(
            text,
            want.map_or_else(|| common::Text::write(&doc), str::to_owned)
        );
    }
    for path in [
        "a",
        "/b",
        "/A",
        "//",
        "/a/",
        "/a/2",
        "/a/-",
        "/a/00",
        "/a/01",
        "/a/+1",
        "/a/-1",
        "/a/1 ",
        "/a/1/b/c",
        "/a/18446744073709551615",
        "/a/18446744073709551616",
        "/a/99999999999999999999999999",
        "/~",
        "/~2",
        "/a~",
        "/a/~01",
        "/a/0/",
        "/0",
        "/\u{661}",
    ] {
        assert!(doc.get(path).is_none(), "{path}");
    }
}

#[test]
fn errors() {
    let text = r#"{"a":[1,{"b":"x"}],"n":7}"#;
    for (path, set, remove) in [
        ("a", r#""a" is not a path: it has to begin with /"#, None),
        (
            "a/b",
            r#""a/b" is not a path: it has to begin with /"#,
            None,
        ),
        (
            "/~",
            r#""/~" is not a path: write ~0 for ~ and ~1 for /"#,
            None,
        ),
        (
            "/a~2/b",
            r#""/a~2" is not a path: write ~0 for ~ and ~1 for /"#,
            None,
        ),
        ("/x/y", r#"there is nothing at "/x""#, None),
        ("/x", "", Some(r#"there is nothing at "/x""#)),
        ("/a/-", "", Some(r#"there is nothing at "/a/-""#)),
        ("/a/-/b", r#"there is nothing at "/a/-""#, None),
        ("/n/y", r#""/n" is neither an object nor a list"#, None),
        (
            "/a/1/b/c/d",
            r#""/a/1/b" is neither an object nor a list"#,
            None,
        ),
        ("/a/x", r#""/a/x" is not a place in a list"#, None),
        ("/a/01", r#""/a/01" is not a place in a list"#, None),
        ("/a/", r#""/a/" is not a place in a list"#, None),
        (
            "/a/99999999999999999999",
            r#""/a/99999999999999999999" is not a place in a list"#,
            None,
        ),
        ("/a/2", r#""/a/2" is behind the end of a list of 2"#, None),
        ("/a/7/b", r#""/a/7" is behind the end of a list of 2"#, None),
        ("", "", Some("a document cannot be without a value")),
        ("/\u{1}\n", "", Some(r#"there is nothing at "/\u{1}\n""#)),
    ] {
        let mut doc = read(text);
        assert_eq!(cause(doc.set(path, 1)), set, "{path}");
        assert!(
            set.is_empty() || common::Text::write(&doc) == text,
            "{path}"
        );
        let mut doc = read(text);
        assert_eq!(cause(doc.remove(path)), remove.unwrap_or(set), "{path}");
        assert_eq!(common::Text::write(&doc), text, "{path}");
    }
}

/// a place that is not there is said by its own path
#[test]
fn places() {
    let mut doc = read("[1,2,3]");
    let mut array = doc.array("").expect("list");
    assert_eq!(
        cause(array.swap(3, 0)),
        r#""/3" is behind the end of a list of 3"#
    );
    array.swap(2, 0).expect("both are there");
    drop(array);
    assert_eq!(common::Text::write(&doc), "[3,2,1]");
}

/// a value that is refused or is no JSON
#[test]
fn values() {
    use crate::common::Odd;
    let mut doc = read(r#"{"a":1}"#);
    let odd = cause(doc.set("/a", Odd::Letters));
    assert!(
        odd.starts_with(r#"the value for "/a" is not JSON: "#),
        "{odd}"
    );
    assert_eq!(
        cause(doc.set("/a", Odd::Error)),
        r#"the value for "/a" is not JSON: invalid digit found in string"#
    );
    assert_eq!(common::Text::write(&doc), r#"{"a":1}"#);
}

/// whoever reads the document behind a change finds one member of each name on its path
#[test]
fn twins() {
    let text =
        r#"{"a":{"k":1,"k":2},"b":0,"a":{"k":3,"x":4,"k":5},"\u0061":{"k":6,"y":7,"k":8,"k":9}}"#;
    let doc = read(text);
    assert_eq!(common::Text::write(&doc.get("/a/k").expect("k")), "9");
    for (path, set, remove) in [
        (
            "/a/k",
            r#"{"b":0,"a":{"y":7,"k":0}}"#,
            r#"{"b":0,"a":{"y":7}}"#,
        ),
        ("/a", r#"{"b":0,"a":0}"#, r#"{"b":0}"#),
        (
            "/a/y",
            r#"{"b":0,"a":{"k":6,"y":0,"k":8,"k":9}}"#,
            r#"{"b":0,"a":{"k":6,"k":8,"k":9}}"#,
        ),
    ] {
        let mut doc = read(text);
        doc.set(path, 0).expect(path);
        assert_eq!(common::Text::write(&doc), set, "{path}");
        let mut doc = read(text);
        doc.remove(path).expect(path);
        assert_eq!(common::Text::write(&doc), remove, "{path}");
    }
    let mut doc = read(text);
    doc.set("/b", 1).expect("b");
    assert_eq!(
        common::Text::write(&doc),
        text.replace(r#""b":0"#, r#""b":1"#).replace("\\u0061", "a")
    );
    let mut doc = read(text);
    assert!(doc.set("/a/k/z", 1).is_err(), "a number holds nothing");
    assert_eq!(common::Text::write(&doc), text.replace("\\u0061", "a"));
}

/// a hundred thousand members of one name cost one walk, not one each
#[test]
fn crowd() {
    let text = format!("{{{}}}", vec![r#""k":[1,{}]"#; 100_000].join(","));
    let mut doc = read(&text);
    doc.set("/k/1/a", 2).expect("set");
    assert_eq!(common::Text::write(&doc), r#"{"k":[1,{"a":2}]}"#);
    let mut doc = read(&text);
    doc.remove("/k").expect("remove");
    assert_eq!(common::Text::write(&doc), "{}");
    let mut doc = read(&text);
    doc.array("/k").expect("list").reverse();
    assert_eq!(common::Text::write(&doc), r#"{"k":[{},1]}"#);
}

/// nothing is written that could not be read again
#[test]
fn depth() {
    let nested = |count: usize| format!("{}{}", "[".repeat(count), "]".repeat(count));
    for (outer, inner, is_right) in [
        (1, 127, true),
        (1, 128, false),
        (100, 28, true),
        (100, 29, false),
    ] {
        let text = nested(outer);
        let mut doc = read(&text);
        let path = format!("{}/-", "/0".repeat(outer - 1));
        let done = doc.set(&path, read(&nested(inner)));
        assert_eq!(done.is_ok(), is_right, "{outer} {inner}");
        let want = if is_right {
            nested(outer + inner)
        } else {
            text
        };
        assert_eq!(common::Text::write(&doc), want);
        read(&want);
    }
    let mut doc = read("{}");
    assert_eq!(
        cause(doc.set("/a", read(&nested(128)))),
        r#"the value for "/a" is nested too deep"#
    );
    doc.set("", read(&nested(128))).expect("all of it");
}

/// a text has fewer than 2^24 letters in it
#[test]
fn long() {
    let long = "x".repeat(1 << 24);
    let mut doc = read("{}");
    assert_eq!(
        cause(doc.set("/a", long.as_str())),
        r#"the value for "/a" is too long"#
    );
    assert!(doc.set(&format!("/{long}"), 1).is_err());
    assert_eq!(common::Text::write(&doc), "{}");
    let most = &long[..(1 << 24) - 4];
    doc.set("/a", most).expect("the longest");
    assert!(matches!(doc.get("/a"), Some(json::Value::Text(text)) if text == most));
}

/// no path and no number ends the program
#[test]
fn wild() {
    let text = r#"{"a":[1,[],{},[[2],"x"]],"":{"":[]},"a":[[3,4],5],"~":{"/":null}}"#;
    let parts = [
        "/",
        "~",
        "0",
        "1",
        "2",
        "-",
        "a",
        "~0",
        "~1",
        "/a",
        "/0",
        "\u{fc}",
        "\"",
        " ",
        "18446744073709551615",
    ];
    let mut dice = dope_test::Dice(7);
    for _ in 0..4_000 {
        let count = dice.roll(7);
        let path = (0..count).map(|_| dice.pick(&parts)).collect::<String>();
        let mut doc = read(text);
        for _ in 0..3 {
            match dice.roll(4) {
                0 => {
                    doc.set(&path, count).unwrap_or_default();
                }
                1 => {
                    doc.remove(&path).unwrap_or_default();
                }
                2 => {
                    if let Some(mut array) = doc.array(&path) {
                        let far = dice.pick(&[0, 1, 2, usize::MAX - 1, usize::MAX]);
                        array.rotate_left(far);
                        array.swap(far, 0).unwrap_or_default();
                        array.reverse();
                        array.rotate_right(far);
                        array.swap(1, far).unwrap_or_default();
                        array.truncate(far);
                    }
                }
                _ => doc
                    .arrays()
                    .for_each(|mut array| array.rotate_left(usize::MAX)),
            }
            let text = common::Text::write(&doc);
            assert_eq!(common::Text::write(&read(&text)), text, "{path}");
        }
    }
}

/// a change of a list that was cut off, and one behind it
#[test]
fn cuts() {
    let mut doc = read(r#"{"a":[[1,2],[3,[4]],5],"b":[6,7,8]}"#);
    doc.array("/a").expect("a").truncate(2);
    assert!(doc.get("/a/2").is_none());
    assert_eq!(
        common::Text::write(&doc),
        r#"{"a":[[1,2],[3,[4]]],"b":[6,7,8]}"#
    );
    doc.array("/a/1").expect("inner").truncate(0);
    assert_eq!(common::Text::write(&doc), r#"{"a":[[1,2],[]],"b":[6,7,8]}"#);
    doc.array("/b").expect("b").truncate(1);
    let mut sizes = doc.arrays().map(|array| array.len()).collect::<Vec<_>>();
    sizes.sort_unstable();
    assert_eq!(sizes, [0, 1, 2, 2]);
    doc.set("/a/1/-", 9).expect("behind nothing");
    doc.remove("/b/0").expect("the only one");
    assert_eq!(common::Text::write(&doc), r#"{"a":[[1,2],[9]],"b":[]}"#);
}

/// brackets alone, and not a letter to read behind them
#[test]
fn bare() {
    let doc = read("[[[],{}],[[[]]]]");
    let mut part = json::Document::from(doc.get("").expect("all of it"));
    for mut array in part.arrays() {
        array.reverse();
    }
    assert_eq!(common::Text::write(&part), "[[[[]]],[{},[]]]");
}

/// a page may give a part of what it holds
#[test]
fn answer() {
    let doc = read(r#"{"news":[{"id":1},"x"],"k":"\n"}"#);
    for (path, want) in [
        ("/news", r#"[{"id":1},"x"]"#),
        ("/k", r#""\n""#),
        ("/news/0", r#"{"id":1}"#),
    ] {
        use crate::common::desk::Desk;
        use sark::reply::Offer;
        let text = Desk::new(4096).send(Offer::default(), doc.get(path).expect(path));
        let front = format!("200|application/json||{}|", want.len());
        assert_eq!(
            String::from_utf8(text).expect("text"),
            format!("{front}|{want}")
        );
    }
}
