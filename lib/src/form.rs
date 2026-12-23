//! What comes in the body of a form: `application/x-www-form-urlencoded` or `multipart/form-data`.

use std::ops::Range;

use memchr::memmem;

pub struct Field {
    pub name: String,
    /* Only a file has it */
    pub filename: Option<String>,
    pub content_type: Option<String>,
    pub value: Value,
}

pub enum Value {
    Text(String),
    /* Where it is in the body */
    Piece(Range<usize>),
}

pub fn parse(content_type: &str, body: &[u8]) -> Vec<Field> {
    let kind = content_type.split(';').next().unwrap_or("").trim();
    if kind.eq_ignore_ascii_case("application/x-www-form-urlencoded") {
        return form_urlencoded::parse(body).map(|(name, value)| Field {
            name: name.into_owned(),
            filename: None,
            content_type: None,
            value: Value::Text(value.into_owned()),
        }).collect();
    }
    if kind.eq_ignore_ascii_case("multipart/form-data")
        && let Some(boundary) = parameter(content_type, "boundary").filter(|text| !text.is_empty())
    { return multipart(&boundary, body); }
    Vec::new()
}

/* `name="a; \"b\""` and `name=a` */
fn parameter(header: &str, wanted: &str) -> Option<String> {
    let mut rest = &header[header.find(';')? + 1..];
    loop {
        let (name, after) = rest.split_once('=')?;
        let mut value = String::new();
        let after = after.trim_start();
        if let Some(quoted) = after.strip_prefix('"') {
            let mut chars = quoted.char_indices();
            let mut end = quoted.len();
            while let Some((at, c)) = chars.next() {
                match c {
                    '"' => { end = at + 1; break; }
                    // A browser writes a quote as %22, and doesn't escape a `\`
                    '\\' if quoted[at + 1..].starts_with('"') => { chars.next(); value.push('"'); }
                    c => value.push(c),
                }
            }
            rest = &quoted[end..];
        } else {
            let end = after.find(';').unwrap_or(after.len());
            value.push_str(after[..end].trim_end());
            rest = &after[end..];
        }
        if name.trim().eq_ignore_ascii_case(wanted) { return Some(value); }
        rest = &rest[rest.find(';')? + 1..];
    }
}

fn multipart(boundary: &str, body: &[u8]) -> Vec<Field> {
    let mut fields = Vec::new();
    let first = format!("--{boundary}");
    let between = format!("\r\n--{boundary}");
    let between = memmem::Finder::new(&between);

    let Some(mut at) = (if body.starts_with(first.as_bytes()) { Some(first.len()) }
        else { between.find(body).map(|at| at + between.needle().len()) }) else { return fields };

    // After each boundary: `--` is the end, and a line break starts a part
    while body[at..].starts_with(b"\r\n") {
        // the break before an empty group of headers is also this one
        let Some(head) = memmem::find(&body[at..], b"\r\n\r\n") else { break };
        let start = at + head + 4;
        let Some(size) = between.find(&body[start..]) else { break };

        let head = String::from_utf8_lossy(&body[at..at + head]).into_owned();
        let header = |wanted: &str| head.split("\r\n")
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.trim().eq_ignore_ascii_case(wanted))
            .map(|(_, value)| value.trim().to_owned());
        if let Some(disposition) = header("content-disposition")
            && let Some(name) = parameter(&disposition, "name")
        {
            fields.push(Field {
                name,
                filename: parameter(&disposition, "filename"),
                content_type: header("content-type"),
                value: Value::Piece(start..start + size),
            });
        }
        at = start + size + between.needle().len();
    }
    fields
}

#[test]
fn forms() {
    let fields = parse("application/x-www-form-urlencoded; charset=utf-8", b"a=1+2&b=%C3%A9&c");
    let text = |field: &Field| match &field.value { Value::Text(text) => text.clone(), _ => panic!() };
    assert_eq!(fields.iter().map(text).collect::<Vec<_>>(), ["1 2", "é", ""]);

    let body = b"--x-y\r\nContent-Disposition: form-data; name=\"a\"\r\n\r\n1\r\n--x-y\r\n\
        content-disposition: form-data; filename=\"q\\\"; name=z.png\"; name=\"file\"\r\n\
        Content-Type: image/png\r\n\r\n\0\r\n--x\r\n\r\n--x-y--\r\n";
    for kind in ["multipart/form-data; boundary=x-y", "Multipart/Form-Data; a=b; boundary=\"x-y\""] {
        let fields = parse(kind, body);
        assert_eq!(fields.len(), 2);
        let piece = |i: usize| match &fields[i].value { Value::Piece(at) => &body[at.clone()], _ => panic!() };
        assert_eq!((fields[0].name.as_str(), piece(0)), ("a", &b"1"[..]));
        assert!(fields[0].filename.is_none());
        assert_eq!((fields[1].name.as_str(), piece(1)), ("file", &b"\0\r\n--x\r\n"[..]));
        assert_eq!(fields[1].filename.as_deref(), Some("q\"; name=z.png"));
        assert_eq!(fields[1].content_type.as_deref(), Some("image/png"));
    }
    // cut anywhere, it doesn't fail
    for end in 0..body.len() { parse("multipart/form-data; boundary=x-y", &body[..end]); }
    for kind in ["", ";", "multipart/form-data", "multipart/form-data; boundary=", "multipart/form-data; boundary=\"",
        "multipart/form-data; boundary=\"\\"] { assert!(parse(kind, body).is_empty()); }
}
