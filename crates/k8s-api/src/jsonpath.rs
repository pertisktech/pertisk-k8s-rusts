//! The kubectl JSONPath template subset: `{.a.b}`, `{.items[*].x}`, `[n]`, `[a:b]`,
//! `[?(@.k=="v")]`, `..name`, `{range …}{end}`, `{"literal"}` and plain text between braces.

use serde_json::Value;

use crate::ApiError;

#[derive(Debug, Clone, PartialEq)]
enum Step {
    Field(String),
    Recursive(String),
    Wildcard,
    Index(i64),
    Slice(Option<i64>, Option<i64>),
    Filter { path: Vec<Step>, op: Option<String>, value: Value },
}

#[derive(Debug, Clone, PartialEq)]
enum Node {
    Text(String),
    Path(Vec<Step>),
    Range(Vec<Step>, Vec<Node>),
}

/// Render `template` (with or without surrounding quotes) against `data`.
pub fn render(template: &str, data: &Value) -> Result<String, ApiError> {
    let template = strip_quotes(template);
    let nodes = parse_template(template)?;
    let mut out = String::new();
    render_nodes(&nodes, data, &mut out)?;
    Ok(out)
}

/// Values selected by a single path expression such as `{.status.phase}`.
pub fn select(expr: &str, data: &Value) -> Result<Vec<Value>, ApiError> {
    let expr = strip_quotes(expr).trim();
    let inner = expr
        .strip_prefix('{')
        .and_then(|e| e.strip_suffix('}'))
        .unwrap_or(expr);
    let steps = parse_path(inner.trim())?;
    Ok(eval(&steps, data))
}

fn strip_quotes(s: &str) -> &str {
    let s = s.trim();
    for q in ['\'', '"'] {
        if s.len() >= 2 && s.starts_with(q) && s.ends_with(q) {
            return &s[1..s.len() - 1];
        }
    }
    s
}

fn parse_template(template: &str) -> Result<Vec<Node>, ApiError> {
    let mut tokens = Vec::new();
    let mut rest = template;
    while !rest.is_empty() {
        match rest.find('{') {
            Some(0) => {
                let end = matching_brace(rest)
                    .ok_or_else(|| ApiError::message(format!("unclosed action in template {template:?}")))?;
                tokens.push((true, rest[1..end].trim().to_string()));
                rest = &rest[end + 1..];
            }
            Some(i) => {
                tokens.push((false, rest[..i].to_string()));
                rest = &rest[i..];
            }
            None => {
                tokens.push((false, rest.to_string()));
                rest = "";
            }
        }
    }
    let mut iter = tokens.into_iter();
    let nodes = parse_nodes(&mut iter, false)?;
    Ok(nodes)
}

/// Index of the `}` closing the `{` at position 0, skipping quoted strings.
fn matching_brace(s: &str) -> Option<usize> {
    let mut quote: Option<char> = None;
    let mut escaped = false;
    for (i, c) in s.char_indices().skip(1) {
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == q {
                quote = None;
            }
            continue;
        }
        match c {
            '"' | '\'' => quote = Some(c),
            '}' => return Some(i),
            _ => {}
        }
    }
    None
}

fn parse_nodes(
    tokens: &mut impl Iterator<Item = (bool, String)>,
    in_range: bool,
) -> Result<Vec<Node>, ApiError> {
    let mut nodes = Vec::new();
    while let Some((action, text)) = tokens.next() {
        if !action {
            nodes.push(Node::Text(text));
            continue;
        }
        if text == "end" {
            if in_range {
                return Ok(nodes);
            }
            return Err(ApiError::message("unexpected {end} without {range}"));
        }
        if let Some(path) = text.strip_prefix("range ") {
            let steps = parse_path(path.trim())?;
            let body = parse_nodes(tokens, true)?;
            nodes.push(Node::Range(steps, body));
            continue;
        }
        if let Some(literal) = quoted_literal(&text) {
            nodes.push(Node::Text(literal));
            continue;
        }
        nodes.push(Node::Path(parse_path(&text)?));
    }
    if in_range {
        return Err(ApiError::message("{range} without matching {end}"));
    }
    Ok(nodes)
}

fn quoted_literal(text: &str) -> Option<String> {
    let inner = text
        .strip_prefix('"')
        .and_then(|t| t.strip_suffix('"'))
        .or_else(|| text.strip_prefix('\'').and_then(|t| t.strip_suffix('\'')))?;
    let mut out = String::new();
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('t') => out.push('\t'),
            Some('r') => out.push('\r'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    Some(out)
}

fn parse_path(path: &str) -> Result<Vec<Step>, ApiError> {
    let mut steps = Vec::new();
    let path = path.strip_prefix('$').unwrap_or(path);
    let path = path.strip_prefix('@').unwrap_or(path);
    let bytes = path.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'.' if bytes.get(i + 1) == Some(&b'.') => {
                let (name, next) = read_name(path, i + 2);
                steps.push(Step::Recursive(name));
                i = next;
            }
            b'.' => {
                let (name, next) = read_name(path, i + 1);
                match name.as_str() {
                    "" => {}
                    "*" => steps.push(Step::Wildcard),
                    _ => steps.push(Step::Field(name)),
                }
                i = next;
            }
            b'[' => {
                let end = closing_bracket(path, i)
                    .ok_or_else(|| ApiError::message(format!("unterminated [ in {path:?}")))?;
                steps.push(parse_bracket(&path[i + 1..end])?);
                i = end + 1;
            }
            b' ' => i += 1,
            _ => {
                let (name, next) = read_name(path, i);
                if name.is_empty() {
                    return Err(ApiError::message(format!("unrecognized character in {path:?}")));
                }
                steps.push(Step::Field(name));
                i = next;
            }
        }
    }
    Ok(steps)
}

/// A field name up to the next unescaped `.`, `[` or space; `\.` is a literal dot (`ca\.crt`).
fn read_name(path: &str, start: usize) -> (String, usize) {
    let mut name = String::new();
    let mut chars = path[start..].char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            '\\' => match chars.next() {
                Some((_, escaped)) => name.push(escaped),
                None => name.push('\\'),
            },
            '.' | '[' | ' ' => return (name, start + i),
            _ => name.push(c),
        }
    }
    (name, path.len())
}

fn closing_bracket(path: &str, open: usize) -> Option<usize> {
    let mut depth = 0;
    let mut quote: Option<char> = None;
    for (i, c) in path.char_indices().skip(open) {
        if let Some(q) = quote {
            if c == q {
                quote = None;
            }
            continue;
        }
        match c {
            '"' | '\'' => quote = Some(c),
            '[' => depth += 1,
            ']' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
    }
    None
}

fn parse_bracket(inner: &str) -> Result<Step, ApiError> {
    let inner = inner.trim();
    if inner == "*" {
        return Ok(Step::Wildcard);
    }
    if let Some(filter) = inner.strip_prefix("?(").and_then(|f| f.strip_suffix(')')) {
        return parse_filter(filter.trim());
    }
    if let Some(name) = quoted_literal(inner) {
        return Ok(Step::Field(name));
    }
    if let Some((a, b)) = inner.split_once(':') {
        let bound = |s: &str| -> Result<Option<i64>, ApiError> {
            let s = s.trim();
            if s.is_empty() {
                return Ok(None);
            }
            s.parse().map(Some).map_err(|_| ApiError::message(format!("invalid slice bound {s:?}")))
        };
        let b = b.split(':').next().unwrap_or("");
        return Ok(Step::Slice(bound(a)?, bound(b)?));
    }
    inner
        .parse()
        .map(Step::Index)
        .map_err(|_| ApiError::message(format!("invalid array index {inner:?}")))
}

fn parse_filter(filter: &str) -> Result<Step, ApiError> {
    for op in ["==", "!=", "<=", ">=", "<", ">"] {
        if let Some((lhs, rhs)) = filter.split_once(op) {
            let rhs = rhs.trim();
            let value = quoted_literal(rhs)
                .map(Value::String)
                .or_else(|| serde_json::from_str(rhs).ok())
                .unwrap_or_else(|| Value::String(rhs.to_string()));
            return Ok(Step::Filter {
                path: parse_path(lhs.trim())?,
                op: Some(op.to_string()),
                value,
            });
        }
    }
    Ok(Step::Filter {
        path: parse_path(filter)?,
        op: None,
        value: Value::Null,
    })
}

fn eval(steps: &[Step], data: &Value) -> Vec<Value> {
    let mut current = vec![data.clone()];
    for step in steps {
        let mut next = Vec::new();
        for value in &current {
            apply_step(step, value, &mut next);
        }
        current = next;
    }
    current
}

fn apply_step(step: &Step, value: &Value, out: &mut Vec<Value>) {
    match step {
        Step::Field(name) => {
            if let Some(v) = value.get(name) {
                out.push(v.clone());
            }
        }
        Step::Recursive(name) => collect_recursive(name, value, out),
        Step::Wildcard => match value {
            Value::Array(items) => out.extend(items.iter().cloned()),
            Value::Object(map) => out.extend(map.values().cloned()),
            _ => {}
        },
        Step::Index(index) => {
            if let Some(items) = value.as_array() {
                let len = items.len() as i64;
                let idx = if *index < 0 { len + index } else { *index };
                if (0..len).contains(&idx) {
                    out.push(items[idx as usize].clone());
                }
            }
        }
        Step::Slice(start, end) => {
            if let Some(items) = value.as_array() {
                let len = items.len() as i64;
                let clamp = |v: i64| if v < 0 { (len + v).max(0) } else { v.min(len) };
                let s = clamp(start.unwrap_or(0));
                let e = clamp(end.unwrap_or(len));
                if s < e {
                    out.extend(items[s as usize..e as usize].iter().cloned());
                }
            }
        }
        Step::Filter { path, op, value: want } => {
            if let Some(items) = value.as_array() {
                for item in items {
                    let got = eval(path, item);
                    let keep = match op.as_deref() {
                        None => got.iter().any(|v| !v.is_null()),
                        Some(op) => got.first().is_some_and(|g| compare(g, op, want)),
                    };
                    if keep {
                        out.push(item.clone());
                    }
                }
            }
        }
    }
}

fn collect_recursive(name: &str, value: &Value, out: &mut Vec<Value>) {
    match value {
        Value::Object(map) => {
            if let Some(v) = map.get(name) {
                out.push(v.clone());
            }
            for v in map.values() {
                collect_recursive(name, v, out);
            }
        }
        Value::Array(items) => {
            for v in items {
                collect_recursive(name, v, out);
            }
        }
        _ => {}
    }
}

fn compare(got: &Value, op: &str, want: &Value) -> bool {
    if let (Some(a), Some(b)) = (got.as_f64(), want.as_f64().or_else(|| want.as_str()?.parse().ok())) {
        return match op {
            "==" => a == b,
            "!=" => a != b,
            "<" => a < b,
            ">" => a > b,
            "<=" => a <= b,
            ">=" => a >= b,
            _ => false,
        };
    }
    let a = scalar_text(got);
    let b = scalar_text(want);
    match op {
        "==" => a == b,
        "!=" => a != b,
        "<" => a < b,
        ">" => a > b,
        "<=" => a <= b,
        ">=" => a >= b,
        _ => false,
    }
}

/// Strings print bare; everything else prints as compact JSON, like kubectl.
pub fn scalar_text(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn render_nodes(nodes: &[Node], data: &Value, out: &mut String) -> Result<(), ApiError> {
    for node in nodes {
        match node {
            Node::Text(text) => out.push_str(text),
            Node::Path(steps) => {
                let values = eval(steps, data);
                let text: Vec<String> = values.iter().map(scalar_text).collect();
                out.push_str(&text.join(" "));
            }
            Node::Range(steps, body) => {
                for item in eval(steps, data) {
                    render_nodes(body, &item, out)?;
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn node_list() -> Value {
        json!({"kind": "List", "items": [
            {"metadata": {"name": "a"}, "status": {"conditions": [
                {"type": "MemoryPressure", "status": "False"},
                {"type": "Ready", "status": "True"}],
                "nodeInfo": {"kubeletVersion": "v1.38.1"}}},
            {"metadata": {"name": "b"}, "status": {"conditions": [
                {"type": "Ready", "status": "False"}],
                "nodeInfo": {"kubeletVersion": "v1.38.0"}}}
        ]})
    }

    #[test]
    fn fields_wildcards_and_indexes() {
        let data = node_list();
        assert_eq!(render("{.items[*].metadata.name}", &data).unwrap(), "a b");
        assert_eq!(render("'{.items[0].status.nodeInfo.kubeletVersion}'", &data).unwrap(), "v1.38.1");
        assert_eq!(render("{.items[-1].metadata.name}", &data).unwrap(), "b");
        assert_eq!(render("{.items[0:1].metadata.name}", &data).unwrap(), "a");
        assert_eq!(render("{..kubeletVersion}", &data).unwrap(), "v1.38.1 v1.38.0");
        assert_eq!(render("{.missing}", &data).unwrap(), "");
        let cm = json!({"data": {"ca.crt": "PEM", "ca": {"crt": "nested"}}});
        assert_eq!(render(r"{.data.ca\.crt}", &cm).unwrap(), "PEM");
        assert_eq!(render("{.data.ca.crt}", &cm).unwrap(), "nested");
        assert_eq!(render("{.data['ca.crt']}", &cm).unwrap(), "PEM");
    }

    #[test]
    fn filters_ranges_and_literals() {
        let data = node_list();
        let t = r#"{range .items[*]}{.metadata.name}{"\t"}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}"#;
        assert_eq!(render(t, &data).unwrap(), "a\tTrue\nb\tFalse\n");
        assert_eq!(render("name={.items[1].metadata.name}!", &data).unwrap(), "name=b!");
        let objects = render("{.items[0].status.conditions[1]}", &data).unwrap();
        let parsed: Value = serde_json::from_str(&objects).unwrap();
        assert_eq!(parsed, json!({"type": "Ready", "status": "True"}));
    }

    #[test]
    fn select_returns_raw_values() {
        let data = json!({"status": {"phase": "Running", "replicas": 3}});
        assert_eq!(select("{.status.phase}", &data).unwrap(), vec![json!("Running")]);
        assert_eq!(select(".status.replicas", &data).unwrap(), vec![json!(3)]);
    }

    #[test]
    fn rejects_unbalanced_templates() {
        assert!(render("{.a", &json!({})).is_err());
        assert!(render("{range .items[*]}{.a}", &json!({})).is_err());
    }
}
