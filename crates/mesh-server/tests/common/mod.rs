#![allow(dead_code)]

//! Helpers shared by the integration tests that read `trace_flow` text.

/// The `(tag number, path)` of a `Files` table line `F<n> label path`.
fn table_line(line: &str) -> Option<(usize, String)> {
    let (tag, path) = line.split_once(' ')?;
    let n = tag.strip_prefix('F')?.parse::<usize>().ok()?;
    Some((n, path.to_string()))
}

/// `text` with every place `F<n>:<line>` written out as a backticked `label path:line`, from the
/// `Files` table of the same answer (`F<n> label path`). A text without a table is returned as is.
/// A tag is never read inside a backtick span (a name) nor in a table line, and one the table does
/// not know panics (the test would otherwise pass on a path it never saw). A test then asserts on
/// `Mix.java:7`, not on the tag a page happened to give the file.
pub fn plain(text: &str) -> String {
    let table: Vec<(usize, String)> = text.lines().filter_map(table_line).collect();
    if table.is_empty() {
        return text.to_string();
    }
    text.split('\n')
        .map(|line| {
            if table_line(line).is_some() {
                return line.to_string();
            }
            line.split('`')
                .enumerate()
                .map(|(i, part)| {
                    if i % 2 == 0 {
                        expand(part, &table)
                    } else {
                        part.to_string()
                    }
                })
                .collect::<Vec<_>>()
                .join("`")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn expand(part: &str, table: &[(usize, String)]) -> String {
    let chars: Vec<char> = part.chars().collect();
    let digits = |from: usize| {
        chars[from..]
            .iter()
            .take_while(|c| c.is_ascii_digit())
            .count()
    };
    let mut out = String::new();
    let mut i = 0;
    while i < chars.len() {
        let boundary =
            i == 0 || !(chars[i - 1].is_alphanumeric() || "_./\\:-".contains(chars[i - 1]));
        if chars[i] == 'F' && boundary {
            let a = digits(i + 1);
            if a > 0 && chars.get(i + 1 + a) == Some(&':') {
                let b = digits(i + 2 + a);
                if b > 0 {
                    let n: usize = chars[i + 1..i + 1 + a]
                        .iter()
                        .collect::<String>()
                        .parse()
                        .unwrap_or(0);
                    let line: String = chars[i + 2 + a..i + 2 + a + b].iter().collect();
                    let (_, path) = table
                        .iter()
                        .find(|(t, _)| *t == n)
                        .unwrap_or_else(|| panic!("file tag F{n} has no `Files` entry"));
                    out.push_str(&format!("`{path}:{line}`"));
                    i += 2 + a + b;
                    continue;
                }
            }
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}
