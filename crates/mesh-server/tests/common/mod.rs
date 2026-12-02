#![allow(dead_code)]

//! Helpers shared by the integration tests that read `trace_flow` text.

/// `text` with every place `F<n>:<line>` written out as a backticked `label path:line`, from the
/// `Files` table of the same answer (`F<n> label path`). A text without a table is returned as is.
/// A test then asserts on `Mix.java:7`, not on the tag a page happened to give the file.
pub fn plain(text: &str) -> String {
    let table: Vec<(usize, String)> = text
        .lines()
        .filter_map(|l| {
            let (tag, path) = l.split_once(' ')?;
            let n = tag.strip_prefix('F')?.parse::<usize>().ok()?;
            Some((n, path.to_string()))
        })
        .collect();
    if table.is_empty() {
        return text.to_string();
    }
    let chars: Vec<char> = text.chars().collect();
    let digits = |from: usize| {
        chars[from..]
            .iter()
            .take_while(|c| c.is_ascii_digit())
            .count()
    };
    let mut out = String::new();
    let mut i = 0;
    while i < chars.len() {
        let boundary = i == 0 || !(chars[i - 1].is_alphanumeric() || "_./-".contains(chars[i - 1]));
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
                    if let Some((_, path)) = table.iter().find(|(t, _)| *t == n) {
                        out.push_str(&format!("`{path}:{line}`"));
                        i += 2 + a + b;
                        continue;
                    }
                }
            }
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}
