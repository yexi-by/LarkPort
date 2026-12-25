//! 编译期扫描 `web/dist` 并生成内嵌静态资产查找表。
//!
//! 当 `web/dist/index.html` 存在时，将构建产物全部编入 `larkport-server` 单二进制；
//! 若尚未构建前端资产，则生成空表并由运行时回退到内置引导页，保持纯 Rust 构建与测试畅通。

use std::env;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

fn main() {
    let manifest_dir =
        PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR 必须存在"));
    let web_dist = manifest_dir.join("../../web/dist");
    let index_html = web_dist.join("index.html");

    println!("cargo:rerun-if-changed={}", web_dist.display());
    println!("cargo:rerun-if-changed={}", index_html.display());

    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR 必须存在"));
    let out_file = out_dir.join("web_assets.rs");

    let mut assets = Vec::new();
    if index_html.is_file() {
        collect_files(&web_dist, &web_dist, &mut assets);
        assets.sort_by(|a, b| a.0.cmp(&b.0));
    }

    let mut code = String::new();
    code.push_str("#[derive(Debug, Clone, Copy)]\n");
    code.push_str("pub(crate) struct EmbeddedAsset {\n");
    code.push_str("    pub path: &'static str,\n");
    code.push_str("    pub content_type: &'static str,\n");
    code.push_str("    pub immutable: bool,\n");
    code.push_str("    pub bytes: &'static [u8],\n");
    code.push_str("}\n\n");
    code.push_str("pub(crate) const EMBEDDED_ASSETS: &[EmbeddedAsset] = &[\n");

    for (rel_path, abs_path) in &assets {
        let content_type = guess_content_type(rel_path);
        let immutable = rel_path.starts_with("assets/");
        let normalized_abs = abs_path.to_string_lossy().replace('\\', "/");
        code.push_str("    EmbeddedAsset {\n");
        code.push_str(&format!("        path: {rel_path:?},\n"));
        code.push_str(&format!("        content_type: {content_type:?},\n"));
        code.push_str(&format!("        immutable: {immutable},\n"));
        code.push_str(&format!(
            "        bytes: include_bytes!({normalized_abs:?}),\n"
        ));
        code.push_str("    },\n");
    }

    code.push_str("];\n");

    let mut file = fs::File::create(&out_file).expect("无法创建 web_assets.rs");
    file.write_all(code.as_bytes())
        .expect("无法写入 web_assets.rs");
}

fn collect_files(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf)>) {
    println!("cargo:rerun-if-changed={}", dir.display());
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .collect();
    paths.sort();

    for path in paths {
        if path.is_dir() {
            collect_files(root, &path, out);
        } else if path.is_file() {
            println!("cargo:rerun-if-changed={}", path.display());
            if let Ok(rel) = path.strip_prefix(root) {
                let rel_str = rel.to_string_lossy().replace('\\', "/");
                // 跳过 source map，避免把调试源码体积打进生产单二进制。
                if rel_str.ends_with(".map") {
                    continue;
                }
                let canonical = fs::canonicalize(&path).unwrap_or(path);
                out.push((rel_str, canonical));
            }
        }
    }
}

fn guess_content_type(path: &str) -> &'static str {
    let ext = path.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    match ext.as_str() {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" | "webmanifest" => "application/json; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "ico" => "image/x-icon",
        "woff2" => "font/woff2",
        "woff" => "font/woff",
        "ttf" => "font/ttf",
        "txt" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}
