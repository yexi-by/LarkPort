use clap::Parser;

#[derive(Debug, Parser)]
#[command(name = "larkport", version = larkport_types::VERSION, about = "LarkPort bidirectional Feishu / Lark IM port")]
struct Cli {}

fn main() {
    let _cli = Cli::parse();
}
