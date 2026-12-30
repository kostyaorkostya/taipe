use std::env;
use std::path::PathBuf;
use std::process;

#[path = "src/generator.rs"]
mod generator;

use generator::BuildInput;

fn main() {
    let out_dir = PathBuf::from(env::var_os("OUT_DIR").expect("Cargo sets OUT_DIR"));
    let input = BuildInput::from_env(|name| env::var_os(name));
    let plan = match input.resolve() {
        Ok(plan) => plan,
        Err(err) => {
            eprintln!("taipe-web-assets: {err}");
            process::exit(1);
        }
    };
    let directives = match plan.write_to(&out_dir) {
        Ok(directives) => directives,
        Err(err) => {
            eprintln!("taipe-web-assets: {err}");
            process::exit(1);
        }
    };
    for directive in directives {
        println!("{directive}");
    }
}
