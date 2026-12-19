use std::{env, fs, path::Path};

fn main() {
	let lock = Path::new(&env::var("CARGO_MANIFEST_DIR").unwrap()).join("Cargo.lock");
	println!("cargo:rerun-if-changed={}", lock.display());
	let lock = fs::read_to_string(&lock).expect("read Cargo.lock");
	let version = lock
		.split("[[package]]")
		.find(|package| package.contains("\nname = \"rivetkit-core\"\n"))
		.and_then(|package| {
			package
				.lines()
				.find_map(|line| line.strip_prefix("version = \"")?.strip_suffix('"'))
		})
		.expect("Cargo.lock locks rivetkit-core");
	println!("cargo:rustc-env=RIVETKIT_CORE_VERSION={version}");
}
