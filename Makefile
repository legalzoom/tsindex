.PHONY: audit fmt clippy test version-check check

audit:
	cargo audit

fmt:
	cargo fmt --check

clippy:
	cargo clippy --locked --all-targets --all-features -- -D warnings

test:
	cargo test --locked

version-check:
	python3 -m unittest discover -s tools -p 'test_*.py'
	python3 tools/version.py check --sync-only

check: version-check fmt clippy test
