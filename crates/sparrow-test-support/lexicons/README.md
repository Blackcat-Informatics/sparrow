# Bundled PurRDF text lexicons

`artifacts/` holds the native text analyzer artifacts of the PurRDF revision named in
`registry/compatibility.toml`, copied byte for byte from `crates/text/lexicons/artifacts` at that
revision. `BLAKE3SUMS` lists each file's BLAKE3 digest. `build.rs` checks every listed file against
its digest and exports `artifacts/` as `SPARROW_TEXT_LEXICON_DIR`.

A test daemon needs these artifacts: its configuration requires `text_lexicon_dir`, and it builds
the text analyzer from that directory when the configuration loads. The store records the
analyzer's fingerprint when it opens and refuses an analyzer whose fingerprint has changed.

To advance the pinned PurRDF revision:

1. Update `registry/compatibility.toml` and `Cargo.lock` to the new release.
2. Run `tools/vendor-text-lexicons.sh ROOT`, where `ROOT` is the canonical checkout root with the
   sibling PurRDF repository. It replaces this directory and its manifest.
3. Commit the bundle with the pin change. A store opened with the new analyzer needs the
   explicit index migration that the fingerprint check requires.
