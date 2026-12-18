# Changelog

## 2026-12-18

- Keep Dart primary constructor navigation on the header while retrieving and
  editing the separate `this` body. Preserve whole declarations and DartDoc
  for shared bindings while keeping initializer ownership separate.
- Skip clustered `env` options when detecting the Dart interpreter.
- Correct Dart constructor and field outlines, including Dart 3.13 primary
  constructors, and preserve sibling bindings by rejecting individual edits
  to shared Dart declarations.
- Recognize Dart shebangs by interpreter, exclude cached package manifests,
  and index named library parts and block doc comments.
