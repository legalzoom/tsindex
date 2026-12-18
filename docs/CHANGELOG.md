# Changelog

## 2026-12-18

- Correct Dart constructor and field outlines, including Dart 3.13 primary
  constructors, and preserve sibling bindings by rejecting individual edits
  to shared Dart declarations.
- Recognize Dart shebangs by interpreter, exclude cached package manifests,
  and index named library parts and block doc comments.
