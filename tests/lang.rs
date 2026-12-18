//! Regression tests for language extraction: C++ nested qualifiers, Java
//! type references, `.C`/`.H` detection, Ruby symbol literals, and the
//! declaration-filter exemption for properties/constants.

use std::fs;
use std::path::Path;

use anyhow::Result;
use tempfile::{TempDir, tempdir};

use tsindex::config::{TsIndexConfig, db_path};
use tsindex::index::{FindReferencesArgs, GetSymbolArgs, Runtime};

fn fixture(languages: &[&str], files: &[(&str, &str)]) -> Result<(TempDir, Runtime)> {
    let dir = tempdir()?;
    for (name, body) in files {
        let path = dir.path().join(name);
        fs::create_dir_all(path.parent().unwrap())?;
        fs::write(path, body)?;
    }
    let root: &Path = dir.path();
    let config = TsIndexConfig::default();
    config.write(root)?;
    let runtime = Runtime::new(
        root.to_path_buf(),
        db_path(root),
        config,
        languages.iter().map(|l| l.to_string()).collect(),
    );
    runtime.build(false, None)?;
    Ok((dir, runtime))
}

fn symbol_args(name: &str) -> GetSymbolArgs {
    GetSymbolArgs {
        name: Some(name.to_string()),
        names: None,
        repo: None,
        kind: None,
        file_glob: None,
        include_body: false,
        context_lines: 0,
        max_body_lines: None,
        limit: None,
        offset: None,
    }
}

fn refs_args(name: &str, include_declarations: bool) -> FindReferencesArgs {
    FindReferencesArgs {
        name: Some(name.to_string()),
        names: None,
        repo: None,
        scope: None,
        exclude_tests: false,
        include_declarations,
        group_by_file: false,
        snippet_lines: 1,
        limit: None,
        offset: None,
        counts_only: false,
    }
}

#[test]
fn cpp_out_of_class_method_on_namespaced_class_is_named_by_innermost_identifier() -> Result<()> {
    let (_dir, runtime) = fixture(
        &["cpp"],
        &[(
            "a.cpp",
            "namespace A { class B { public: void m(); ~B(); }; }\nvoid A::B::m() {}\nA::B::~B() {}\nvoid Shape::draw() {}\n",
        )],
    )?;
    let m = runtime.get_symbol(symbol_args("m"))?;
    let kinds: Vec<&str> = m.matches.iter().map(|s| s.kind.as_str()).collect();
    assert!(
        kinds.contains(&"method") && m.matches.iter().any(|s| s.range.start.0 == 1),
        "expected the out-of-class definition of m on 0-based row 1: {:?}",
        m.matches
            .iter()
            .map(|s| (s.kind.as_str(), s.range.start.0, s.qualified.clone()))
            .collect::<Vec<_>>()
    );
    let none = runtime.get_symbol(symbol_args("B::m"))?;
    assert_eq!(none.total, 0, "qualifier must not leak into the name");
    let dtor = runtime.get_symbol(symbol_args("~B"))?;
    assert!(dtor.matches.iter().any(|s| s.range.start.0 == 2));
    let draw = runtime.get_symbol(symbol_args("draw"))?;
    assert_eq!(draw.total, 1, "single-level qualifier still works");
    Ok(())
}

#[test]
fn java_type_positions_are_references() -> Result<()> {
    let (_dir, runtime) = fixture(
        &["java"],
        &[(
            "Rec.java",
            "class Rec { Rec() {} void m() { Rec r = new Rec(); } }\n",
        )],
    )?;
    let uses = runtime.find_references(refs_args("Rec", false))?;
    assert_eq!(uses.total, 2, "type position and `new Rec()` are uses");
    let all = runtime.find_references(refs_args("Rec", true))?;
    assert!(
        all.total > uses.total,
        "declaration rows come back when asked"
    );
    Ok(())
}

#[test]
fn uppercase_c_and_h_extensions_index_as_cpp() -> Result<()> {
    let (_dir, runtime) = fixture(
        &["c", "cpp"],
        &[
            (
                "legacy.C",
                "template <typename T> class Box { public: T v; };\nclass Legacy {};\n",
            ),
            ("legacy.H", "class Header {};\n"),
            ("plain.c", "int add(int a, int b) { return a + b; }\n"),
        ],
    )?;
    for (name, file) in [
        ("Box", "legacy.C"),
        ("Legacy", "legacy.C"),
        ("Header", "legacy.H"),
    ] {
        let found = runtime.get_symbol(symbol_args(name))?;
        assert_eq!(found.total, 1, "{name} in {file}");
        assert_eq!(
            found.matches[0].language, "cpp",
            "{file} must use the C++ grammar"
        );
    }
    let add = runtime.get_symbol(symbol_args("add"))?;
    assert_eq!(add.matches[0].language, "c");
    Ok(())
}

#[test]
fn ruby_symbol_literals_do_not_produce_colon_prefixed_refs() -> Result<()> {
    let (_dir, runtime) = fixture(
        &["ruby"],
        &[(
            "a.rb",
            "class Cart\n  attr_reader :items\n  def total\n    items.sum\n  end\nend\n",
        )],
    )?;
    let colon = runtime.find_references(refs_args(":items", true))?;
    assert_eq!(colon.total, 0, "no inert `:items` rows");
    let plain = runtime.find_references(refs_args("items", true))?;
    assert!(plain.total >= 1, "the `items.sum` use is still a reference");
    Ok(())
}

#[test]
fn property_and_constant_declarations_are_reported_like_variables() -> Result<()> {
    let (_dir, runtime) = fixture(
        &["php"],
        &[(
            "money.php",
            "<?php\nclass Money {\n  const DEFAULT_CURRENCY = 'USD';\n  public string $currency;\n}\n",
        )],
    )?;
    for name in ["currency", "DEFAULT_CURRENCY"] {
        let refs = runtime.find_references(refs_args(name, false))?;
        assert!(
            refs.total >= 1,
            "{name}: value bindings keep their defining occurrence with include_declarations=false"
        );
    }
    Ok(())
}

#[test]
fn sql_detects_extensions_and_indexes_declarations() -> Result<()> {
    let source = r#"CREATE DATABASE shop WITH OWNER = db_owner;
CREATE SCHEMA app AUTHORIZATION db_owner;
-- Registered users.
CREATE TABLE IF NOT EXISTS app.users (
    id INTEGER PRIMARY KEY,
    account_id INTEGER REFERENCES app.accounts(id)
);
CREATE VIEW app.user_ids AS SELECT id FROM app.users;
CREATE MATERIALIZED VIEW app.cached_ids AS SELECT id FROM app.users;
CREATE UNIQUE INDEX user_id_idx ON app.users(id);
CREATE FUNCTION app.first_user() RETURNS app.users LANGUAGE SQL AS 'SELECT * FROM app.users LIMIT 1';
CREATE SEQUENCE IF NOT EXISTS app.user_seq OWNED BY app.users.id;
CREATE TYPE app.status AS ENUM ('active', 'inactive');
CREATE TRIGGER user_changed AFTER INSERT ON app.users FOR EACH ROW EXECUTE FUNCTION app.notify_user();
"#;
    let (dir, runtime) = fixture(&[], &[("schema.SQL", source)])?;
    let detected = tsindex::detect::detect_languages(dir.path())?;
    assert!(detected.iter().any(|language| language.language == "sql"));
    for file in ["schema.sql", "schema.SQL", "schema.Sql"] {
        assert_eq!(
            tsindex::lang::detect_language_from_file(dir.path(), &dir.path().join(file))?,
            Some("sql")
        );
    }
    for (name, kind) in [
        ("shop", "database"),
        ("app", "schema"),
        ("users", "table"),
        ("id", "column"),
        ("account_id", "column"),
        ("user_ids", "view"),
        ("cached_ids", "view"),
        ("user_id_idx", "index"),
        ("first_user", "function"),
        ("user_seq", "sequence"),
        ("status", "type"),
        ("user_changed", "trigger"),
    ] {
        let found = runtime.get_symbol(symbol_args(name))?;
        assert_eq!(found.total, 1, "{name}: {:?}", found.matches);
        assert_eq!(found.matches[0].kind, kind);
        assert_eq!(found.matches[0].language, "sql");
        assert!(!found.matches[0].partial, "{name}: parse recovery");
    }
    for name in ["db_owner", "accounts", "notify_user", "active"] {
        assert_eq!(runtime.get_symbol(symbol_args(name))?.total, 0, "{name}");
    }
    let table = runtime.get_symbol(symbol_args("users"))?;
    assert_eq!(table.matches[0].range.start.0, 3);
    assert_eq!(table.matches[0].range.end.0, 6);
    assert_eq!(
        table.matches[0].docstring.as_deref(),
        Some("Registered users.")
    );
    let column = runtime.get_symbol(symbol_args("account_id"))?;
    assert_eq!(
        column.matches[0].qualified.as_deref(),
        Some("users.account_id")
    );
    let outline = runtime.list_file_outline(serde_json::from_value(serde_json::json!({
        "file": "schema.SQL", "depth": 2, "include_bodies_for": ["users"]
    }))?)?;
    assert!(!outline.partial);
    let users = outline
        .symbols
        .iter()
        .find(|symbol| symbol.name == "users")
        .unwrap();
    assert_eq!(users.children.len(), 2);
    assert!(
        users
            .body
            .as_deref()
            .unwrap()
            .contains("REFERENCES app.accounts(id)")
    );
    let enclosing = runtime.enclosing_symbol(serde_json::from_value(serde_json::json!({
        "file": "schema.SQL", "row": 6, "depth": 2
    }))?)?;
    let names: Vec<&str> = enclosing
        .matches
        .iter()
        .map(|symbol| symbol.name.as_str())
        .collect();
    assert_eq!(names, ["users", "account_id"]);
    Ok(())
}

#[test]
fn sql_references_exclude_declarations_comments_and_literals() -> Result<()> {
    let (_dir, runtime) = fixture(
        &["sql"],
        &[(
            "queries.sql",
            r#"CREATE TABLE app.users (id INTEGER);
-- users comment_only
SELECT id, 'users literal_only' FROM app.users;
INSERT INTO app.users (id) VALUES (1);
UPDATE app.users SET id = 2;
DELETE FROM app.users WHERE id = 2;
WITH recent(user_id) AS (SELECT id FROM app.users) SELECT user_id FROM recent;
"#,
        )],
    )?;
    let uses = runtime.find_references(refs_args("users", false))?;
    assert_eq!(uses.total, 5);
    assert!(!uses.partial);
    let all = runtime.find_references(refs_args("users", true))?;
    assert_eq!(all.total, 6);
    assert_eq!(
        all.refs
            .iter()
            .filter(|reference| reference.context == "declaration")
            .count(),
        1
    );
    for name in ["comment_only", "literal_only", "SELECT"] {
        assert_eq!(runtime.find_references(refs_args(name, true))?.total, 0);
    }
    let cte = runtime.get_symbol(symbol_args("recent"))?;
    assert_eq!(cte.total, 1);
    assert_eq!(cte.matches[0].kind, "cte");
    assert_eq!(runtime.get_symbol(symbol_args("user_id"))?.total, 0);
    assert_eq!(
        runtime.find_references(refs_args("recent", false))?.total,
        1
    );
    let query = runtime.query(serde_json::from_value(serde_json::json!({
        "language": "sql", "query": "(cte . (identifier) @name)", "capture": "name"
    }))?)?;
    assert!(!query.partial);
    assert_eq!(query.captures.len(), 1);
    assert_eq!(query.captures[0].text, "recent");
    Ok(())
}

#[test]
fn sql_preserves_quoted_identifiers_and_keyword_case() -> Result<()> {
    let (_dir, runtime) = fixture(
        &["sql"],
        &[(
            "quoted.sql",
            r#"create table "Order Items" ("Item ID" integer);
select items."Item ID", "double_string" from "Order Items" items;
insert into "Order Items" ("Item ID") values (1);
create index "items_idx" on "Order Items" ("Item ID");
create table `orders` (`order_id` integer);
select `order_id` from `orders`;
"#,
        )],
    )?;
    for (name, kind, references) in [
        ("\"Order Items\"", "table", 3),
        ("\"Item ID\"", "column", 3),
        ("\"items_idx\"", "index", 0),
        ("`orders`", "table", 1),
        ("`order_id`", "column", 1),
    ] {
        let found = runtime.get_symbol(symbol_args(name))?;
        assert_eq!(found.total, 1, "{name}");
        assert_eq!(found.matches[0].kind, kind);
        assert!(!found.matches[0].partial);
        let uses = runtime.find_references(refs_args(name, false))?;
        assert_eq!(uses.total, references, "{name}");
        assert!(!uses.partial);
    }
    assert_eq!(
        runtime
            .find_references(refs_args("\"double_string\"", true))?
            .total,
        0
    );
    Ok(())
}

#[test]
fn dart_detects_pubspec_and_indexes_declarations() -> Result<()> {
    let source = r#"library app.orders;

import 'dart:async';
export 'src/models.dart';
part 'orders.g.dart';

typedef OrderId = String;
typedef int CompareOrders(Order a, Order b);

const int defaultLimit = 50;

mixin Auditable {
  String get auditTag;
}

enum OrderStatus {
  pending(0),
  done(1);

  const OrderStatus(this.code);
  final int code;
}

extension OrderExt on Order {
  bool get isReady => id.isNotEmpty;
}

extension type const UserId(int raw) implements int {
  bool get isValid => raw > 0;
}

sealed class BaseOrder {
  OrderId get id;
}

class Order extends BaseOrder with Auditable {
  Order.new(this.id);
  Order.withBody(this.id) {
    assert(id.isNotEmpty);
  }
  const Order.empty() : id = '';
  factory Order.fromJson(Map<String, dynamic> json) =>
      Order(json['id'] as String);
  factory Order.redirect(OrderId id) = _ConcreteOrder.create;

  @override
  final OrderId id;

  /// Returns a tag suitable for audit logs.
  @override
  String get auditTag => 'order:$id';

  set label(String value) {}

  Order operator +(Order other) => Order('$id+${other.id}');

  /// Formats a human-readable summary.
  @deprecated
  String summarize() {
    String helper() => id;
    return helper();
  }
}

class Combined = BaseOrder with Auditable;

Order createOrder(OrderId id) => Order.withBody(id);
"#;

    let (dir, runtime) = fixture(
        &["dart"],
        &[
            (
                "pubspec.yaml",
                "name: orders_app
environment:
  sdk: ^3.0.0
",
            ),
            ("lib/orders.dart", source),
            (
                ".dart_tool/generated.dart",
                "class IgnoredGenerated {}
",
            ),
        ],
    )?;

    let detected = tsindex::detect::detect_languages(dir.path())?;
    assert_eq!(detected[0].language, "dart");
    assert_eq!(detected[0].files, 1);

    assert_eq!(
        runtime.get_symbol(symbol_args("IgnoredGenerated"))?.total,
        0
    );

    for (name, kind, qualified) in [
        ("app.orders", "namespace", None),
        ("OrderId", "type", None),
        ("CompareOrders", "type", None),
        ("defaultLimit", "variable", None),
        ("Auditable", "mixin", None),
        ("OrderStatus", "enum", None),
        ("pending", "constant", Some("OrderStatus.pending")),
        ("done", "constant", Some("OrderStatus.done")),
        ("code", "variable", Some("OrderStatus.code")),
        ("OrderExt", "extension", None),
        ("isReady", "method", Some("OrderExt.isReady")),
        ("UserId", "type", None),
        ("raw", "variable", Some("UserId.raw")),
        ("isValid", "method", Some("UserId.isValid")),
        ("BaseOrder", "class", None),
        ("Order", "class", None),
        ("Order", "method", Some("Order.Order")),
        ("withBody", "method", Some("Order.withBody")),
        ("empty", "method", Some("Order.empty")),
        ("fromJson", "method", Some("Order.fromJson")),
        ("redirect", "method", Some("Order.redirect")),
        ("label", "method", Some("Order.label")),
        ("+", "method", Some("Order.+")),
        ("summarize", "method", Some("Order.summarize")),
        ("helper", "function", Some("Order.summarize.helper")),
        ("Combined", "class", None),
        ("createOrder", "function", None),
    ] {
        let mut args = symbol_args(name);
        args.kind = Some(kind.to_string());
        let found = runtime.get_symbol(args)?;
        assert!(
            found
                .matches
                .iter()
                .any(|m| m.qualified.as_deref() == qualified),
            "expected ({name}, {kind}, {qualified:?}), got {:?}",
            found.matches
        );
    }

    // Annotated method carries its leading `///` docstring and full range including annotation.
    let mut summarize_args = symbol_args("summarize");
    summarize_args.include_body = true;
    let summarize = runtime.get_symbol(summarize_args)?;
    assert_eq!(summarize.total, 1);
    assert_eq!(
        summarize.matches[0].docstring.as_deref(),
        Some("Formats a human-readable summary.")
    );
    let body = summarize.matches[0].body.as_deref().unwrap_or_default();
    assert!(
        body.trim_start().starts_with("@deprecated"),
        "body was: {body}"
    );
    assert!(body.contains("return helper();"), "body was: {body}");

    let unnamed_constructor_row = source
        .lines()
        .position(|line| line.contains("Order.new(this.id)"))
        .unwrap();
    let refs = runtime.find_references(refs_args("Order", false))?;
    assert!(
        refs.refs
            .iter()
            .all(|reference| reference.range.start.0 != unnamed_constructor_row),
        "the class name in an explicit unnamed constructor is a declaration"
    );

    // Outline includes imports when requested and nests class members.
    let outline = runtime.list_file_outline(serde_json::from_value(serde_json::json!({
        "file": "lib/orders.dart",
        "include_imports": true,
        "include_docstrings": true
    }))?)?;
    assert_eq!(outline.language, "dart");
    let import_count = outline
        .symbols
        .iter()
        .filter(|s| s.kind == "import")
        .count();
    assert_eq!(import_count, 3);
    let order = outline
        .symbols
        .iter()
        .find(|s| s.kind == "class" && s.name == "Order")
        .expect("Order class in outline");
    assert!(
        order
            .children
            .iter()
            .any(|c| c.name == "fromJson" && c.kind == "method")
    );
    assert!(order.children.iter().any(|c| {
        c.name == "auditTag"
            && c.docstring.as_deref() == Some("Returns a tag suitable for audit logs.")
    }));

    // Enclosing symbol inside summarize() resolves Order -> summarize.
    let helper_row = source
        .lines()
        .enumerate()
        .find(|(_, l)| l.contains("return helper();"))
        .unwrap()
        .0
        + 1;
    let enclosing = runtime.enclosing_symbol(serde_json::from_value(serde_json::json!({
        "file": "lib/orders.dart",
        "row": helper_row,
        "depth": 2
    }))?)?;
    let chain: Vec<&str> = enclosing.matches.iter().map(|m| m.name.as_str()).collect();
    assert_eq!(chain, vec!["Order", "summarize"]);

    // replace_symbol rewrites an annotated Dart method cleanly.
    runtime.replace_symbol(serde_json::from_value(serde_json::json!({
        "file": "lib/orders.dart",
        "name": "summarize",
        "qualified": "Order.summarize",
        "new_body": "  @deprecated
    String summarize() => 'summary:$id';"
    }))?)?;
    let updated = fs::read_to_string(dir.path().join("lib/orders.dart"))?;
    assert!(updated.contains("String summarize() => 'summary:$id';"));
    assert!(!updated.contains("String helper() => id;"));

    // Raw tree-sitter query works for language="dart".
    let query = runtime.query(serde_json::from_value(serde_json::json!({
        "language": "dart",
        "query": "(mixin_declaration name: (identifier) @name)",
        "capture": "name"
    }))?)?;
    assert!(!query.partial);
    assert_eq!(query.captures.len(), 1);
    assert_eq!(query.captures[0].text, "Auditable");

    Ok(())
}

#[test]
fn dart_references_filter_declarations_comments_strings_and_tests() -> Result<()> {
    let (_dir, runtime) = fixture(
        &["dart"],
        &[
            (
                "lib/orders.dart",
                r#"typedef OrderId = String;

const int top = 1;

class Order {
  static final x = 4;
  Order(this.id);
  factory Order.fromJson(Map<String, dynamic> json) =>
      Order(json['id'] as String);
  final OrderId id;
}

// commentOnly should not appear in references.
String formatOrder(OrderId orderId) {
  final localA = 1, localB = 2;
  final literal = 'literalOnly';
  final created = Order.fromJson({'id': orderId});
  return '$literal:$orderId:${created.id}';
}
"#,
            ),
            (
                "lib/orders_test.dart",
                r#"import 'orders.dart';

void testOrders() {
  final order = Order.fromJson({'id': '42'});
  formatOrder(order.id);
}
"#,
            ),
        ],
    )?;

    // Declarations excluded by default, included when requested.
    let mut from_json_uses = refs_args("fromJson", false);
    from_json_uses.scope = Some("lib/orders.dart".to_string());
    let from_json_uses = runtime.find_references(from_json_uses)?;
    assert_eq!(from_json_uses.total, 1);

    let mut from_json_all = refs_args("fromJson", true);
    from_json_all.scope = Some("lib/orders.dart".to_string());
    let from_json_all = runtime.find_references(from_json_all)?;
    assert_eq!(from_json_all.total, 2);

    // Value bindings (top-level const/final, static final fields, and all
    // local bindings in a comma-separated declaration) stay visible by default
    // in both row and count results, while class declarations stay filtered.
    for binding in ["top", "x", "localA", "localB"] {
        let mut args = refs_args(binding, false);
        args.scope = Some("lib/orders.dart".to_string());
        let rows = runtime.find_references(args.clone())?;
        assert_eq!(rows.total, 1, "{binding}: {rows:?}");
        assert_ne!(rows.refs[0].context, "declaration", "{binding}");
        let counts = runtime.find_reference_counts(args)?;
        assert_eq!(counts.total, 1, "{binding}: {counts:?}");
    }
    let multi_counts =
        runtime.find_reference_counts(serde_json::from_value(serde_json::json!({
            "names": ["top", "x", "localA", "localB"],
            "scope": "lib/orders.dart",
            "include_declarations": false
        }))?)?;
    assert_eq!(multi_counts.total, 4, "{multi_counts:?}");
    let order_default =
        runtime.find_reference_counts(serde_json::from_value(serde_json::json!({
            "name": "Order",
            "scope": "lib/orders.dart",
            "include_declarations": false
        }))?)?;
    let order_with_decls =
        runtime.find_reference_counts(serde_json::from_value(serde_json::json!({
            "name": "Order",
            "scope": "lib/orders.dart",
            "include_declarations": true
        }))?)?;
    assert_eq!(order_with_decls.total, order_default.total + 2);

    // Comments and plain string literals do not produce references.
    for absent in ["commentOnly", "literalOnly", "$orderId"] {
        assert_eq!(runtime.find_references(refs_args(absent, true))?.total, 0);
    }

    // String interpolation `$orderId` is indexed as a reference to `orderId`.
    let mut order_id_refs = refs_args("orderId", true);
    order_id_refs.scope = Some("lib/orders.dart".to_string());
    let order_id_refs = runtime.find_references(order_id_refs)?;
    assert_eq!(order_id_refs.total, 3);

    // exclude_tests filters out `*_test.dart`.
    let all_format = runtime.find_references(refs_args("formatOrder", false))?;
    assert_eq!(all_format.total, 1);
    let mut non_test_format = refs_args("formatOrder", false);
    non_test_format.exclude_tests = true;
    let non_test_format = runtime.find_references(non_test_format)?;
    assert_eq!(non_test_format.total, 0);

    Ok(())
}

#[test]
fn dart_constructor_names_and_fields_follow_their_owners() -> Result<()> {
    let source = r#"/** Wraps a value while retaining its type. */
extension type const Token<T>._(T value) {
  /** Returns the representation.
      A second line without a leading star. */
  @deprecated
  T get unwrapped => value;
}

/// Stores a score.
extension type Score({required int amount}) {}
extension type OptionalValue.new([data]) {}
extension type NamedValue({item}) {}

mixin Logger {
  log(Object message) {}
  ping();
}

class Platform {
  external Platform();
  external factory Platform.open();
}

class Positional([final int size = 1]);

/// Stores coordinates.
class Point(final int x, int offset, {required var int _y}) {
  final int total = x + offset;
  this : assert(x >= 0) {}
}

class User(final int id) {
  final int before = id;
  /// Validates the user identifier.
  this : assert(id > 0) {
    int normalize(int v) => v.abs();
    print(normalize(id));
  }
  final int after = id;
}

class NamedBody.fromId(final int id) {
  this : assert(id > 0) {
    int clampId(int v) => v;
    print(clampId(id));
  }
}

class Checked(final int id) {
  this : assert(id > 0);
}

class DocumentedField(
  /// The width in pixels.
  final int width
);

class Named.named(final int flag);
class Explicit.new(final int code);

enum Shade.named(final int number) {
  bright.named(1);
  this : assert(number > 0);
}

extension type Label.checked(String text) {
  this : assert(text != '');
}

class Traditional {
  Traditional /* unnamed */ ();
  Traditional.named /* named */ ();
  record(value) {}
  factory Traditional.make /* factory */ () => Traditional.named();
}

class Concise {
  new();
  new named() : this();
}

class Constant {
  const new();
  const new named() : this();
}

abstract class Redirecting {
  factory() = Concrete;
  factory named() = Concrete.target;
}

class Concrete implements Redirecting {
  Concrete();
  Concrete.target();
}
"#;
    let (_dir, runtime) = fixture(&["dart"], &[("lib/constructors.dart", source)])?;
    let errors = runtime.query(serde_json::from_value(serde_json::json!({
        "language": "dart",
        "query": "[(ERROR) (MISSING)] @error"
    }))?)?;
    assert!(errors.captures.is_empty(), "{:?}", errors.captures);

    for (name, kind, expected) in [
        ("Token", "type", None),
        ("_", "method", Some("Token._")),
        ("value", "variable", Some("Token.value")),
        ("unwrapped", "method", Some("Token.unwrapped")),
        ("Score", "method", Some("Score.Score")),
        ("amount", "variable", Some("Score.amount")),
        (
            "OptionalValue",
            "method",
            Some("OptionalValue.OptionalValue"),
        ),
        ("data", "variable", Some("OptionalValue.data")),
        ("item", "variable", Some("NamedValue.item")),
        ("Positional", "method", Some("Positional.Positional")),
        ("size", "variable", Some("Positional.size")),
        ("log", "method", Some("Logger.log")),
        ("ping", "method", Some("Logger.ping")),
        ("Platform", "method", Some("Platform.Platform")),
        ("open", "method", Some("Platform.open")),
        ("Point", "method", Some("Point.Point")),
        ("x", "variable", Some("Point.x")),
        ("_y", "variable", Some("Point._y")),
        ("total", "variable", Some("Point.total")),
        ("User", "method", Some("User.User")),
        ("before", "variable", Some("User.before")),
        ("after", "variable", Some("User.after")),
        ("normalize", "function", Some("User.User.normalize")),
        ("fromId", "method", Some("NamedBody.fromId")),
        ("clampId", "function", Some("NamedBody.fromId.clampId")),
        ("Checked", "method", Some("Checked.Checked")),
        ("flag", "variable", Some("Named.flag")),
        ("code", "variable", Some("Explicit.code")),
        ("Explicit", "method", Some("Explicit.Explicit")),
        ("number", "variable", Some("Shade.number")),
        ("Traditional", "method", Some("Traditional.Traditional")),
        ("make", "method", Some("Traditional.make")),
        ("record", "method", Some("Traditional.record")),
        ("Concise", "method", Some("Concise.Concise")),
        ("Constant", "method", Some("Constant.Constant")),
        ("Redirecting", "method", Some("Redirecting.Redirecting")),
        ("target", "method", Some("Concrete.target")),
    ] {
        let mut args = symbol_args(name);
        args.kind = Some(kind.into());
        let result = runtime.get_symbol(args)?;
        assert_eq!(result.total, 1, "{name} ({kind}): {:?}", result.matches);
        assert_eq!(result.matches[0].qualified.as_deref(), expected, "{name}");
        if matches!(
            (name, kind),
            ("_" | "Score" | "Point", "method") | ("value" | "amount" | "x", "variable")
        ) {
            assert_eq!(result.matches[0].docstring, None, "{name}");
        }
        let selector = match (name, kind) {
            ("_", "method") => Some("_"),
            ("Explicit", "method") => Some("new"),
            ("Score" | "Positional" | "Point" | "Checked" | "User", "method") => Some("("),
            ("fromId", "method") => Some("fromId"),
            _ => None,
        };
        if let Some(selector) = selector {
            let range = &result.matches[0].range;
            assert_eq!(range.start.0, range.end.0);
            let line = source.lines().nth(range.start.0).unwrap();
            assert_eq!(&line[range.start.1..range.end.1], selector);
        }
    }

    // Header fields remain direct type members even when a primary constructor
    // has a separate `this` body.
    let mut id_args = symbol_args("id");
    id_args.kind = Some("variable".into());
    let id_symbols = runtime.get_symbol(id_args)?;
    let mut id_qualifiers: Vec<_> = id_symbols
        .matches
        .iter()
        .map(|symbol| symbol.qualified.as_deref().unwrap())
        .collect();
    id_qualifiers.sort_unstable();
    assert_eq!(id_qualifiers, ["Checked.id", "NamedBody.id", "User.id"]);

    // Primary constructors with a `this` body return that member for body
    // lookup, containment, and outline nesting without spanning sibling fields.
    let mut user_ctor_args = symbol_args("User");
    user_ctor_args.kind = Some("method".into());
    user_ctor_args.include_body = true;
    let user_ctor = runtime.get_symbol(user_ctor_args)?;
    assert_eq!(user_ctor.total, 1);
    assert_eq!(
        user_ctor.matches[0].docstring.as_deref(),
        Some("Validates the user identifier.")
    );
    let user_body = user_ctor.matches[0].body.as_deref().unwrap_or_default();
    assert!(user_body.contains("this : assert(id > 0) {"), "{user_body}");
    assert!(user_body.contains("print(normalize(id));"), "{user_body}");
    assert!(!user_body.contains("class User"), "{user_body}");
    assert!(!user_body.contains("before"), "{user_body}");
    assert!(!user_body.contains("after"), "{user_body}");

    let mut checked_ctor_args = symbol_args("Checked");
    checked_ctor_args.kind = Some("method".into());
    checked_ctor_args.include_body = true;
    let checked_ctor = runtime.get_symbol(checked_ctor_args)?;
    assert_eq!(
        checked_ctor.matches[0].body.as_deref().map(str::trim),
        Some("this : assert(id > 0);")
    );
    for (name, qualified, expected) in [
        ("named", "Shade.named", "this : assert(number > 0);"),
        ("checked", "Label.checked", "this : assert(text != '');"),
    ] {
        let mut args = symbol_args(name);
        args.include_body = true;
        let result = runtime.get_symbol(args)?;
        let ctor = result
            .matches
            .iter()
            .find(|s| s.qualified.as_deref() == Some(qualified))
            .unwrap();
        assert_eq!(ctor.body.as_deref().map(str::trim), Some(expected));
        let line = source.lines().nth(ctor.range.start.0).unwrap();
        assert_eq!(&line[ctor.range.start.1..ctor.range.end.1], name);
    }

    let print_row = source
        .lines()
        .position(|line| line.contains("print(normalize(id));"))
        .unwrap()
        + 1;
    let enclosing = runtime.enclosing_symbol(serde_json::from_value(serde_json::json!({
        "file": "lib/constructors.dart",
        "row": print_row,
        "depth": 2
    }))?)?;
    let chain: Vec<(&str, &str)> = enclosing
        .matches
        .iter()
        .map(|m| (m.kind.as_str(), m.name.as_str()))
        .collect();
    assert_eq!(chain, vec![("class", "User"), ("method", "User")]);

    let named_print_row = source
        .lines()
        .position(|line| line.contains("print(clampId(id));"))
        .unwrap()
        + 1;
    let named_enclosing = runtime.enclosing_symbol(serde_json::from_value(serde_json::json!({
        "file": "lib/constructors.dart",
        "row": named_print_row,
        "depth": 2
    }))?)?;
    let named_chain: Vec<(&str, &str)> = named_enclosing
        .matches
        .iter()
        .map(|m| (m.kind.as_str(), m.name.as_str()))
        .collect();
    assert_eq!(
        named_chain,
        vec![("class", "NamedBody"), ("method", "fromId")]
    );

    let outline = runtime.list_file_outline(serde_json::from_value(serde_json::json!({
        "file": "lib/constructors.dart",
        "depth": 3
    }))?)?;
    let user_outline = outline
        .symbols
        .iter()
        .find(|s| s.kind == "class" && s.name == "User")
        .expect("User in outline");
    let user_children: Vec<(&str, &str)> = user_outline
        .children
        .iter()
        .map(|c| (c.kind.as_str(), c.name.as_str()))
        .collect();
    assert_eq!(
        user_children,
        vec![
            ("variable", "id"),
            ("variable", "before"),
            ("method", "User"),
            ("variable", "after"),
        ]
    );
    let normalize_row = source
        .lines()
        .position(|line| line.contains("int normalize(int v) => v.abs();"))
        .unwrap()
        + 1;
    let normalize_enclosing =
        runtime.enclosing_symbol(serde_json::from_value(serde_json::json!({
            "file": "lib/constructors.dart",
            "row": normalize_row,
            "depth": 3
        }))?)?;
    let normalize_chain: Vec<(&str, &str)> = normalize_enclosing
        .matches
        .iter()
        .map(|m| (m.kind.as_str(), m.name.as_str()))
        .collect();
    assert_eq!(
        normalize_chain,
        vec![
            ("class", "User"),
            ("method", "User"),
            ("function", "normalize"),
        ]
    );

    let mut named = symbol_args("named");
    named.kind = Some("method".into());
    let found = runtime.get_symbol(named)?;
    let mut qualifiers: Vec<_> = found
        .matches
        .iter()
        .map(|symbol| symbol.qualified.as_deref().unwrap())
        .collect();
    qualifiers.sort_unstable();
    assert_eq!(
        qualifiers,
        [
            "Concise.named",
            "Constant.named",
            "Named.named",
            "Redirecting.named",
            "Shade.named",
            "Traditional.named",
        ]
    );
    // "offset" is a constructor parameter without var/final. "bright" is
    // an enum entry using a named constructor, so neither is another method.
    assert_eq!(runtime.get_symbol(symbol_args("offset"))?.total, 0);
    // The only symbol named "_" is the constructor, across all symbol kinds.
    assert_eq!(runtime.get_symbol(symbol_args("_"))?.total, 1);
    let token = runtime.get_symbol(symbol_args("Token"))?;
    assert_eq!(
        token.matches[0].docstring.as_deref(),
        Some("Wraps a value while retaining its type.")
    );

    let width = runtime.get_symbol(symbol_args("width"))?;
    assert_eq!(width.total, 1);
    assert_eq!(
        width.matches[0].docstring.as_deref(),
        Some("The width in pixels.")
    );

    let getter = runtime.get_symbol(symbol_args("unwrapped"))?;
    assert_eq!(
        getter.matches[0].docstring.as_deref(),
        Some("Returns the representation.\nA second line without a leading star.")
    );
    let refs = runtime.find_references(refs_args("value", false))?;
    assert!(
        refs.refs
            .iter()
            .any(|reference| reference.context == "identifier"),
        "getter body should contain a value reference: {refs:?}"
    );
    Ok(())
}

#[test]
fn dart_primary_constructor_navigates_to_header_and_edits_only_this() -> Result<()> {
    let source =
        "class Person.named(final int id) {\n  int get value => id;\n  this { print(id); }\n}\n";
    let (dir, runtime) = fixture(&["dart"], &[("person.dart", source)])?;
    let mut args = symbol_args("named");
    args.include_body = true;
    let result = runtime.get_symbol(args)?;
    let ctor = &result.matches[0];
    assert_eq!(ctor.qualified.as_deref(), Some("Person.named"));
    assert_eq!(
        serde_json::to_value(&ctor.range)?,
        serde_json::json!([1, 13, 1, 18])
    );
    assert_eq!(ctor.body.as_deref(), Some("  this { print(id); }"));
    let outline = runtime.list_file_outline(serde_json::from_value(serde_json::json!({
        "file": "person.dart", "depth": 2, "include_bodies_for": ["named"]
    }))?)?;
    let named = outline.symbols[0]
        .children
        .iter()
        .find(|s| s.name == "named")
        .unwrap();
    assert_eq!(
        serde_json::to_value(&named.range)?,
        serde_json::json!([1, 13, 1, 18])
    );
    assert_eq!(named.body, ctor.body);
    for (row, col, name) in [
        (1, 13, "named"),
        (1, 28, "id"),
        (2, 11, "value"),
        (3, 10, "named"),
    ] {
        let hit = runtime.enclosing_symbol(serde_json::from_value(serde_json::json!({
            "file":"person.dart", "row":row, "col":col, "depth":2, "include_body":true
        }))?)?;
        assert_eq!(
            hit.matches
                .iter()
                .map(|s| s.name.as_str())
                .collect::<Vec<_>>(),
            ["Person", name]
        );
        if name == "named" {
            assert_eq!(hit.matches[1].body, ctor.body);
        }
    }
    let edited = runtime.replace_symbol(serde_json::from_value(serde_json::json!({
        "file":"person.dart", "name":"named", "row":1, "new_body":"  this { print(id + 1); }"
    }))?)?;
    assert_eq!(
        serde_json::to_value(edited.old_range)?,
        serde_json::json!([1, 13, 1, 18])
    );
    assert_eq!(
        serde_json::to_value(edited.new_range)?,
        serde_json::json!([1, 13, 1, 18])
    );
    assert_eq!(
        fs::read_to_string(dir.path().join("person.dart"))?,
        source.replace("print(id)", "print(id + 1)")
    );
    // Before refresh, relocation must still slice the live body. Once the
    // body disappears, reused symbol ids must not inherit its selector.
    let mut args = symbol_args("named");
    args.include_body = true;
    let updated = runtime.get_symbol(args.clone())?;
    assert_eq!(
        updated.matches[0].body.as_deref(),
        Some("  this { print(id + 1); }")
    );
    let path = dir.path().join("person.dart");
    let header = "class Person.named(final int id);";
    fs::write(&path, format!("\n{header}\n"))?;
    runtime.update_paths(&[path])?;
    let updated = runtime.get_symbol(args)?;
    assert_eq!(updated.matches[0].body.as_deref(), Some(header));
    assert_eq!(updated.matches[0].range.start.0, 1);
    let conn = rusqlite::Connection::open(&runtime.db_path)?;
    assert_eq!(
        conn.query_row("SELECT count(*) FROM dart_ranges", [], |row| row
            .get::<_, usize>(0))?,
        0
    );
    Ok(())
}

#[test]
fn dart_shared_bindings_retrieve_the_statement_and_inherit_docs() -> Result<()> {
    let statement = "final\n  first = 1,\n  /// The second value.\n  second = 2,\n  third = 3;";
    let source = format!("/// Shared documentation.\n{statement}\n");
    let (dir, runtime) = fixture(&["dart"], &[("values.dart", &source)])?;
    for (name, row, doc) in [
        ("first", 3, "Shared documentation."),
        ("second", 5, "The second value."),
        ("third", 6, "Shared documentation."),
    ] {
        let mut args = symbol_args(name);
        args.include_body = true;
        let result = runtime.get_symbol(args)?;
        let binding = &result.matches[0];
        assert_eq!(binding.body.as_deref(), Some(statement));
        assert_eq!(binding.docstring.as_deref(), Some(doc));
        assert_eq!(binding.range.start.0 + 1, row);
        let hit = runtime.enclosing_symbol(serde_json::from_value(serde_json::json!({
            "file":"values.dart", "row": row, "include_body":true
        }))?)?;
        assert_eq!(hit.matches[0].name, name);
        assert_eq!(hit.matches[0].body, binding.body);
    }
    let outline = runtime.list_file_outline(serde_json::from_value(serde_json::json!({
        "file":"values.dart", "include_bodies_for":["third"]
    }))?)?;
    assert_eq!(outline.symbols[2].body.as_deref(), Some(statement));

    fs::write(dir.path().join("values.dart"), format!("\n{source}"))?;
    let mut args = symbol_args("third");
    args.include_body = true;
    let result = runtime.get_symbol(args)?;
    assert_eq!(result.matches[0].body.as_deref(), Some(statement));
    Ok(())
}

#[test]
fn dart_multi_binding_edits_leave_all_bindings_intact() -> Result<()> {
    let source = r#"const int a = 1, b = 2;

final first = () {
  int helperA() => 1;
  return helperA();
}, second = () {
  int helperB() => 2;
  return helperB();
};

abstract class Pair {
  int left = 3, right = 4;
  static final int one = 1, two = 2;
  abstract int p, q;
  int alone = 5;
}

class Header(
  final int alone
);
"#;
    let (dir, runtime) = fixture(&["dart"], &[("pair.dart", source)])?;
    let path = dir.path().join("pair.dart");

    // Nested symbols inside comma-separated initializers belong to their own
    // binding rather than the last sibling.
    let helper_a = runtime.get_symbol(symbol_args("helperA"))?;
    assert_eq!(helper_a.total, 1);
    assert_eq!(
        helper_a.matches[0].qualified.as_deref(),
        Some("first.helperA")
    );

    let helper_b = runtime.get_symbol(symbol_args("helperB"))?;
    assert_eq!(helper_b.total, 1);
    assert_eq!(
        helper_b.matches[0].qualified.as_deref(),
        Some("second.helperB")
    );

    let outline = runtime.list_file_outline(serde_json::from_value(serde_json::json!({
        "file": "pair.dart",
        "depth": 3
    }))?)?;
    let first_outline = outline
        .symbols
        .iter()
        .find(|s| s.name == "first")
        .expect("first in outline");
    let second_outline = outline
        .symbols
        .iter()
        .find(|s| s.name == "second")
        .expect("second in outline");
    assert_eq!(
        first_outline
            .children
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["helperA"]
    );
    assert_eq!(
        second_outline
            .children
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["helperB"]
    );

    // Enclosing lookup at a column on `right` resolves Pair -> right, not left -> right.
    let pair_line_idx = source
        .lines()
        .position(|line| line.contains("int left = 3, right = 4;"))
        .unwrap();
    let pair_line = source.lines().nth(pair_line_idx).unwrap();
    let right_col = pair_line.find("right").unwrap();
    let enclosing_right = runtime.enclosing_symbol(serde_json::from_value(serde_json::json!({
        "file": "pair.dart",
        "row": pair_line_idx + 1,
        "col": right_col,
        "depth": 2
    }))?)?;
    assert_eq!(
        enclosing_right
            .matches
            .iter()
            .map(|m| m.name.as_str())
            .collect::<Vec<_>>(),
        vec!["Pair", "right"]
    );

    let return_a_row = source
        .lines()
        .position(|line| line.contains("return helperA();"))
        .unwrap()
        + 1;
    let enclosing_a = runtime.enclosing_symbol(serde_json::from_value(serde_json::json!({
        "file": "pair.dart",
        "row": return_a_row,
        "depth": 2
    }))?)?;
    assert_eq!(
        enclosing_a
            .matches
            .iter()
            .map(|m| m.name.as_str())
            .collect::<Vec<_>>(),
        vec!["first"]
    );

    // Shared-declaration guard still rejects direct edits to any sibling binding.
    for (name, qualified) in [
        ("a", "a"),
        ("first", "first"),
        ("second", "second"),
        ("left", "Pair.left"),
        ("one", "Pair.one"),
        ("p", "Pair.p"),
    ] {
        let request = serde_json::from_value(serde_json::json!({
            "file": "pair.dart",
            "kind": "variable",
            "name": name,
            "qualified": qualified,
            "new_body": format!("int {name} = 7;")
        }))?;
        let error = runtime.replace_symbol(request).unwrap_err();
        assert!(
            error.to_string().contains("shares its declaration"),
            "{error}"
        );
        assert_eq!(fs::read_to_string(&path)?, source);
    }

    // replace_symbol rejects the wrong owner (`second.helperA`) and edits `first.helperA`.
    let wrong_owner = runtime.replace_symbol(serde_json::from_value(serde_json::json!({
        "file": "pair.dart",
        "name": "helperA",
        "qualified": "second.helperA",
        "new_body": "  int helperA() => 99;"
    }))?);
    assert!(wrong_owner.is_err());
    assert_eq!(fs::read_to_string(&path)?, source);

    runtime.replace_symbol(serde_json::from_value(serde_json::json!({
        "file": "pair.dart",
        "name": "helperA",
        "qualified": "first.helperA",
        "new_body": "  int helperA() => 10;"
    }))?)?;

    runtime.replace_symbol(serde_json::from_value(serde_json::json!({
        "file": "pair.dart",
        "kind": "variable",
        "name": "alone",
        "qualified": "Pair.alone",
        "new_body": "  int alone = 6;"
    }))?)?;
    runtime.replace_symbol(serde_json::from_value(serde_json::json!({
        "file": "pair.dart",
        "kind": "variable",
        "name": "alone",
        "qualified": "Header.alone",
        "new_body": "  final num alone"
    }))?)?;
    assert_eq!(
        fs::read_to_string(path)?,
        source
            .replace("int helperA() => 1;", "int helperA() => 10;")
            .replace("alone = 5", "alone = 6")
            .replace("final int alone", "final num alone")
    );
    Ok(())
}

#[test]
fn dart_manifest_detection_ignores_cached_packages() -> Result<()> {
    let dir = tempdir()?;
    let cache = dir.path().join(".dart_tool/nested");
    fs::create_dir_all(&cache)?;
    fs::write(cache.join("pubspec.yaml"), "name: cached\n")?;
    fs::write(cache.join("snapshot.dart"), "class Snapshot {}\n")?;
    assert!(tsindex::detect::detect_languages(dir.path())?.is_empty());

    fs::write(dir.path().join("pubspec.yaml"), "name: real_package\n")?;
    let languages = tsindex::detect::detect_languages(dir.path())?;
    assert_eq!(languages[0].language, "dart");
    assert_eq!(languages[0].files, 0);
    assert_eq!(languages[1].language, "yaml");
    Ok(())
}

#[test]
fn dart_named_and_uri_parts_follow_incremental_updates() -> Result<()> {
    let (dir, runtime) = fixture(
        &["dart"],
        &[
            (
                "lib/app.dart",
                "library sample.app;\npart 'by_name.dart';\npart 'by_uri.dart';\n",
            ),
            (
                "lib/by_name.dart",
                "part of sample.app;\nclass NamedPart {}\n",
            ),
            ("lib/by_uri.dart", "part of 'app.dart';\nclass UriPart {}\n"),
        ],
    )?;
    let refs = runtime.find_references(refs_args("sample.app", false))?;
    assert_eq!(refs.total, 1);
    assert_eq!(refs.refs[0].file, "lib/by_name.dart");
    assert_eq!(refs.refs[0].context, "import");
    assert_eq!(
        runtime
            .find_references(refs_args("sample.app", true))?
            .total,
        2
    );

    for file in ["lib/by_name.dart", "lib/by_uri.dart"] {
        let outline = runtime.list_file_outline(serde_json::from_value(serde_json::json!({
            "file": file,
            "include_imports": true
        }))?)?;
        assert_eq!(outline.symbols[0].kind, "import");
        assert!(outline.symbols[0].name.starts_with("part of "));
    }
    fs::write(
        dir.path().join("lib/by_uri.dart"),
        "part of 'app.dart';\nclass UpdatedPart {}\n",
    )?;
    let update = runtime.build(true, None)?;
    assert_eq!(update.indexed, 1);
    assert_eq!(runtime.get_symbol(symbol_args("UpdatedPart"))?.total, 1);
    assert_eq!(runtime.get_symbol(symbol_args("UriPart"))?.total, 0);
    Ok(())
}

#[test]
fn dart_references_cover_records_cascades_and_contextual_enum_values() -> Result<()> {
    let source = r#"enum Status { idle, ready }
typedef Snapshot = ({Status status, int count});

class Counter {
  int _count = 0;
  int get count => _count;
  set count(int value) => _count = value;
  int operator [](int index) => count + index;
  void operator []=(int index, int value) => _count = value;
}

extension on String {
  bool get isBlank => trim().isEmpty;
}

Snapshot read(Counter? counter) {
  counter?..count = 1
          ..count = 2;
  return (status: .ready, count: counter?[0] ?? 0);
}

String describe(Snapshot snapshot) => switch (snapshot) {
  (status: .ready, count: final n) => 'count=$n:${n.toString()}',
  _ => r'$rawOnly',
};
"#;
    let (_dir, runtime) = fixture(&["dart"], &[("lib/snapshot.dart", source)])?;
    let errors = runtime.query(serde_json::from_value(serde_json::json!({
        "language": "dart",
        "query": "[(ERROR) (MISSING)] @error"
    }))?)?;
    assert!(errors.captures.is_empty(), "{:?}", errors.captures);

    for (name, expected) in [
        ("[]", Some("Counter.[]")),
        ("[]=", Some("Counter.[]=")),
        ("isBlank", None),
    ] {
        let result = runtime.get_symbol(symbol_args(name))?;
        assert_eq!(result.total, 1, "{name}");
        assert_eq!(result.matches[0].qualified.as_deref(), expected);
    }
    let mut accessors = symbol_args("count");
    accessors.kind = Some("method".into());
    let accessors = runtime.get_symbol(accessors)?;
    assert_eq!(accessors.total, 2);
    assert!(
        accessors
            .matches
            .iter()
            .all(|symbol| symbol.qualified.as_deref() == Some("Counter.count"))
    );

    let ready = runtime.find_references(refs_args("ready", false))?;
    let rows: Vec<_> = ready
        .refs
        .iter()
        .map(|reference| reference.range.start.0)
        .collect();
    assert_eq!(rows, [0, 18, 22]);
    let value = runtime.find_references(refs_args("n", false))?;
    assert!(
        value
            .refs
            .iter()
            .any(|reference| reference.context == "call"),
        "braced interpolation should retain call context"
    );
    assert_eq!(
        runtime.find_references(refs_args("rawOnly", true))?.total,
        0
    );
    Ok(())
}
