//! Spring Kafka publish shapes (ticket 72), through the real dispatch (`PolyglotIndexer`):
//! a `send(record)` whose record a helper builds from a topic field, the destinations of a
//! `DeadLetterPublishingRecoverer`, and the classes whose bean stereotype is commented out.
//! Fixtures are hand-written; every decoy would register a site if its rule were dropped.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use mesh_parsers::languages::PolyglotIndexer;
use mesh_parsers::FileIndex;
use std::path::Path;

fn extract(code: &str) -> FileIndex {
    let fi = PolyglotIndexer::extract(Path::new("src/main/java/p/C.java"), code, 0);
    assert!(!fi.parse_failed, "must parse");
    fi
}

fn producers(code: &str) -> Vec<String> {
    let mut t: Vec<String> = extract(code)
        .producers
        .iter()
        .map(|(_, t)| t.to_string())
        .collect();
    t.sort();
    t
}

fn consumers(code: &str) -> Vec<String> {
    let mut t: Vec<String> = extract(code)
        .consumers
        .iter()
        .map(|(_, t)| t.to_string())
        .collect();
    t.sort();
    t
}

const IMPORTS: &str = "package p;\nimport org.springframework.kafka.core.KafkaTemplate;\nimport org.apache.kafka.clients.producer.ProducerRecord;\nimport org.springframework.kafka.annotation.KafkaListener;\nimport org.springframework.kafka.listener.*;\nimport org.apache.kafka.common.TopicPartition;\n";

fn file(header: &str, body: &str) -> String {
    format!("{IMPORTS}{header}public class C {{\n{body}\n}}\n")
}

const HELPER_SEND: &str = "
  @Autowired KafkaTemplate<Integer, String> kafkaTemplate;
  String topic = \"library-events\";
  void send(String v) {
    ProducerRecord<Integer, String> rec = build(1, v, topic);
    kafkaTemplate.send(rec);
  }
  private ProducerRecord<Integer, String> build(Integer k, String v, String topic) {
    return new ProducerRecord<>(topic, null, k, v);
  }";

#[test]
fn a_record_built_by_a_helper_from_a_topic_field_is_published_to_it() {
    assert_eq!(
        producers(&file("@Component\n", HELPER_SEND)),
        vec!["library-events"]
    );
}

#[test]
fn a_helper_that_reads_a_constant_directly_or_a_inline_helper_call_resolves() {
    let direct = "
  @Autowired KafkaTemplate<Integer, String> kafkaTemplate;
  static final String TOPIC = \"direct.topic\";
  void a(String v) { kafkaTemplate.send(mk(v)); }
  private ProducerRecord<Integer, String> mk(String v) { return new ProducerRecord<>(TOPIC, 1, v); }";
    assert_eq!(producers(&file("", direct)), vec!["direct.topic"]);
}

#[test]
fn a_field_assigned_elsewhere_or_passed_as_a_parameter_names_nothing() {
    let reassigned = HELPER_SEND.replace(
        "void send(String v) {",
        "void retarget(String t) { this.topic = t; }\n  void send(String v) {",
    );
    assert!(producers(&file("", &reassigned)).is_empty(), "reassigned");
    // The helper's argument is a parameter of the caller: nothing pins it.
    let param = "
  @Autowired KafkaTemplate<Integer, String> kafkaTemplate;
  void send(String v, String where) { kafkaTemplate.send(build(v, where)); }
  private ProducerRecord<Integer, String> build(String v, String t) { return new ProducerRecord<>(t, v); }";
    assert!(producers(&file("", param)).is_empty(), "parameter");
    // A same-name helper of another arity is another method.
    let overloaded = format!(
        "{HELPER_SEND}\n  private ProducerRecord<Integer, String> build(Integer k, String v) {{ return new ProducerRecord<>(\"other\", k, v); }}"
    );
    assert_eq!(producers(&file("", &overloaded)), vec!["library-events"]);
}

#[test]
fn a_helper_on_another_object_is_not_followed() {
    let code = "
  @Autowired KafkaTemplate<Integer, String> kafkaTemplate;
  String topic = \"library-events\";
  void send(Other o) { kafkaTemplate.send(o.build(topic)); }";
    assert!(producers(&file("", code)).is_empty());
}

const RECOVERER: &str = "
  @Value(\"${topics.retry:lib.RETRY}\") private String retryTopic;
  @Value(\"${topics.dlt}\") private String deadLetterTopic;
  @Autowired KafkaTemplate template;
  public DeadLetterPublishingRecoverer recoverer() {
    return new DeadLetterPublishingRecoverer(template, (r, e) -> {
      if (e.getCause() instanceof IllegalStateException) {
        return new TopicPartition(retryTopic, r.partition());
      } else {
        return new TopicPartition(deadLetterTopic, r.partition());
      }
    });
  }";

#[test]
fn dead_letter_destinations_from_value_placeholders_are_producers() {
    assert_eq!(
        producers(&file("@Configuration\n", RECOVERER)),
        vec!["${topics.dlt}", "${topics.retry}"]
    );
}

#[test]
fn a_topic_partition_outside_a_dead_letter_recoverer_is_not_a_producer() {
    let decoy = "
  @Value(\"${topics.retry}\") private String retryTopic;
  TopicPartition tp(int p) { return new TopicPartition(retryTopic, p); }
  Object other(KafkaTemplate t) { return new DeadLetterPublishingRecoverer(t); }";
    assert!(producers(&file("@Configuration\n", decoy)).is_empty());
}

#[test]
fn a_recoverer_without_the_spring_kafka_listener_package_is_ignored() {
    let code = RECOVERER.to_string();
    let src = format!(
        "package p;\nimport org.apache.kafka.common.TopicPartition;\npublic class C {{\n{code}\n}}\n"
    );
    assert!(producers(&src).is_empty());
}

#[test]
fn a_commented_out_stereotype_leaves_no_site() {
    let listener = "  @KafkaListener(topics = {\"orders\"})\n  public void on(String m) {}";
    for header in [
        "//@Component\n",
        "// @Service\n",
        "/* @Component */\n@Slf4j\n",
    ] {
        assert!(consumers(&file(header, listener)).is_empty(), "{header:?}");
        assert!(
            producers(&file(header, HELPER_SEND)).is_empty(),
            "{header:?}"
        );
        assert!(producers(&file(header, RECOVERER)).is_empty(), "{header:?}");
    }
    // The comment between annotations of the class counts the same.
    assert!(consumers(&file("@Slf4j\n//@Component\n", listener)).is_empty());
}

#[test]
fn a_live_stereotype_or_an_unrelated_comment_keeps_the_sites() {
    let listener = "  @KafkaListener(topics = {\"orders\"})\n  public void on(String m) {}";
    for header in [
        "@Component\n",
        "//@Component\n@Service\n",
        "// legacy: not used\n@Component\n",
        "//@Slf4j\n",
        "",
    ] {
        assert_eq!(
            consumers(&file(header, listener)),
            vec!["orders"],
            "{header:?}"
        );
    }
}

// ---- review round 1 ------------------------------------------------------------------

const TEMPLATE: &str = "  @Autowired KafkaTemplate<Integer, String> template;\n";

/// A body with the template and `members`.
fn with_template(members: &str) -> String {
    format!("{TEMPLATE}{members}")
}

#[test]
fn a_self_referential_or_cyclic_local_terminates_and_names_nothing() {
    for members in [
        "void m() { String a = a; template.send(a, \"v\"); }",
        "void m() { String x = y; String y = x; template.send(x, \"v\"); }",
    ] {
        assert!(
            producers(&file("", &with_template(members))).is_empty(),
            "{members}"
        );
    }
}

/// The facts of a class are computed once, not per call: a class with many sending methods stays
/// fast (the bound is loose, a per-call walk of the class makes it grow with the square).
#[test]
fn many_sends_on_a_bare_field_are_read_in_bounded_time() {
    let methods: String = (0..400)
        .map(|i| format!("  void m{i}() {{ template.send(topic, \"v\"); }}\n"))
        .collect();
    let body = with_template(&format!("  String topic = \"bulk.topic\";\n{methods}"));
    let started = std::time::Instant::now();
    let found = producers(&file("", &body));
    assert_eq!(found.len(), 400);
    assert!(found.iter().all(|t| t == "bulk.topic"));
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "took {:?}",
        started.elapsed()
    );
}

#[test]
fn a_lambda_parameter_or_pattern_variable_hides_the_field() {
    let lambda = with_template(
        "  String topic = \"field.topic\";\n  void m(java.util.List<String> l) { l.forEach(topic -> template.send(topic, \"v\")); }",
    );
    assert!(producers(&file("", &lambda)).is_empty(), "lambda");
    let pattern = with_template(
        "  String topic = \"field.topic\";\n  void m(Object o) { if (o instanceof String topic) { template.send(topic, \"v\"); } }",
    );
    assert!(producers(&file("", &pattern)).is_empty(), "pattern");
    let switch = with_template(
        "  String topic = \"field.topic\";\n  void m(Object o) { switch (o) { case String topic -> template.send(topic, \"v\"); default -> { } } }",
    );
    assert!(producers(&file("", &switch)).is_empty(), "switch pattern");
    // The same field outside the lambda still resolves.
    let outside = with_template(
        "  String topic = \"field.topic\";\n  void m() { template.send(topic, \"v\"); }",
    );
    assert_eq!(producers(&file("", &outside)), vec!["field.topic"]);
}

#[test]
fn a_helper_that_reassigns_its_parameter_names_nothing() {
    let code = with_template(
        "  String topic = \"library-events\";\n  void s(String v) { template.send(build(v, topic)); }\n  ProducerRecord<Integer, String> build(String v, String t) { t = t + \".v2\"; return new ProducerRecord<>(t, v); }",
    );
    assert!(producers(&file("", &code)).is_empty());
}

#[test]
fn a_member_of_an_anonymous_class_does_not_see_the_outer_field() {
    let code = with_template(
        "  String topic = \"outer.topic\";\n  Runnable r = new Runnable() { public void run() { template.send(topic, \"v\"); } };",
    );
    assert!(producers(&file("", &code)).is_empty());
}

#[test]
fn a_field_bound_at_runtime_is_not_its_initializer() {
    let field = "  String topic = \"fixed.topic\";\n  void m() { template.send(topic, \"v\"); }";
    for header in [
        "@ConfigurationProperties(\"app\")\n",
        "@Setter\n",
        "@Data\n",
    ] {
        assert!(
            producers(&file(header, &with_template(field))).is_empty(),
            "{header:?}"
        );
    }
    let spel = with_template(
        "  @Value(\"#{systemProperties['t']}\") String topic = \"fixed.topic\";\n  void m() { template.send(topic, \"v\"); }",
    );
    assert!(producers(&file("", &spel)).is_empty(), "spel");
    // A final constant cannot be bound, whatever the class says.
    let constant = with_template(
        "  static final String TOPIC = \"const.topic\";\n  void m() { template.send(TOPIC, \"v\"); }",
    );
    assert_eq!(producers(&file("@Data\n", &constant)), vec!["const.topic"]);
}

#[test]
fn a_local_declared_twice_in_view_names_nothing() {
    // Sibling blocks: each name is in view only in its own block.
    let siblings = with_template(
        "  void m(boolean b) { if (b) { String t = \"a.topic\"; } else { String t = \"b.topic\"; template.send(t, \"v\"); } }",
    );
    assert_eq!(producers(&file("", &siblings)), vec!["b.topic"]);
    // A nested block declaring the name again while the outer one is in view: ambiguous.
    let nested = with_template(
        "  void m() { String t = \"a.topic\"; { String t = \"b.topic\"; template.send(t, \"v\"); } }",
    );
    assert!(producers(&file("", &nested)).is_empty());
}

#[test]
fn a_local_reassigned_later_names_nothing() {
    let code = with_template(
        "  void m(String other) { String t = \"a.topic\"; t = other; template.send(t, \"v\"); }",
    );
    assert!(producers(&file("", &code)).is_empty());
    let fixed = with_template("  void m() { String t = \"a.topic\"; template.send(t, \"v\"); }");
    assert_eq!(producers(&file("", &fixed)), vec!["a.topic"]);
}

#[test]
fn a_field_assigned_by_a_bare_name_names_nothing() {
    let code = HELPER_SEND.replace(
        "void send(String v) {",
        "void retarget(String t) { topic = t; }\n  void send(String v) {",
    );
    assert!(producers(&file("", &code)).is_empty());
}

#[test]
fn helpers_are_followed_two_deep_and_no_further() {
    let helpers = "
  @Autowired KafkaTemplate<Integer, String> template;
  String topic = \"deep.topic\";
  String norm(String t) { return t; }
  ProducerRecord<Integer, String> build(Integer k, String t) { return new ProducerRecord<>(t, k, \"v\"); }";
    let two = format!("{helpers}\n  void a() {{ template.send(build(1, norm(topic))); }}");
    assert_eq!(producers(&file("", &two)), vec!["deep.topic"]);
    let three = format!("{helpers}\n  void a() {{ template.send(build(1, norm(norm(topic)))); }}");
    assert!(producers(&file("", &three)).is_empty());
}

#[test]
fn a_send_in_a_constructor_follows_the_bean_rule() {
    let ctor = "  C(KafkaTemplate<String, String> out) { out.send(\"boot.topic\", \"up\"); }";
    assert_eq!(producers(&file("@Component\n", ctor)), vec!["boot.topic"]);
    assert!(producers(&file("//@Component\n", ctor)).is_empty());
}

#[test]
fn only_a_comment_that_is_all_annotations_disables_a_class() {
    let listener = "  @KafkaListener(topics = {\"orders\"})\n  public void on(String m) {}";
    // Prose that mentions a stereotype, or a live annotation the rule does not know, keeps the sites.
    for header in [
        "// see @Component for the old wiring\n",
        "/* the @Service was removed */\n",
        "//@Component\n@javax.inject.Named\n",
        "//@Component\n@MyCustomStereotype\n",
        "//@Component // kept for reference\n",
    ] {
        assert_eq!(
            consumers(&file(header, listener)),
            vec!["orders"],
            "{header:?}"
        );
    }
    // Several commented annotations on one line, with a Lombok annotation live: still disabled.
    for header in [
        "//@Configuration //@EnableKafka\n@Slf4j\n",
        "/* @Service(\"x\") */\n",
    ] {
        assert!(consumers(&file(header, listener)).is_empty(), "{header:?}");
    }
}

// ---- ticket 78: block scoping of locals, @Value in anonymous classes, the dead-letter cap ----

/// A local is the variable only where it is in scope: a same-named local of a sibling block, or
/// one declared after the call, does not hide the field.
#[test]
fn a_local_out_of_scope_does_not_hide_the_field() {
    let sibling = with_template(
        "  String topic = \"field.topic\";\n  void m(boolean b) { if (b) { String topic = \"other.topic\"; } else { template.send(topic, \"v\"); } }",
    );
    assert_eq!(
        producers(&file("", &sibling)),
        vec!["field.topic"],
        "sibling block"
    );
    let later = with_template(
        "  String topic = \"field.topic\";\n  void m() { template.send(topic, \"v\"); String topic = \"later.topic\"; }",
    );
    assert_eq!(
        producers(&file("", &later)),
        vec!["field.topic"],
        "declared after the call"
    );
    let loop_var = with_template(
        "  String topic = \"field.topic\";\n  void m(java.util.List<String> l) { for (String topic : l) { } template.send(topic, \"v\"); }",
    );
    assert_eq!(
        producers(&file("", &loop_var)),
        vec!["field.topic"],
        "after the loop"
    );
    // The cyclic local of an earlier ticket: `x` reads the field `y`, a later nested `y` is not it.
    let nested_later = with_template(
        "  String y = \"field.y\";\n  void m() { String x = y; template.send(x, \"v\"); { String y = x; } }",
    );
    assert_eq!(
        producers(&file("", &nested_later)),
        vec!["field.y"],
        "later nested local"
    );
}

/// Decoys: where the local is in scope it still hides the field, and a local that cannot be
/// pinned names nothing (never the field's value).
#[test]
fn a_local_in_scope_still_hides_the_field() {
    let own_block = with_template(
        "  String topic = \"field.topic\";\n  void m(boolean b) { if (b) { String topic = \"local.topic\"; template.send(topic, \"v\"); } }",
    );
    assert_eq!(
        producers(&file("", &own_block)),
        vec!["local.topic"],
        "own block"
    );
    let nested = with_template(
        "  String topic = \"field.topic\";\n  void m(String p) { String topic = p; { template.send(topic, \"v\"); } }",
    );
    assert!(
        producers(&file("", &nested)).is_empty(),
        "outer block local, no literal"
    );
    let param = with_template(
        "  String topic = \"field.topic\";\n  void m(String topic) { template.send(topic, \"v\"); }",
    );
    assert!(producers(&file("", &param)).is_empty(), "parameter");
    let loop_body = with_template(
        "  String topic = \"field.topic\";\n  void m(java.util.List<String> l) { for (String topic : l) { template.send(topic, \"v\"); } }",
    );
    assert!(producers(&file("", &loop_body)).is_empty(), "loop variable");
    let catch_param = with_template(
        "  String topic = \"field.topic\";\n  void m() { try { run(); } catch (RuntimeException topic) { template.send(topic, \"v\"); } }",
    );
    assert!(
        producers(&file("", &catch_param)).is_empty(),
        "catch parameter"
    );
}

#[test]
fn a_value_field_read_in_an_anonymous_class_of_a_field_initializer_is_found() {
    let code = with_template(
        "  @Value(\"${orders.topic}\") String topic;\n  Runnable r = new Runnable() { public void run() { template.send(topic, \"v\"); } };",
    );
    assert_eq!(producers(&file("", &code)), vec!["${orders.topic}"]);
}

#[test]
fn an_anonymous_class_member_that_shadows_the_value_field_names_nothing() {
    let own_field = with_template(
        "  @Value(\"${orders.topic}\") String topic;\n  Runnable r = new Runnable() { String topic = \"anon.topic\"; public void run() { template.send(topic, \"v\"); } };",
    );
    assert!(producers(&file("", &own_field)).is_empty(), "own field");
    let param = with_template(
        "  @Value(\"${orders.topic}\") String topic;\n  Consumer<String> c = new Consumer<String>() { public void accept(String topic) { template.send(topic, \"v\"); } };",
    );
    assert!(producers(&file("", &param)).is_empty(), "parameter");
    // A plain field of the outer class stays unread from an anonymous class.
    let plain = with_template(
        "  String topic = \"outer.topic\";\n  Runnable r = new Runnable() { public void run() { template.send(topic, \"v\"); } };",
    );
    assert!(producers(&file("", &plain)).is_empty(), "plain field");
}

fn recoverer_after(statements: usize) -> String {
    let filler: String = (0..statements)
        .map(|i| format!("    audit(\"s{i}\", {i});\n"))
        .collect();
    let body = format!(
        "  @Value(\"${{topics.dlt}}\") private String dlt;\n  @Autowired KafkaTemplate template;\n  public DeadLetterPublishingRecoverer recoverer() {{\n{filler}    return new DeadLetterPublishingRecoverer(template, (r, e) -> new TopicPartition(dlt, r.partition()));\n  }}"
    );
    file("@Configuration\n", &body)
}

/// The 4,096-node walk of a method for its recoverers stops silently no more: the file is counted
/// in `jvm_brokers_capped` (`IndexHealth::files_jvm_brokers_capped`).
#[test]
fn a_dead_letter_walk_cut_by_the_node_cap_is_counted() {
    let big = extract(&recoverer_after(1200));
    assert!(big.jvm_brokers_capped, "cut walk must be counted");
    assert!(
        big.producers.is_empty(),
        "the destination past the cap is not claimed"
    );
    let small = extract(&recoverer_after(20));
    assert!(
        !small.jvm_brokers_capped,
        "a walk that finishes is not counted"
    );
    assert_eq!(
        small
            .producers
            .iter()
            .map(|(_, t)| t.to_string())
            .collect::<Vec<_>>(),
        vec!["${topics.dlt}"]
    );
}

/// Hostile shapes: a file at the size guard whose one method redeclares a field's name in
/// thousands of sibling blocks, and blocks nested to the depth guard on a 2 MB stack. Both
/// finish in bounded time and never name the field's value for a shadowed read.
#[test]
fn hostile_scope_shapes_stay_bounded() {
    let blocks: String = (0..12_300)
        .map(|_| "    { String topic = \"local.x\"; }\n".to_string())
        .collect();
    let body = with_template(&format!(
        "  String topic = \"field.topic\";\n  void m() {{\n    template.send(topic, \"v\");\n{blocks}  }}"
    ));
    let code = file("", &body);
    assert!(code.len() > 380_000, "probe is {} bytes", code.len());
    let started = std::time::Instant::now();
    let found = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || producers(&code))
        .unwrap()
        .join()
        .unwrap();
    assert!(
        started.elapsed() < std::time::Duration::from_secs(20),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(found, vec!["field.topic"]);

    let depth = 55;
    let open = "{ ".repeat(depth);
    let close = "} ".repeat(depth);
    let nested = with_template(&format!(
        "  String topic = \"field.topic\";\n  void m() {{ template.send(topic, \"w\"); {open} String topic = \"deep.local\"; template.send(topic, \"v\"); {close} }}"
    ));
    let code = file("", &nested);
    let found = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || producers(&code))
        .unwrap()
        .join()
        .unwrap();
    assert_eq!(found, vec!["field.topic"]);
}

const VALUE_T: &str = "  @Value(\"${orders.topic}\") String topic;\n";

/// Review round 1, item 1: a parameter, local or lambda parameter around the anonymous class
/// hides the outer `@Value` field from the class's members.
#[test]
fn a_name_the_enclosing_method_or_lambda_declares_hides_the_value_field_from_an_anonymous_class() {
    let param = with_template(&format!(
        "{VALUE_T}  void m(final String topic) {{ Runnable r = new Runnable() {{ public void run() {{ template.send(topic, \"v\"); }} }}; }}"
    ));
    assert!(producers(&file("", &param)).is_empty(), "method parameter");
    let local = with_template(&format!(
        "{VALUE_T}  void m() {{ final String topic = \"local.topic\"; Runnable r = new Runnable() {{ public void run() {{ template.send(topic, \"v\"); }} }}; }}"
    ));
    assert_eq!(
        producers(&file("", &local)),
        vec!["local.topic"],
        "method local, never the field"
    );
    let lambda = with_template(&format!(
        "{VALUE_T}  java.util.function.Consumer<String> c = topic -> new Thread(new Runnable() {{ public void run() {{ template.send(topic, \"v\"); }} }}).start();"
    ));
    assert!(producers(&file("", &lambda)).is_empty(), "lambda parameter");
    let ctor = with_template(&format!(
        "{VALUE_T}  C(String topic) {{ Runnable r = new Runnable() {{ public void run() {{ template.send(topic, \"v\"); }} }}; }}"
    ));
    assert!(
        producers(&file("", &ctor)).is_empty(),
        "constructor parameter"
    );
    // Decoys: a name the enclosing method does not declare, or declares after the class, is the field.
    let other = with_template(&format!(
        "{VALUE_T}  void m(String other) {{ Runnable r = new Runnable() {{ public void run() {{ template.send(topic, \"v\"); }} }}; }}"
    ));
    // The outer method and the anonymous class's member both carry the site.
    assert_eq!(
        producers(&file("", &other)),
        vec!["${orders.topic}", "${orders.topic}"],
        "unrelated parameter"
    );
    let after = with_template(&format!(
        "{VALUE_T}  void m() {{ Runnable r = new Runnable() {{ public void run() {{ template.send(topic, \"v\"); }} }}; String topic = \"later\"; }}"
    ));
    assert_eq!(
        producers(&file("", &after)),
        vec!["${orders.topic}", "${orders.topic}"],
        "declared after the class"
    );
}

/// Review round 1, item 2: a local declared in one `case` group is in scope in the next.
#[test]
fn a_local_of_an_earlier_switch_group_is_in_scope_in_a_later_one() {
    let code = with_template(
        "  @Value(\"${orders.topic}\") String t;\n  void m(int k) { switch (k) { case 1: String t = \"a\"; break; case 2: t = \"b\"; template.send(t, \"v\"); } }",
    );
    assert!(producers(&file("", &code)).is_empty(), "later group");
    // Decoy: a local of a block inside one group does not reach the next group.
    let block = with_template(
        "  @Value(\"${orders.topic}\") String t;\n  void m(int k) { switch (k) { case 1: { String t = \"a\"; break; } case 2: template.send(t, \"v\"); } }",
    );
    assert_eq!(
        producers(&file("", &block)),
        vec!["${orders.topic}"],
        "block in a group"
    );
}

/// Review round 1, item 3: a pattern variable is scoped to its block, not to the `for` it sits in.
#[test]
fn a_pattern_variable_of_a_for_condition_hides_the_field_after_the_loop() {
    let code = with_template(
        "  String s = \"field.s\";\n  void m(Object o) { for (; !(o instanceof String s); ) { break; } template.send(s, \"v\"); }",
    );
    assert!(producers(&file("", &code)).is_empty(), "after the loop");
    // Decoy: the same name in another method is not in view.
    let other = with_template(
        "  String s = \"field.s\";\n  void a(Object o) { if (o instanceof String s) { } }\n  void m() { template.send(s, \"v\"); }",
    );
    assert_eq!(
        producers(&file("", &other)),
        vec!["field.s"],
        "other method"
    );
}

/// Review round 1, item 4: only a cut method that mentions the recoverer is counted.
#[test]
fn a_big_method_without_a_recoverer_is_not_counted_as_a_cut_search() {
    let filler: String = (0..1200)
        .map(|i| format!("    audit(\"s{i}\", {i});\n"))
        .collect();
    let body = format!(
        "  @Autowired KafkaTemplate template;\n  void big() {{\n{filler}  }}\n  public DeadLetterPublishingRecoverer recoverer() {{ return new DeadLetterPublishingRecoverer(template); }}"
    );
    let fi = extract(&file("@Configuration\n", &body));
    assert!(!fi.jvm_brokers_capped);
}

/// Many anonymous classes in one method read their enclosing method's facts once, not each.
#[test]
fn many_anonymous_classes_in_one_method_stay_bounded() {
    let anon: String = (0..1500)
        .map(|_| "    new Runnable() { public void run() { template.send(topic, \"v\"); } };\n")
        .collect();
    let body = with_template(&format!("{VALUE_T}  void m(String other) {{\n{anon}  }}"));
    let started = std::time::Instant::now();
    let found = producers(&file("", &body));
    assert_eq!(found.len(), 1501);
    assert!(found.iter().all(|t| t == "${orders.topic}"));
    assert!(
        started.elapsed() < std::time::Duration::from_secs(20),
        "{:?}",
        started.elapsed()
    );
}
