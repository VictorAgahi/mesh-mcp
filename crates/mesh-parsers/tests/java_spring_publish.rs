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
        "String y = \"field\";\n  void m() { String x = y; template.send(x, \"v\"); { String y = x; } }",
        "void m() { String a = a; template.send(a, \"v\"); }",
        "void m() { String x = y; String y = x; template.send(x, \"v\"); }",
    ] {
        assert!(producers(&file("", &with_template(members))).is_empty(), "{members}");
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
fn a_local_declared_twice_in_a_method_names_nothing() {
    let code = with_template(
        "  void m(boolean b) { if (b) { String t = \"a.topic\"; } else { String t = \"b.topic\"; template.send(t, \"v\"); } }",
    );
    assert!(producers(&file("", &code)).is_empty());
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
