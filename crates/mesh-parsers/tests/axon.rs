//! Axon Framework (9.0 T27) through the real dispatch (`PolyglotIndexer`): class-name commands
//! and events in Java and Kotlin, with the look-alikes that must register nothing.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use mesh_core::{
    Broker, ContractGraph, FlowBounds, FlowDirection, FlowEntry, FlowStepKind, NodeKind,
};
use mesh_parsers::languages::{PolyglotIndexer, MAX_INPROC_SITES_PER_FILE};
use mesh_parsers::FileIndex;
use std::path::Path;

fn extract(file: &str, code: &str) -> FileIndex {
    let fi = PolyglotIndexer::extract(Path::new(file), code, 0);
    assert!(!fi.parse_failed, "{file} must parse");
    fi
}

/// `(role, topic, owner node first line)` of every producer and consumer, sorted by line.
fn sites(fi: &FileIndex) -> Vec<(usize, char, String)> {
    let mut out: Vec<_> = fi
        .producers
        .iter()
        .map(|(i, t)| (fi.nodes[*i].line_start, 'P', t.to_string()))
        .chain(
            fi.consumers
                .iter()
                .map(|(i, t)| (fi.nodes[*i].line_start, 'C', t.to_string())),
        )
        .collect();
    out.sort();
    out
}

fn s(line: usize, role: char, name: &str) -> (usize, char, String) {
    (line, role, name.to_string())
}

fn all_in_proc(fi: &FileIndex) -> bool {
    (0..fi.producers.len()).all(|i| fi.producer_brokers.contains(&(i, Broker::InProc)))
        && (0..fi.consumers.len()).all(|i| fi.consumer_brokers.contains(&(i, Broker::InProc)))
}

const KOTLIN_AGGREGATE: &str = r#"package com.shop.order

import org.axonframework.commandhandling.CommandHandler
import org.axonframework.eventsourcing.EventSourcingHandler
import org.axonframework.modelling.command.AggregateLifecycle.apply

internal class Order {
    constructor()

    @CommandHandler
    constructor(command: CreateOrderCommand) {
        apply(OrderCreatedEvent(command.id))
    }

    @CommandHandler
    fun ship(command: ShipOrderCommand) {
        if (state == State.NEW) {
            apply(Order.ShippedEvent(command.id))
        } else {
            val rejected = OrderRejectedEvent(command.id)
            apply(rejected)
        }
    }

    @EventSourcingHandler
    fun on(event: OrderCreatedEvent) {
        this.apply { id = event.id }
        apply { state = State.NEW }
    }

    @EventSourcingHandler(payloadType = ShippedEvent::class)
    fun onShipped(message: Any) {
    }
}
"#;

#[test]
fn kotlin_aggregate_handlers_and_apply() {
    let fi = extract("src/main/kotlin/com/shop/order/Order.kt", KOTLIN_AGGREGATE);
    assert_eq!(
        sites(&fi),
        vec![
            s(10, 'C', "CreateOrderCommand"),
            s(12, 'P', "OrderCreatedEvent"),
            s(15, 'C', "ShipOrderCommand"),
            s(18, 'P', "ShippedEvent"),
            s(21, 'P', "OrderRejectedEvent"),
            s(25, 'C', "OrderCreatedEvent"),
            s(31, 'C', "ShippedEvent"),
        ]
    );
    assert!(all_in_proc(&fi));
    // A method consumer is the method's own node, a constructor gets a node of its own.
    let owner = |topic: &str| {
        let (i, _) = fi.consumers.iter().find(|(_, t)| t == topic).unwrap();
        (fi.nodes[*i].name.to_string(), fi.nodes[*i].kind)
    };
    assert_eq!(
        owner("ShipOrderCommand"),
        ("ship".to_string(), NodeKind::ServiceClass)
    );
    assert_eq!(
        owner("CreateOrderCommand"),
        ("CreateOrderCommand".to_string(), NodeKind::EventStream)
    );
}

const KOTLIN_SENDERS: &str = r#"package com.shop.web

import org.axonframework.commandhandling.gateway.CommandGateway
import org.axonframework.eventhandling.EventBus
import org.axonframework.eventhandling.GenericEventMessage.asEventMessage
import org.axonframework.eventhandling.saga.SagaEventHandler as OnSaga
import org.axonframework.queryhandling.QueryGateway
import org.axonframework.queryhandling.QueryHandler

class Web(private val commandGateway: CommandGateway, private val eventBus: EventBus) {
    @Autowired
    lateinit var queryGateway: QueryGateway

    fun create(request: Dto) = commandGateway.send<Any>(CreateCustomerCommand(request.name))

    fun deliver(id: String) {
        val command = DeliverCommand(id)
        queryGateway.subscriptionQuery(FindQuery(id)).use {
            val result: String? = commandGateway.sendAndWait(command)
        }
        this.commandGateway.send(command, LoggingCallback.INSTANCE)
        eventBus.publish(asEventMessage<Any>(CourierNotFoundEvent(id)))
        eventBus.publish(asEventMessage(PlainEvent(id)))
        commandGateway.sendAndWait<String>(ParkCommand(id))
    }

    fun typed(command: TypedCommand) {
        commandGateway.send(command)
    }

    fun unknown(command: Any, others: List<X>) {
        commandGateway.send(command)
        commandGateway.send(build(1))
        commandGateway.send(factory.make())
        queryGateway.send(AQuery())
        val later = makeIt()
        commandGateway.send(later)
        others.forEach { command -> commandGateway.send(command) }
        others.forEach { commandGateway.send(it) }
    }

    fun reassigned() {
        var next = FirstCommand()
        next = pick()
        commandGateway.send(next)
    }

    fun otherFunction() {
        commandGateway.send(command)
    }

    @OnSaga(associationProperty = "id")
    fun on(event: EventMessage<SagaStartedEvent>) {
    }

    @QueryHandler
    fun answer(query: FindQuery): String = ""

    @CommandHandler
    fun unimported(command: NotAxonCommand) {
    }
}
"#;

#[test]
fn kotlin_gateways_event_bus_and_argument_resolution() {
    let fi = extract("src/main/kotlin/com/shop/web/Web.kt", KOTLIN_SENDERS);
    assert_eq!(
        sites(&fi),
        vec![
            s(14, 'P', "CreateCustomerCommand"),
            s(19, 'P', "DeliverCommand"),
            s(21, 'P', "DeliverCommand"),
            s(22, 'P', "CourierNotFoundEvent"),
            s(23, 'P', "PlainEvent"),
            s(24, 'P', "ParkCommand"),
            s(28, 'P', "TypedCommand"),
            s(52, 'C', "SagaStartedEvent"),
        ]
    );
    assert!(all_in_proc(&fi));
}

#[test]
fn kotlin_look_alikes_register_nothing() {
    // Spring's listener, the Kotlin scope function, a home-made apply and gateway: no Axon import.
    let none = extract(
        "src/main/kotlin/p/Spring.kt",
        r#"package p
import org.springframework.context.event.EventListener

class CommandGateway { fun send(c: Any) {} }

class S(private val commandGateway: CommandGateway) {
    @CommandHandler
    fun handle(c: CreateCommand) {
        apply(CreatedEvent())
        commandGateway.send(CreateCommand())
        StringBuilder().apply { append("x") }
    }
}
"#,
    );
    assert!(sites(&none).is_empty(), "{:?}", sites(&none));

    // Axon is imported, but each name resolves elsewhere: another library's `EventHandler`
    // beats the wildcard, a foreign gateway, an `apply` that is not Axon's.
    let mixed = extract(
        "src/main/kotlin/p/Mixed.kt",
        r#"package p
import org.axonframework.eventhandling.*
import org.axonframework.commandhandling.CommandBus
import com.acme.bus.EventHandler
import com.acme.CommandGateway
import com.acme.apply

class S(private val commandGateway: CommandGateway) {
    @EventHandler
    fun on(e: AcmeEvent) {
        apply(CreatedEvent())
        commandGateway.send(CreateCommand())
    }
}
"#,
    );
    assert!(sites(&mixed).is_empty(), "{:?}", sites(&mixed));

    // A function of the file named `apply` shadows the imported one.
    let shadowed = extract(
        "src/main/kotlin/p/Shadow.kt",
        r#"package p
import org.axonframework.modelling.command.AggregateLifecycle.apply

class S {
    fun apply(e: CreatedEvent) {}
    fun run() { apply(CreatedEvent()) }
}
"#,
    );
    assert!(sites(&shadowed).is_empty(), "{:?}", sites(&shadowed));
}

#[test]
fn kotlin_wildcard_extension_and_qualified_forms() {
    let fi = extract(
        "src/main/kotlin/p/W.kt",
        r#"package p
import org.axonframework.eventhandling.*
import org.axonframework.extensions.kotlin.aggregate.apply as applyEvent
import org.axonframework.modelling.command.AggregateLifecycle

class W {
    @EventHandler
    fun on(event: Wild?) {
        applyEvent(FromExtension())
        AggregateLifecycle.apply(FromLifecycle())
    }

    @org.axonframework.commandhandling.CommandHandler(commandName = "legacy.name")
    fun named(command: NamedCommand) {}

    @org.axonframework.commandhandling.CommandHandler
    fun qualified(command: Qualified.Inner) {}

    @EventHandler
    fun <T> generic(event: T) {}

    @EventHandler
    fun any(event: Any) {}
}
"#,
    );
    assert_eq!(
        sites(&fi),
        vec![
            s(7, 'C', "Wild"),
            s(9, 'P', "FromExtension"),
            s(10, 'P', "FromLifecycle"),
            s(16, 'C', "Inner"),
        ]
    );
}

#[test]
fn java_handlers_apply_and_gateways() {
    let fi = extract(
        "src/main/java/p/Order.java",
        r#"package p;

import org.axonframework.commandhandling.CommandHandler;
import org.axonframework.commandhandling.gateway.CommandGateway;
import org.axonframework.eventhandling.*;
import org.axonframework.eventsourcing.EventSourcingHandler;
import static org.axonframework.modelling.command.AggregateLifecycle.apply;

public class Order {
    private CommandGateway commandGateway;
    private final org.axonframework.eventhandling.gateway.EventGateway events;

    @CommandHandler
    public Order(CreateOrderCommand command) {
        apply(new OrderCreatedEvent(command.id()));
    }

    @CommandHandler
    public void handle(ShipOrderCommand command) {
        var shipped = new ShippedEvent();
        apply(shipped);
        events.publish(shipped);
        this.commandGateway.sendAndWait(new NotifyCommand());
        commandGateway.send(GenericCommandMessage.asCommandMessage(new WrappedCommand()));
        Object boxed = new BoxedCommand();
        commandGateway.send(boxed);
        Object opaque = load();
        commandGateway.send(opaque);
        commandGateway.send(Builder.create().build());
        run(x -> commandGateway.send(x));
    }

    public void forward(ForwardCommand incoming) {
        commandGateway.send(incoming);
    }

    @EventSourcingHandler
    public void on(OrderCreatedEvent event) {}

    @EventHandler(payloadType = ShippedEvent.class)
    public void any(Object event) {}
}
"#,
    );
    assert_eq!(
        sites(&fi),
        vec![
            s(13, 'C', "CreateOrderCommand"),
            s(15, 'P', "OrderCreatedEvent"),
            s(18, 'C', "ShipOrderCommand"),
            s(21, 'P', "ShippedEvent"),
            s(22, 'P', "ShippedEvent"),
            s(23, 'P', "NotifyCommand"),
            s(24, 'P', "WrappedCommand"),
            s(26, 'P', "BoxedCommand"),
            s(34, 'P', "ForwardCommand"),
            s(37, 'C', "OrderCreatedEvent"),
            s(40, 'C', "ShippedEvent"),
        ]
    );
    assert!(all_in_proc(&fi));
}

#[test]
fn java_look_alikes_register_nothing() {
    let spring = extract(
        "src/main/java/p/S.java",
        r#"package p;
import org.springframework.context.event.EventListener;
import static com.acme.Lists.apply;

public class S {
    private CommandGateway commandGateway;

    @CommandHandler
    public void handle(CreateCommand c) {
        apply(new CreatedEvent());
        commandGateway.send(new CreateCommand());
    }
}
"#,
    );
    assert!(sites(&spring).is_empty(), "{:?}", sites(&spring));

    let mixed = extract(
        "src/main/java/p/M.java",
        r#"package p;
import org.axonframework.queryhandling.QueryGateway;
import org.axonframework.queryhandling.QueryHandler;
import org.axonframework.modelling.command.AggregateLifecycle;
import com.acme.CommandGateway;
import com.acme.EventHandler;

public class M {
    private CommandGateway commandGateway;
    private QueryGateway queryGateway;

    @EventHandler
    public void on(AcmeEvent e) {
        apply(new CreatedEvent());
        commandGateway.send(new CreateCommand());
        queryGateway.send(new FindQuery());
    }

    @QueryHandler
    public String answer(FindQuery q) { return ""; }
}
"#,
    );
    assert!(sites(&mixed).is_empty(), "{:?}", sites(&mixed));

    // One name, two types in the file: which one a call means is not known.
    let ambiguous = extract(
        "src/main/java/p/A.java",
        r#"package p;
import org.axonframework.commandhandling.gateway.CommandGateway;

public class A {
    private CommandGateway gateway;
    void other(com.acme.Mailer gateway) { gateway.send(new Mail()); }
}
"#,
    );
    assert!(sites(&ambiguous).is_empty(), "{:?}", sites(&ambiguous));
}

#[test]
fn a_command_chain_joins_across_kotlin_and_java() {
    let mut graph = ContractGraph::new();
    for (file, code) in [
        ("order/Order.kt", KOTLIN_AGGREGATE),
        (
            "web/Api.java",
            "package web;\nimport org.axonframework.commandhandling.gateway.CommandGateway;\n\
             public class Api {\n  CommandGateway gateway;\n  void post() {\n    \
             gateway.send(new CreateOrderCommand());\n  }\n}\n",
        ),
    ] {
        PolyglotIndexer::index_file(Path::new(file), code, 0, &mut graph);
    }
    graph.reconcile_edges();
    let steps = |topic: &str, direction: FlowDirection| {
        let trace = graph.trace_flow(
            FlowEntry::Topic(topic),
            direction,
            FlowBounds::default(),
            &|_| false,
        );
        let mut out: Vec<(String, usize)> = trace
            .hops
            .iter()
            .flat_map(|h| h.steps.iter())
            .filter(|st| matches!(st.kind, FlowStepKind::Produce | FlowStepKind::Consume))
            .map(|st| {
                let file = st.node.file_path.to_string_lossy().into_owned();
                (file, st.node.line_start)
            })
            .collect();
        out.sort();
        out.dedup();
        out
    };
    // Backwards, the Kotlin command handler is fed by the Java send.
    let reverse = steps("CreateOrderCommand", FlowDirection::Reverse);
    assert!(
        reverse.contains(&("web/Api.java".to_string(), 6)),
        "{reverse:?}"
    );
    // Forwards, the constructor handler reaches its `apply` and the sourcing handler of it.
    let forward = steps("CreateOrderCommand", FlowDirection::Forward);
    for line in [10, 12, 25] {
        assert!(
            forward.contains(&("order/Order.kt".to_string(), line)),
            "{line} in {forward:?}"
        );
    }
}

#[test]
fn a_hostile_call_chain_is_read_in_linear_time() {
    let mut code = String::from(
        "package p\nimport org.axonframework.modelling.command.AggregateLifecycle.apply\n\
         fun f() {\n  a\n",
    );
    for _ in 0..20_000 {
        code.push_str("    .send(b)\n");
    }
    code.push_str("  apply(Real())\n}\n");
    let started = std::time::Instant::now();
    let fi = extract("src/Chain.kt", &code);
    assert_eq!(fi.producers.len(), 1);
    assert!(started.elapsed().as_secs() < 30, "{:?}", started.elapsed());
}

#[test]
fn a_file_past_the_site_cap_is_cut_and_flagged() {
    let mut code = String::from("package p\nimport org.axonframework.eventhandling.EventHandler\n");
    code.push_str("class L {\n");
    for i in 0..MAX_INPROC_SITES_PER_FILE + 5 {
        code.push_str(&format!("  @EventHandler fun h{i}(e: E{i}) {{}}\n"));
    }
    code.push_str("}\n");
    let fi = extract("src/L.kt", &code);
    assert_eq!(fi.consumers.len(), MAX_INPROC_SITES_PER_FILE);
    assert!(fi.inproc_capped);
}

#[test]
fn a_container_variable_names_no_message() {
    let code = r#"package p;
import org.axonframework.commandhandling.gateway.CommandGateway;
class Batch {
    CommandGateway gateway;
    void go() {
        java.util.List<PayOrder> batch = null;
        gateway.send(batch);
        gateway.send(new java.util.ArrayList<>());
        Optional<PayOrder> maybe = null;
        gateway.send(maybe);
        PayOrder single = null;
        gateway.send(single);
    }
}
"#;
    assert_eq!(
        sites(&extract("Batch.java", code)),
        vec![s(12, 'P', "PayOrder")]
    );
}
