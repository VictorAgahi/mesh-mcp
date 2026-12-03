//! MediatR notifications in C# (9.0 T29) through the real dispatch (`PolyglotIndexer`). Sites a
//! file binds itself are registered at extraction; the others wait for the C# project
//! (`FileIndex::link_mediatr`). Expected rows are literals.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use mesh_core::{Broker, MediatrFile, MediatrTable};
use mesh_parsers::languages::{PolyglotIndexer, MAX_CS_BROKER_SITES_PER_FILE};
use mesh_parsers::FileIndex;
use std::path::Path;

const FILE: &str = "/w/Svc/App.cs";

fn extract(code: &str) -> FileIndex {
    let fi = PolyglotIndexer::extract(Path::new(FILE), code, 0);
    assert!(!fi.parse_failed, "must parse");
    fi
}

/// `(role, broker, event, owner or producer node line, heuristic)`, sorted.
fn sites(fi: &FileIndex) -> Vec<(char, String, String, usize, bool)> {
    let row = |role: char, brokers: &[(usize, Broker)], i: usize, node: usize, topic: &str| {
        let broker = brokers
            .iter()
            .find(|(j, _)| *j == i)
            .map_or("?", |(_, b)| b.slug());
        (
            role,
            broker.to_string(),
            topic.to_string(),
            fi.nodes[node].line_start,
            fi.heuristic_topic_nodes.contains(&node),
        )
    };
    let mut out: Vec<_> = fi
        .producers
        .iter()
        .enumerate()
        .map(|(i, (n, t))| row('P', &fi.producer_brokers, i, *n, t))
        .chain(
            fi.consumers
                .iter()
                .enumerate()
                .map(|(i, (n, t))| row('C', &fi.consumer_brokers, i, *n, t)),
        )
        .collect();
    out.sort();
    out
}

fn s(role: char, event: &str, line: usize) -> (char, String, String, usize, bool) {
    (role, "inproc".to_string(), event.to_string(), line, false)
}

fn heuristic(event: &str, line: usize) -> (char, String, String, usize, bool) {
    ('P', "inproc".to_string(), event.to_string(), line, true)
}

/// The sites of `code` in a project with these facts (`None`: no `.csproj` at all).
fn in_project(
    code: &str,
    project: Option<(bool, bool)>,
) -> Vec<(char, String, String, usize, bool)> {
    let mut fi = extract(code);
    let mut table = MediatrTable::default();
    if let Some((reference, global_using)) = project {
        table.set_file(
            Path::new("/w/Svc/Svc.csproj"),
            Some(MediatrFile::Project {
                reference,
                global_using,
                repo: 0,
            }),
        );
    }
    table.rebuild();
    fi.link_mediatr(&table, Path::new(FILE));
    sites(&fi)
}

const HANDLERS: &str = r#"using MediatR;
namespace Svc;
public class Many : INotificationHandler<OrderPlaced>, INotificationHandler<Contracts.OrderPaid>
{
    public Task Handle(OrderPlaced n, CancellationToken ct) => Task.CompletedTask;
    public Task Handle(Contracts.OrderPaid n, CancellationToken ct) => Task.CompletedTask;
}
public class Sync : NotificationHandler<OrderShipped>
{
    protected override void Handle(OrderShipped n) { }
}
public record Qualified : MediatR.INotificationHandler<OrderLost>;
"#;

#[test]
fn handlers_consume_each_event_at_its_handle_method() {
    assert_eq!(
        sites(&extract(HANDLERS)),
        vec![
            s('C', "OrderLost", 12),
            s('C', "OrderPaid", 6),
            s('C', "OrderPlaced", 5),
            s('C', "OrderShipped", 10),
        ]
    );
}

#[test]
fn catch_all_generic_and_request_handlers_name_no_event() {
    let code = r#"using MediatR;
public class A : INotificationHandler<INotification> { }
public class B<T> : INotificationHandler<T> { }
public class C : INotificationHandler<Wrapped<OrderPlaced>> { }
public class D : INotificationHandler<IDomainEvent> { }
public class E : IRequestHandler<GetOrder, Order> { }
public class F
{
    private readonly IMediator _mediator;
    private readonly ISender _sender;
    public async Task Run() { await _mediator.Send(new GetOrder()); await _sender.Publish(new X()); }
}
"#;
    assert!(sites(&extract(code)).is_empty());
}

#[test]
fn publish_reads_a_new_expression_a_type_argument_and_a_variable_of_the_method() {
    let code = r#"using MediatR;
public class Svc(IPublisher primary)
{
    private readonly IMediator _mediator;
    public async Task Run(OrderPaid paid, Mediator concrete)
    {
        await primary.Publish(new OrderPlaced(1));
        await _mediator.Publish<OrderShipped>(Build());
        await this._mediator.Publish(paid);
        var built = new OrderLost { Id = 1 };
        await concrete.Publish(built);
        OrderFound typed = Load();
        await _mediator?.Publish(typed);
    }
}
"#;
    assert_eq!(
        sites(&extract(code)),
        vec![
            s('P', "OrderFound", 13),
            s('P', "OrderLost", 11),
            s('P', "OrderPaid", 9),
            s('P', "OrderPlaced", 7),
            s('P', "OrderShipped", 8),
        ]
    );
}

#[test]
fn publish_never_guesses_the_event() {
    let code = r#"using MediatR;
public class Svc
{
    private readonly IMediator _mediator;
    private OrderPlaced _field;
    public async Task Run<T>(INotification any, object o, DomainEvent domain, T generic)
    {
        await _mediator.Publish(any);
        await _mediator.Publish(o);
        await _mediator.Publish(domain);
        await _mediator.Publish(generic);
        await _mediator.Publish<T>(generic);
        await _mediator.Publish<INotification>(any);
        await _mediator.Publish(_field);
        await _mediator.Publish(OrderPlaced.Of(1));
        var made = Make();
        await _mediator.Publish(made);
        foreach (var each in Events()) { await _mediator.Publish(each); }
        await _mediator.Publish(undeclared);
    }
}
"#;
    assert!(sites(&extract(code)).is_empty());
}

#[test]
fn publish_on_another_receiver_is_not_mediatr() {
    let code = r#"using MediatR;
using MassTransit;
public class Svc
{
    private readonly IEventBus _bus;
    private readonly IPublishEndpoint _endpoint;
    private readonly Thing _mediator;
    public async Task Run()
    {
        await _bus.Publish(new A());
        await _endpoint.Publish(new B());
        await _mediator.Publish(new C());
        await mystery.Publish(new D());
    }
}
"#;
    // MassTransit's publish stays MassTransit's (no bus named here, so no broker).
    assert_eq!(
        sites(&extract(code)),
        vec![('P', "?".to_string(), "B".to_string(), 11, false)]
    );
}

#[test]
fn the_same_names_from_another_namespace_are_not_mediatr() {
    for header in [
        "using Mediator;",
        "using MassTransit.Mediator;",
        "using Acme.Bus;",
    ] {
        let code = format!(
            "{header}\npublic class H : INotificationHandler<OrderPlaced> {{ }}\npublic class S {{ IPublisher p; void M() {{ p.Publish(new OrderPaid()); }} }}\n"
        );
        // No global using: the project only references the package.
        assert!(
            in_project(&code, Some((true, false))).is_empty(),
            "{header}"
        );
    }
    let qualified = "using MediatR;\npublic class H : Mediator.INotificationHandler<A> { }\npublic class S { Mediator.IPublisher p; void M() { p.Publish(new B()); } }\n";
    assert!(sites(&extract(qualified)).is_empty());
    // A type of the file hides MediatR's.
    let hidden = "using MediatR;\ninterface IPublisher { }\ninterface INotificationHandler<T> { }\npublic class H : INotificationHandler<A> { }\npublic class S { IPublisher p; void M() { p.Publish(new B()); } }\n";
    assert!(sites(&extract(hidden)).is_empty());
}

#[test]
fn a_file_without_a_using_waits_for_the_projects_global_using() {
    let code = r#"namespace Svc;
public class H : INotificationHandler<OrderPlaced>
{
    public Task Handle(OrderPlaced n, CancellationToken ct) => Task.CompletedTask;
}
public class S(IMediator mediator) { void M() { mediator.Publish(new OrderPaid()); } }
"#;
    let fi = extract(code);
    assert!(sites(&fi).is_empty(), "nothing before the project is known");
    assert_eq!(fi.mediatr.sites.len(), 2);
    assert_eq!(
        in_project(code, Some((false, true))),
        vec![s('C', "OrderPlaced", 4), s('P', "OrderPaid", 6)]
    );
    // A package reference alone puts no MediatR name in scope, and no project binds nothing.
    assert!(in_project(code, Some((true, false))).is_empty());
    assert!(in_project(code, None).is_empty());
    // The sites are consumed by the first link.
    let mut again = extract(code);
    let table = MediatrTable::default();
    again.link_mediatr(&table, Path::new(FILE));
    assert!(again.mediatr.sites.is_empty());
}

#[test]
fn add_domain_event_is_a_heuristic_producer_of_a_project_that_uses_mediatr() {
    let code = r#"namespace Svc;
public class Order : Aggregate
{
    public void Place(Order other)
    {
        AddDomainEvent(new OrderPlaced(this));
        var @event = new OrderPaid(1);
        other.AddDomainEvent(@event);
        this.AddDomainEvents(new OrderShipped());
        AddDomainEvent(Factory.Create());
        AddDomainEvent(other.Pending);
        RemoveDomainEvent(new OrderLost());
    }
}
"#;
    assert_eq!(
        in_project(code, Some((true, false))),
        vec![
            heuristic("OrderPaid", 8),
            heuristic("OrderPlaced", 6),
            heuristic("OrderShipped", 9),
        ]
    );
    assert!(in_project(code, Some((false, false))).is_empty());
    assert!(in_project(code, None).is_empty());
    // The file importing MediatR is enough.
    let imported = format!("using MediatR;\n{code}");
    assert_eq!(sites(&extract(&imported)).len(), 3);
}

#[test]
fn a_global_using_file_is_recorded() {
    for code in [
        "global using MediatR;\n",
        "global using System;\nglobal  using global::MediatR;\n",
    ] {
        assert!(extract(code).mediatr.global_using, "{code}");
    }
    for code in [
        "using MediatR;\n",
        "global using MediatR.Pipeline;\n",
        "global using Mediator;\n",
        "// global using MediatR;\n",
    ] {
        assert!(!extract(code).mediatr.global_using, "{code}");
    }
}

#[test]
fn sites_past_the_per_file_cap_are_dropped_and_flagged() {
    let calls =
        "        AddDomainEvent(new OrderPlaced());\n".repeat(MAX_CS_BROKER_SITES_PER_FILE + 5);
    let code =
        format!("using MediatR;\npublic class A\n{{\n    void M()\n    {{\n{calls}    }}\n}}\n");
    let fi = extract(&code);
    assert!(fi.cs_brokers_capped);
    assert_eq!(fi.producers.len(), MAX_CS_BROKER_SITES_PER_FILE);
}

#[test]
fn a_using_alias_is_never_taken_for_the_event_name() {
    let code = r#"using MediatR;
using Ev = Acme.Events.Renamed;
class A : INotificationHandler<Ev>
{
    private readonly IMediator _mediator;
    public Task Handle(Ev e, CancellationToken t) => Task.CompletedTask;
    public async Task Go()
    {
        await _mediator.Publish(new Ev());
        var held = new Ev();
        await _mediator.Publish(held);
        await _mediator.Publish(new Plain());
    }
}
"#;
    assert_eq!(sites(&extract(code)), vec![s('P', "Plain", 12)]);
}

const AGGREGATE: &str = "namespace Svc;\npublic class Order\n{\n    public void Place() { AddDomainEvent(new OrderPlaced()); }\n}\n";

/// The sites of `AGGREGATE` (repo 0, no manifest at all) when `other` is another source file:
/// `(path, code, repo)`.
fn beside(other: &[(&str, &str, u16)]) -> Vec<(char, String, String, usize, bool)> {
    let mut table = MediatrTable::default();
    for (path, code, repo) in other {
        let fi = PolyglotIndexer::extract(Path::new(path), code, *repo);
        table.set_file(Path::new(path), MediatrFile::from_source(&fi.mediatr));
    }
    table.rebuild();
    let mut fi = extract(AGGREGATE);
    fi.link_mediatr(&table, Path::new(FILE));
    sites(&fi)
}

const NOTIFY: &str = "using MediatR;\npublic class H : INotificationHandler<OrderPaid> { }\n";

#[test]
fn a_notification_handler_in_the_repository_binds_the_convention_without_a_manifest() {
    // The manifest (a props file above the repository) is not indexed: the handler is the evidence.
    assert_eq!(
        beside(&[("/w/Svc/App/H.cs", NOTIFY, 0)]),
        vec![heuristic("OrderPlaced", 4)]
    );
    // Qualified name, no `using`.
    let qualified = "public class H : MediatR.INotificationHandler<OrderPaid> { }\n";
    assert_eq!(
        beside(&[("/w/Svc/H.cs", qualified, 0)]),
        vec![heuristic("OrderPlaced", 4)]
    );
}

#[test]
fn only_a_bound_notification_handler_of_the_same_repository_counts() {
    for (name, code, repo) in [
        ("another repository", NOTIFY, 1),
        (
            "request handlers only (CQRS)",
            "using MediatR;\npublic class H : IRequestHandler<Get, Order> { }\n",
            0,
        ),
        (
            "using only",
            "using MediatR;\npublic class H { IMediator m; }\n",
            0,
        ),
        (
            "no MediatR import",
            "public class H : INotificationHandler<OrderPaid> { }\n",
            0,
        ),
        (
            "another library",
            "using Mediator;\npublic class H : INotificationHandler<OrderPaid> { }\n",
            0,
        ),
        (
            "catch-all event",
            "using MediatR;\npublic class H : INotificationHandler<INotification> { }\n",
            0,
        ),
        (
            "hidden by a local type",
            "using MediatR;\ninterface INotificationHandler<T> { }\npublic class H : INotificationHandler<OrderPaid> { }\n",
            0,
        ),
    ] {
        assert!(beside(&[("/w/Svc/App/H.cs", code, repo)]).is_empty(), "{name}");
    }
}

#[test]
fn a_handler_in_a_test_file_or_bound_by_a_global_using_is_no_evidence() {
    // A relative path is judged as it stands: `tests/` makes it a test file.
    assert!(beside(&[("tests/Unit/FakeHandler.cs", NOTIFY, 0)]).is_empty());
    // The handler file has no `using MediatR;` of its own: a global using of the project is not
    // the handler's evidence, and a file that declares one is not a handler.
    let global = "global using MediatR;\n";
    let bare = "public class H : INotificationHandler<OrderPaid> { }\n";
    assert!(beside(&[
        ("/w/Svc/App/Usings.cs", global, 0),
        ("/w/Svc/App/H.cs", bare, 0)
    ])
    .is_empty());
}

#[test]
fn a_projector_consumes_the_event_of_each_of_its_when_methods() {
    let code = r#"namespace Svc;
internal class FeesProjector : ProjectorBase, IProjector
{
    public async Task Project(IDomainEvent e) { await When((dynamic)e); }
    private async Task When(FeeCreatedDomainEvent e) { }
    public Task When(Svc.Events.FeePaidDomainEvent e) => Task.CompletedTask;
    private Task When(FeeCreatedDomainEvent e, int extra) => Task.CompletedTask;
    private Task When(IDomainEvent e) => Task.CompletedTask;
    private Task When(int n) => Task.CompletedTask;
    private Task Other(FeeLostDomainEvent e) => Task.CompletedTask;
}
"#;
    assert_eq!(
        in_project(code, Some((true, false))),
        vec![
            s('C', "FeeCreatedDomainEvent", 5),
            s('C', "FeePaidDomainEvent", 6)
        ]
    );
    // Like `AddDomainEvent`, it needs a project that uses MediatR.
    assert!(in_project(code, Some((false, false))).is_empty());
    assert!(in_project(code, None).is_empty());
}

#[test]
fn an_aggregate_or_a_plain_class_with_when_methods_consumes_nothing() {
    let project = Some((true, false));
    // The aggregate rebuilds its own state: its `When` is not a reaction.
    let aggregate = "namespace Svc;\npublic class Fee : Entity, IAggregateRoot\n{\n    private void When(FeeCreatedDomainEvent e) { }\n}\n";
    assert!(in_project(aggregate, project).is_empty());
    // A class not named `*Projector` is no projector, whatever it calls its methods.
    let plain = "namespace Svc;\nclass FeeFolder : ProjectorBase\n{\n    private void When(FeeCreatedDomainEvent e) { }\n}\n";
    assert!(in_project(plain, project).is_empty());
    // A `*Projector` that raises events or derives from an aggregate base is an aggregate.
    let raising = "namespace Svc;\nclass FeeProjector\n{\n    void Go() { AddDomainEvent(new FeeSent()); }\n    private void When(FeeCreatedDomainEvent e) { }\n}\n";
    assert_eq!(
        in_project(raising, project),
        vec![heuristic("FeeSent", 4)],
        "only the producer"
    );
    let based = "namespace Svc;\nclass FeeProjector : AggregateRoot\n{\n    private void When(FeeCreatedDomainEvent e) { }\n}\n";
    assert!(in_project(based, project).is_empty());
    let generic = "namespace Svc;\nclass FeeProjector : AggregateRoot<Guid>\n{\n    private void When(FeeCreatedDomainEvent e) { }\n}\n";
    assert!(in_project(generic, project).is_empty());
    let generic_entity = "namespace Svc;\nclass FeeProjector : Entity<Guid>, IAggregateRoot\n{\n    private void When(FeeCreatedDomainEvent e) { }\n}\n";
    assert!(in_project(generic_entity, project).is_empty());
    // `Apply(new X())` raises an event too (event-sourced aggregates).
    let applying = "namespace Svc;\nclass FeeProjector\n{\n    void Go() { Apply(new FeeSent()); }\n    private void When(FeeCreatedDomainEvent e) { }\n}\n";
    assert!(in_project(applying, project).is_empty());
}
