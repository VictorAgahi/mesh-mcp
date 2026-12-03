#!/usr/bin/env python3
"""Self-tests of tasks.py (stdlib only; nothing is spent, no benchmark workspace is needed): the checker is run on small
hand-written repositories that hold the literal lines of the real files.

    python3 -I scripts/bench/agent-ab/tasks-change/test_tasks.py
"""
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import tasks  # noqa: E402

MM_EVENT = """public class NewUserRegisteredIntegrationEvent : IntegrationEvent
{
    public Guid UserId { get; }
    public string Login { get; }
    public string Email { get; }
    public NewUserRegisteredIntegrationEvent(Guid id, DateTime occurredOn, Guid userId, string login, string email, string firstName)
        : base(id, occurredOn)
    {
        UserId = userId;
        Login = login;
        Email = email;
    }
}
"""
MM_HANDLER = """public async Task Handle(NewUserRegisteredIntegrationEvent notification, CancellationToken cancellationToken)
{
    await _commandsScheduler.EnqueueAsync(new
        %s(
            Guid.NewGuid(),
            notification.UserId,
            notification.Login,
            notification.Email));
}
"""
MM_PUBLISH = """await _eventsBus.Publish(new NewUserRegisteredIntegrationEvent(
    notification.Id,
    notification.DomainEvent.UserRegistrationId.Value,
    notification.DomainEvent.Login,
    notification.DomainEvent.Email));
"""
DR_EVENTS = """data class RestaurantOrderCreatedEvent(val lineItems: List<RestaurantOrderLineItem>, val restaurantOrderId: RestaurantOrderId, override val aggregateIdentifier: RestaurantId, override val auditEntry: AuditEntry) : RestaurantEvent(aggregateIdentifier, auditEntry)
data class RestaurantOrderPreparedEvent(override val aggregateIdentifier: RestaurantOrderId, override val auditEntry: AuditEntry) : RestaurantOrderEvent(aggregateIdentifier, auditEntry)
"""
DR_AGGREGATE = """    constructor(command: CreateRestaurantOrderCommand) {
        apply(RestaurantOrderCreatedEvent(command.orderDetails.lineItems, command.restaurantOrderId, command.targetAggregateIdentifier, command.auditEntry))
    }

    @EventSourcingHandler
    fun on(event: RestaurantOrderCreatedEvent) {
        id = event.restaurantOrderId;
    }
"""
DR_SAGA = """        associateWith("restaurantOrderId", restaurantOrderId.toString())

    @SagaEventHandler(associationProperty = "restaurantOrderId")
    fun on(event: RestaurantOrderCreatedEvent) = commandGateway.send(MarkOrderAsVerifiedByRestaurantInternalCommand(orderId, restaurantId, event.auditEntry), LoggingCallback.INSTANCE)

    @SagaEventHandler(associationProperty = "aggregateIdentifier", keyName = "restaurantOrderId")
    fun on(event: RestaurantOrderPreparedEvent) = commandGateway.send(MarkOrderAsPreparedInternalCommand(orderId, event.auditEntry), LoggingCallback.INSTANCE)
"""
DR_HANDLER = """    fun handle(event: RestaurantOrderCreatedEvent, @SequenceNumber aggregateVersion: Long) {
        val record = RestaurantOrderEntity(event.restaurantOrderId.identifier, aggregateVersion, items, restaurantEntity, RestaurantOrderState.CREATED)
    }
    fun f() { { query -> query.restaurantOrderId == event.aggregateIdentifier } }
"""
DR_DECOY = "class FindRestaurantOrderQuery(val restaurantOrderId: RestaurantOrderId)\n"

FILES = {  # (repo, path) -> text before the change
    ("Registrations", "IntegrationEvents/NewUserRegisteredIntegrationEvent.cs"): MM_EVENT,
    ("Administration", "Application/Members/NewUserRegisteredIntegrationEventHandler.cs"): MM_HANDLER % "CreateMemberCommand",
    ("Meetings", "Application/Members/CreateMember/NewUserRegisteredIntegrationEventHandler.cs"): MM_HANDLER % "CreateMemberCommand",
    ("Payments", "Application/Payers/CreatePayer/NewUserRegisteredIntegrationEventHandler.cs"): MM_HANDLER % "CreatePayerCommand",
    ("Registrations", "Application/UserRegistrations/RegisterNewUser/NewUserRegisteredPublishEventHandler.cs"): MM_PUBLISH,
    ("drestaurant-core-api", "src/main/kotlin/com/drestaurant/restaurant/domain/api/events.kt"): DR_EVENTS,
    ("drestaurant-restaurant", "src/main/kotlin/com/drestaurant/restaurant/domain/RestaurantOrder.kt"): DR_AGGREGATE,
    ("drestaurant-order", "src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt"): DR_SAGA,
    ("drestaurant-microservices-rest", "drestaurant-microservices-rest-restaurant/src/main/kotlin/com/drestaurant/query/handler/RestaurantOrderHandler.kt"): DR_HANDLER,
    ("drestaurant-microservices-rest", "drestaurant-microservices-rest-restaurant/src/main/kotlin/com/drestaurant/query/queries.kt"): DR_DECOY,
}
GIT = ["git", "-c", "user.name=t", "-c", "user.email=t@t"]


def make_workspace(d, task_id):
    """One repository per name of the task's truth, each with the fixture files that belong to it, committed."""
    truth = tasks.load_truth(task_id)
    for repo in truth["repos"]:
        (d / repo).mkdir()
        subprocess.run(["git", "-C", str(d / repo), "init", "-q"], check=True)
    for (repo, path), text in FILES.items():
        if repo in truth["repos"]:
            (d / repo / path).parent.mkdir(parents=True, exist_ok=True)
            (d / repo / path).write_text(text, encoding="utf-8")
    for repo in truth["repos"]:
        subprocess.run(["git", "-C", str(d / repo), "add", "-A"], check=True)
        subprocess.run([*GIT, "-C", str(d / repo), "commit", "-q", "--allow-empty", "-m", "x"], check=True)
    return truth


class Checker(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.d = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def ws(self, task_id):
        self.truth = make_workspace(self.d, task_id)
        return self.truth

    def edit(self, repo, path, old, new):
        p = self.d / repo / path
        p.write_text(p.read_text(encoding="utf-8").replace(old, new), encoding="utf-8")

    def test_untouched_workspace_scores_zero(self):
        for tid in ("CH-MM", "CH-DR"):
            with tempfile.TemporaryDirectory() as t:
                d = Path(t)
                truth = make_workspace(d, tid)
                r = tasks.score(truth, d)
                self.assertEqual((r["recall"], r["sites"], r["touched"], r["ok"]), (0.0, 4, [], False), tid)
                self.assertEqual(set(r["why"].values()), {"unchanged"})

    def test_reference_change_scores_one_and_touches_nothing_else(self):
        for tid in ("CH-MM", "CH-DR"):
            with tempfile.TemporaryDirectory() as t:
                d = Path(t)
                truth = make_workspace(d, tid)
                tasks.apply_reference(truth, d)
                r = tasks.score(truth, d)
                self.assertEqual((r["recall"], r["precision"], r["extras"], r["decoy_damaged"], r["ok"]), (1.0, 1.0, [], [], True), tid)

    def test_partial_change_is_scored_per_site(self):
        truth = self.ws("CH-MM")
        for ref in truth["reference"][:2]:  # the first substitution of the declaration and of Administration
            self.edit(ref["repo"], ref["path"], *ref["subs"][0])
        r = tasks.score(truth, self.d)
        self.assertEqual(r["recall"], 0.25)  # the declaration needs all three substitutions, Administration needs one
        for ref in truth["reference"][:2]:
            for old, new in ref["subs"]:
                self.edit(ref["repo"], ref["path"], old, new)
        r = tasks.score(truth, self.d)
        self.assertEqual((r["recall"], r["sites_ok"]), (0.5, 2))
        self.assertEqual(sorted(r["missed"]), ["Meetings/Application/Members/CreateMember/NewUserRegisteredIntegrationEventHandler.cs",
                                               "Payments/Application/Payers/CreatePayer/NewUserRegisteredIntegrationEventHandler.cs"])
        self.assertFalse(r["ok"])
        self.assertEqual(r["precision"], 1.0)

    def test_a_decoy_rename_is_counted_as_an_extra_and_as_damage(self):
        truth = self.ws("CH-MM")
        tasks.apply_reference(truth, self.d)
        pub = "Application/UserRegistrations/RegisterNewUser/NewUserRegisteredPublishEventHandler.cs"
        self.edit("Registrations", pub, "DomainEvent.Login", "DomainEvent.Username")  # the domain event keeps `Login`
        r = tasks.score(truth, self.d)
        self.assertEqual((r["recall"], r["extras"], r["decoy_damaged"], r["ok"]), (1.0, [f"Registrations/{pub}"], [f"Registrations/{pub}"], False))
        self.assertEqual(r["precision"], 0.8)

    def test_an_unrelated_extra_edit_lowers_precision_only(self):
        truth = self.ws("CH-MM")
        tasks.apply_reference(truth, self.d)
        (self.d / "Payments" / "NOTES.md").write_text("x")
        r = tasks.score(truth, self.d)
        self.assertEqual((r["recall"], r["extras"], r["decoy_damaged"], r["ok"]), (1.0, ["Payments/NOTES.md"], [], True))

    def test_a_site_that_is_left_half_renamed_fails(self):
        truth = self.ws("CH-MM")
        tasks.apply_reference(truth, self.d)
        self.edit("Meetings", "Application/Members/CreateMember/NewUserRegisteredIntegrationEventHandler.cs", "notification.Email", "notification.Login")
        r = tasks.score(truth, self.d)
        self.assertEqual(r["recall"], 0.75)
        self.assertIn("still has", r["why"]["Meetings/Application/Members/CreateMember/NewUserRegisteredIntegrationEventHandler.cs"])

    def test_the_saga_needs_the_new_association_property_and_the_old_key(self):
        truth = self.ws("CH-DR")
        tasks.apply_reference(truth, self.d)
        saga = "src/main/kotlin/com/drestaurant/order/domain/OrderSaga.kt"
        key = "drestaurant-order/" + saga
        self.assertTrue(tasks.score(truth, self.d)["ok"])
        # the compile-only rename: the string is left at the old property name (silent at run time)
        self.edit("drestaurant-order", saga, 'associationProperty = "orderId", keyName = "restaurantOrderId"', 'associationProperty = "restaurantOrderId"')
        r = tasks.score(truth, self.d)
        self.assertEqual((r["recall"], r["missed"]), (0.75, [key]))
        # a rename of the new property but dropping the key name leaves the association key unset
        self.edit("drestaurant-order", saga, 'associationProperty = "restaurantOrderId"', 'associationProperty = "orderId"')
        self.assertEqual(tasks.score(truth, self.d)["missed"], [key])
        # the annotation arguments in the other order are the same change
        self.edit("drestaurant-order", saga, '@SagaEventHandler(associationProperty = "orderId")', '@SagaEventHandler(keyName = "restaurantOrderId", associationProperty = "orderId")')
        self.assertTrue(tasks.score(truth, self.d)["ok"])

    def test_renaming_the_command_or_query_property_too_breaks_the_intact_checks(self):
        truth = self.ws("CH-DR")
        tasks.apply_reference(truth, self.d)
        self.edit("drestaurant-restaurant", "src/main/kotlin/com/drestaurant/restaurant/domain/RestaurantOrder.kt", "command.restaurantOrderId", "command.orderId")
        r = tasks.score(truth, self.d)
        self.assertEqual(r["recall"], 0.75)
        q = "drestaurant-microservices-rest-restaurant/src/main/kotlin/com/drestaurant/query/queries.kt"
        self.edit("drestaurant-microservices-rest", q, "val restaurantOrderId", "val orderId")
        r = tasks.score(truth, self.d)
        self.assertEqual(r["decoy_damaged"], ["drestaurant-microservices-rest/" + q])

    def test_build_output_is_not_an_edit(self):
        truth = self.ws("CH-MM")
        for sub in ("obj", "bin"):
            (self.d / "Payments" / "Application" / sub).mkdir(parents=True)
            (self.d / "Payments" / "Application" / sub / "x.dll").write_text("x")
        self.assertEqual(tasks.score(truth, self.d)["touched"], [])

    def test_an_edit_that_does_not_rename_is_not_a_hit(self):
        truth = self.ws("CH-MM")
        p = "Payments/Application/Payers/CreatePayer/NewUserRegisteredIntegrationEventHandler.cs"
        (self.d / p).write_text((self.d / p).read_text() + "\n")
        r = tasks.score(truth, self.d)
        self.assertEqual(r["recall"], 0.0)
        self.assertTrue(r["why"][p].startswith("missing "))  # changed, but not renamed

    def test_check_exits_zero_only_when_every_site_is_right(self):
        truth = self.ws("CH-MM")
        script = str(Path(tasks.__file__))
        run = lambda: subprocess.run([sys.executable, "-I", script, "check", "CH-MM", "--workspace", str(self.d)], capture_output=True, text=True)  # noqa: E731
        p = run()
        self.assertEqual((p.returncode, json.loads(p.stdout)["recall"]), (1, 0.0))
        tasks.apply_reference(truth, self.d)
        p = run()
        self.assertEqual((p.returncode, json.loads(p.stdout)["recall"]), (0, 1.0))


class Truth(unittest.TestCase):
    def test_selftest_without_a_workspace(self):
        tasks.selftest()

    def test_prompts_name_the_event_and_the_change_but_no_tool_or_consumer(self):
        for t in tasks.TASKS:
            truth = tasks.load_truth(t["id"])
            self.assertIn(truth["event"], t["prompt"])
            for s in truth["sites"]:  # no consumer repository is named as a place to edit
                self.assertNotIn(s["path"], t["prompt"])
            self.assertNotIn("MeshMCP", t["prompt"])
        self.assertTrue(any(w in "mesh tool" for w in tasks.FORBIDDEN))  # the guard list is live

    def test_every_expected_site_is_a_consumer_or_declaration_of_the_event_in_multi2_truth(self):
        mm = tasks.multi2.EXPECTED_MM1
        self.assertEqual(sorted(l.split()[2] for l in mm if l.split()[1] == "NewUserRegisteredIntegrationEvent"),
                         ["Administration", "Meetings", "Payments"])
        dr = tasks.multi2.EXPECTED_DR1
        self.assertEqual(sorted(l.split()[2] for l in dr if l.split()[1] == "RestaurantOrderCreatedEvent"),
                         ["drestaurant-microservices-rest", "drestaurant-order"])
        repos = {s["repo"] for s in tasks.load_truth("CH-MM")["sites"]}
        self.assertEqual(repos, {"Registrations", "Administration", "Meetings", "Payments"})
        repos = {s["repo"] for s in tasks.load_truth("CH-DR")["sites"]}
        self.assertEqual(repos, {"drestaurant-core-api", "drestaurant-restaurant", "drestaurant-order", "drestaurant-microservices-rest"})


if __name__ == "__main__":
    unittest.main()
