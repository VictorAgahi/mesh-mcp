#!/usr/bin/env python3
"""The frozen multi-repository A/F task set "tasks-multi2" (ticket 80): two systems split into one repository per
module or library, four questions whose answer spans several of those repositories.

Truth: the regex truth sites (scripts/bench/eda/truth/*.json, tool-independent) plus the code read at each site, then a
second independent pass (README.md), never asked of mesh-mcp. Both systems are in the event benchmark corpus, so they are
NOT held out. Used for arm A (no tool) against arm F (the prompt names MeshMCP), run by `../run.py`.

    tasks.py prepare WORKSPACE [--clones DIR ...] [--tasks ID ...]   split repositories, mesh configs, tasks.json
    tasks.py check TASK [ANSWER_FILE]               exit 0 when the answer passes (exact set, or F1 >= F1_THRESHOLD)
    tasks.py selftest

Keep this file outside the task repositories: it holds the answers.
"""
import argparse
import json
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path

CLONES = [Path.home() / "bench-repos-eda"]

# One workspace directory per system; each split repository is the upstream directory `path` at `commit`.
SYSTEMS = {
    "mmddd": {
        "clone": "modular-monolith-with-ddd", "commit": "91c8ef24b4cb6ef558c95d8267fa07d68c7059f8",
        "splits": {"Administration": "src/Modules/Administration", "Meetings": "src/Modules/Meetings",
                   "Payments": "src/Modules/Payments", "Registrations": "src/Modules/Registrations",
                   "UserAccess": "src/Modules/UserAccess", "BuildingBlocks": "src/BuildingBlocks"},
    },
    "drestaurant": {
        "clone": "digital-restaurant", "commit": "920248e62c5b7d9b8d3c365b2f911355aa19c7db",
        "splits": {"drestaurant-order": "drestaurant-libs/drestaurant-order",
                   "drestaurant-courier": "drestaurant-libs/drestaurant-courier",
                   "drestaurant-customer": "drestaurant-libs/drestaurant-customer",
                   "drestaurant-restaurant": "drestaurant-libs/drestaurant-restaurant",
                   "drestaurant-accounting": "drestaurant-libs/drestaurant-accounting",
                   "drestaurant-core-api": "drestaurant-libs/drestaurant-core-api",
                   "drestaurant-microservices-rest": "drestaurant-apps/drestaurant-microservices-rest"},
    },
}

# The commit `prepare` must produce in each split repository (fixed author, committer and date: the same on every
# machine). Its tree is asserted equal to the upstream tree `<commit>:<path>`.
SPLIT_COMMITS = {
    "mmddd": {
        "Administration": "be77e13a38885477848bee3845e17480a97bbf48",
        "Meetings": "32e54e4a6328c7638f5f0503bdec70dc77d264e6",
        "Payments": "1ca97f300a7a0f24a776b4d1e1a6c175c19cf19a",
        "Registrations": "71fcbdde4969b364a518befa87ebec10cc61caca",
        "UserAccess": "759de89ba6518bb626f6168e36142e4ba0e5d830",
        "BuildingBlocks": "d1f19a4d539d8a4d160f6e73bc50b03516422365",
    },
    "drestaurant": {
        "drestaurant-order": "49de4ab0012a5c0953bddd6792eead8696fcd497",
        "drestaurant-courier": "7b5edcc9bbb64e0fc4a43b590e2e7d889fc0d9d0",
        "drestaurant-customer": "44282a71be8ad17d467d1414d393e9bf2d211849",
        "drestaurant-restaurant": "8c6107fd8ce945adac40cd5cc0f8ec27a6ed1832",
        "drestaurant-accounting": "34761ed25336c7bb6bee1ff547a19036f6a416a9",
        "drestaurant-core-api": "7693022c86450f5dea570deca886dcd0617f56e6",
        "drestaurant-microservices-rest": "80f48532a1d8cefa176732f292a0a53df392a189",
    },
}

# Success: exact set equality for EXACT tasks; F1 of the answer set against the expected set for F1 tasks.
F1_THRESHOLD = 0.9

FORMAT = (" Answer by creating a file named ANSWER.txt in the current directory (the directory that contains the "
          "repositories), one item per line, nothing else in the file (no header, no explanation). Do not modify "
          "anything inside the repositories.")

INTRO_MM = ("The current directory contains the separate git repositories of one meetings-management application: "
            "each directory is one repository, either a business module (Administration, Meetings, Payments, "
            "Registrations, UserAccess) or the shared BuildingBlocks library. The modules talk to each other through "
            "an in-process event bus, and each module also uses MediatR notifications internally. ")

INTRO_DR = ("The current directory contains the separate git repositories of one restaurant-ordering application "
            "built on event sourcing: drestaurant-core-api (the shared API classes: commands, events and value "
            "objects of every context), the context libraries drestaurant-order, drestaurant-courier, "
            "drestaurant-customer, drestaurant-restaurant and drestaurant-accounting, and "
            "drestaurant-microservices-rest (the deployable application, with the read-model handlers of each "
            "service). ")

HANDLE_DR = ("A repository publishes an event when its own code applies the event from an aggregate or sends it on "
             "the event bus; it handles an event when it has a method annotated @EventHandler or @SagaEventHandler "
             "that takes that event class (methods annotated @EventSourcingHandler, which only rebuild an aggregate "
             "from its own events, do not count). Ignore tests; the declaration of an event class does not count as "
             "publishing or handling it; commands are not events. ")

EXPECTED_MM1 = ["Registrations NewUserRegisteredIntegrationEvent Administration",
    "Registrations NewUserRegisteredIntegrationEvent Meetings",
    "Registrations NewUserRegisteredIntegrationEvent Payments",
    "Meetings MeetingGroupProposedIntegrationEvent Administration",
    "Meetings MeetingAttendeeAddedIntegrationEvent Payments",
    "Administration MeetingGroupProposalAcceptedIntegrationEvent Meetings",
    "Payments SubscriptionExpirationDateChangedIntegrationEvent Meetings",
    "Payments MeetingFeePaidIntegrationEvent Meetings"]

EXPECTED_MM2 = ["MeetingAttendeeAddedDomainEvent raise Meetings",
    "MeetingAttendeeAddedIntegrationEvent handle Payments",
    "MeetingAttendeeAddedNotification handle Meetings",
    "MeetingAttendeeChangedDecisionDomainEvent raise Meetings",
    "MeetingAttendeeFeePaidDomainEvent raise Meetings",
    "MeetingAttendeeRemovedDomainEvent raise Meetings",
    "MeetingCanceledDomainEvent raise Meetings",
    "MeetingCommentAddedDomainEvent raise Meetings",
    "MeetingCommentEditedDomainEvent raise Meetings",
    "MeetingCommentLikedDomainEvent raise Meetings",
    "MeetingCommentLikedNotification handle Meetings",
    "MeetingCommentRemovedDomainEvent raise Meetings",
    "MeetingCommentUnlikedDomainEvent raise Meetings",
    "MeetingCommentUnlikedNotification handle Meetings",
    "MeetingCommentingConfigurationCreatedDomainEvent raise Meetings",
    "MeetingCommentingDisabledDomainEvent raise Meetings",
    "MeetingCommentingEnabledDomainEvent raise Meetings",
    "MeetingCreatedDomainEvent handle Meetings",
    "MeetingCreatedDomainEvent raise Meetings",
    "MeetingFeeCreatedDomainEvent raise Payments",
    "MeetingFeePaidDomainEvent raise Payments",
    "MeetingFeePaidIntegrationEvent handle Meetings",
    "MeetingFeePaidNotification handle Payments",
    "MeetingFeePaymentCreatedDomainEvent raise Payments",
    "MeetingFeePaymentPaidDomainEvent raise Payments",
    "MeetingFeePaymentPaidNotification handle Payments",
    "MeetingGroupCreatedDomainEvent raise Meetings",
    "MeetingGroupCreatedNotification handle Meetings",
    "MeetingGroupGeneralAttributesEditedDomainEvent raise Meetings",
    "MeetingGroupMemberLeftGroupDomainEvent raise Meetings",
    "MeetingGroupPaymentInfoUpdatedDomainEvent raise Meetings",
    "MeetingGroupProposalAcceptedDomainEvent raise Administration",
    "MeetingGroupProposalAcceptedDomainEvent raise Meetings",
    "MeetingGroupProposalAcceptedIntegrationEvent handle Meetings",
    "MeetingGroupProposalAcceptedNotification handle Administration",
    "MeetingGroupProposalAcceptedNotification handle Meetings",
    "MeetingGroupProposalRejectedDomainEvent raise Administration",
    "MeetingGroupProposalVerificationRequestedDomainEvent raise Administration",
    "MeetingGroupProposedDomainEvent raise Meetings",
    "MeetingGroupProposedIntegrationEvent handle Administration",
    "MeetingGroupProposedNotification handle Meetings",
    "MeetingMainAttributesChangedDomainEvent raise Meetings",
    "MeetingNotAttendeeAddedDomainEvent raise Meetings",
    "MeetingNotAttendeeChangedDecisionDomainEvent raise Meetings",
    "MeetingWaitlistMemberAddedDomainEvent raise Meetings",
    "MemberCreatedDomainEvent raise Administration",
    "MemberCreatedDomainEvent raise Meetings",
    "MemberCreatedNotification handle Meetings",
    "MemberSetAsAttendeeDomainEvent raise Meetings",
    "MemberSignedOffFromMeetingWaitlistDomainEvent raise Meetings",
    "MemberSubscriptionExpirationDateChangedDomainEvent raise Meetings",
    "MemberSubscriptionExpirationDateChangedNotification handle Meetings",
    "NewMeetingGroupMemberJoinedDomainEvent raise Meetings",
    "NewMeetingHostSetDomainEvent raise Meetings",
    "NewUserRegisteredDomainEvent raise Registrations",
    "NewUserRegisteredIntegrationEvent handle Administration",
    "NewUserRegisteredIntegrationEvent handle Meetings",
    "NewUserRegisteredIntegrationEvent handle Payments",
    "NewUserRegisteredNotification handle Registrations",
    "PayerCreatedDomainEvent raise Payments",
    "PriceListItemActivatedDomainEvent raise Payments",
    "PriceListItemAttributesChangedDomainEvent raise Payments",
    "PriceListItemCreatedDomainEvent raise Payments",
    "PriceListItemDeactivatedDomainEvent raise Payments",
    "ReplyToMeetingCommentAddedDomainEvent raise Meetings",
    "SubscriptionCreatedDomainEvent raise Payments",
    "SubscriptionCreatedNotification handle Payments",
    "SubscriptionExpirationDateChangedIntegrationEvent handle Meetings",
    "SubscriptionExpiredDomainEvent raise Payments",
    "SubscriptionPaymentCreatedDomainEvent raise Payments",
    "SubscriptionPaymentExpiredDomainEvent raise Payments",
    "SubscriptionPaymentPaidDomainEvent raise Payments",
    "SubscriptionPaymentPaidNotification handle Payments",
    "SubscriptionRenewalPaymentCreatedDomainEvent raise Payments",
    "SubscriptionRenewalPaymentPaidDomainEvent raise Payments",
    "SubscriptionRenewalPaymentPaidNotification handle Payments",
    "SubscriptionRenewedDomainEvent raise Payments",
    "SubscriptionRenewedNotification handle Payments",
    "UserCreatedDomainEvent raise UserAccess",
    "UserRegistrationConfirmedDomainEvent raise Registrations",
    "UserRegistrationConfirmedNotification handle Registrations",
    "UserRegistrationExpiredDomainEvent raise Registrations"]

EXPECTED_DR1 = ["drestaurant-courier CourierCreatedEvent drestaurant-microservices-rest",
    "drestaurant-courier CourierOrderAssignedEvent drestaurant-microservices-rest",
    "drestaurant-courier CourierOrderCreatedEvent drestaurant-microservices-rest",
    "drestaurant-courier CourierOrderCreatedEvent drestaurant-order",
    "drestaurant-courier CourierOrderDeliveredEvent drestaurant-microservices-rest",
    "drestaurant-courier CourierOrderDeliveredEvent drestaurant-order",
    "drestaurant-courier CourierOrderNotAssignedEvent drestaurant-microservices-rest",
    "drestaurant-customer CustomerCreatedEvent drestaurant-microservices-rest",
    "drestaurant-customer CustomerOrderCreatedEvent drestaurant-order",
    "drestaurant-order OrderCreationInitiatedEvent drestaurant-microservices-rest",
    "drestaurant-order OrderDeliveredEvent drestaurant-microservices-rest",
    "drestaurant-order OrderPreparedEvent drestaurant-microservices-rest",
    "drestaurant-order OrderReadyForDeliveryEvent drestaurant-microservices-rest",
    "drestaurant-order OrderRejectedEvent drestaurant-microservices-rest",
    "drestaurant-order OrderVerifiedByCustomerEvent drestaurant-microservices-rest",
    "drestaurant-order OrderVerifiedByRestaurantEvent drestaurant-microservices-rest",
    "drestaurant-restaurant RestaurantCreatedEvent drestaurant-microservices-rest",
    "drestaurant-restaurant RestaurantOrderCreatedEvent drestaurant-microservices-rest",
    "drestaurant-restaurant RestaurantOrderCreatedEvent drestaurant-order",
    "drestaurant-restaurant RestaurantOrderPreparedEvent drestaurant-microservices-rest",
    "drestaurant-restaurant RestaurantOrderPreparedEvent drestaurant-order"]

EXPECTED_DR2 = ["CourierCreatedEvent publish drestaurant-courier",
    "CourierCreatedEvent handle drestaurant-microservices-rest",
    "CourierNotFoundForOrderInternalEvent publish drestaurant-courier",
    "CourierNotFoundForOrderInternalEvent handle drestaurant-courier",
    "CourierOrderAssignedEvent publish drestaurant-courier",
    "CourierOrderAssignedEvent handle drestaurant-microservices-rest",
    "CourierOrderAssigningInitiatedInternalEvent publish drestaurant-courier",
    "CourierOrderAssigningInitiatedInternalEvent handle drestaurant-courier",
    "CourierOrderCreatedEvent publish drestaurant-courier",
    "CourierOrderCreatedEvent handle drestaurant-microservices-rest",
    "CourierOrderCreatedEvent handle drestaurant-order",
    "CourierOrderDeliveredEvent publish drestaurant-courier",
    "CourierOrderDeliveredEvent handle drestaurant-microservices-rest",
    "CourierOrderDeliveredEvent handle drestaurant-order",
    "CourierOrderNotAssignedEvent publish drestaurant-courier",
    "CourierOrderNotAssignedEvent handle drestaurant-microservices-rest",
    "CourierValidatedOrderWithErrorInternalEvent publish drestaurant-courier",
    "CourierValidatedOrderWithErrorInternalEvent handle drestaurant-courier",
    "CourierValidatedOrderWithSuccessInternalEvent publish drestaurant-courier",
    "CourierValidatedOrderWithSuccessInternalEvent handle drestaurant-courier",
    "CustomerCreatedEvent publish drestaurant-customer",
    "CustomerCreatedEvent handle drestaurant-microservices-rest",
    "CustomerOrderCreatedEvent publish drestaurant-customer",
    "CustomerOrderCreatedEvent handle drestaurant-order",
    "CustomerOrderDeliveredEvent publish drestaurant-customer",
    "CustomerOrderRejectedEvent handle drestaurant-order",
    "OrderCreationInitiatedEvent publish drestaurant-order",
    "OrderCreationInitiatedEvent handle drestaurant-microservices-rest",
    "OrderCreationInitiatedEvent handle drestaurant-order",
    "OrderDeliveredEvent publish drestaurant-order",
    "OrderDeliveredEvent handle drestaurant-microservices-rest",
    "OrderPreparedEvent publish drestaurant-order",
    "OrderPreparedEvent handle drestaurant-microservices-rest",
    "OrderPreparedEvent handle drestaurant-order",
    "OrderReadyForDeliveryEvent publish drestaurant-order",
    "OrderReadyForDeliveryEvent handle drestaurant-microservices-rest",
    "OrderRejectedEvent publish drestaurant-order",
    "OrderRejectedEvent handle drestaurant-microservices-rest",
    "OrderVerifiedByCustomerEvent publish drestaurant-order",
    "OrderVerifiedByCustomerEvent handle drestaurant-microservices-rest",
    "OrderVerifiedByCustomerEvent handle drestaurant-order",
    "OrderVerifiedByRestaurantEvent publish drestaurant-order",
    "OrderVerifiedByRestaurantEvent handle drestaurant-microservices-rest",
    "RestaurantCreatedEvent publish drestaurant-restaurant",
    "RestaurantCreatedEvent handle drestaurant-microservices-rest",
    "RestaurantOrderCreatedEvent publish drestaurant-restaurant",
    "RestaurantOrderCreatedEvent handle drestaurant-microservices-rest",
    "RestaurantOrderCreatedEvent handle drestaurant-order",
    "RestaurantOrderPreparedEvent publish drestaurant-restaurant",
    "RestaurantOrderPreparedEvent handle drestaurant-microservices-rest",
    "RestaurantOrderPreparedEvent handle drestaurant-order",
    "RestaurantOrderRejectedEvent handle drestaurant-order"]

TASKS = [
    {"id": "MM1", "system": "mmddd", "mode": "exact",
     "mesh": "in-process event bus: Publish(new X) and SubscribeToIntegrationEvent<X> across five module repositories",
     "prompt": INTRO_MM + "List every integration event that crosses modules. An integration event is a class derived "
               "from IntegrationEvent. A module publishes it when its own code calls the event bus Publish with a new "
               "instance of that class. A module consumes it when the module both subscribes to that event on the "
               "event bus and has a MediatR notification handler (INotificationHandler) for it. An event counts when "
               "the publishing module and the consuming module are different. An event that nobody publishes, or a "
               "subscription without a handler, does not count. Ignore tests and BuildingBlocks. Write one line per "
               "(publisher, event, consumer), as `PublisherModule EventClassName ConsumerModule`.",
     "expected": EXPECTED_MM1},
    {"id": "MM2", "system": "mmddd", "mode": "f1",
     "mesh": "inventory: AddDomainEvent(new X) raise sites and INotificationHandler<T> handlers in five module repositories",
     "prompt": INTRO_MM + "Make an inventory of the events of the five business modules (not BuildingBlocks; ignore "
               "tests). For each module list (a) every domain event class that code of the module registers on an "
               "aggregate or entity by calling AddDomainEvent, and (b) every class T, whether a domain event, a "
               "domain-event notification or an integration event, for which a class of the module implements the "
               "MediatR INotificationHandler<T>. Write one line per pair, as `EventClassName raise Module` for (a) "
               "and `EventClassName handle Module` for (b). The same class name may appear for two modules: one line "
               "for each.",
     "expected": EXPECTED_MM2},
    {"id": "DR1", "system": "drestaurant", "mode": "exact",
     "mesh": "Axon: apply(Event(...)) in aggregates, @SagaEventHandler and @EventHandler in other repositories",
     "prompt": INTRO_DR + HANDLE_DR + "List every event that is published by one repository and handled in a different "
               "repository; a handler in the application repository counts. "
               "Write one line per (publisher, event, handler), as "
               "`PublisherRepository EventClassName HandlerRepository`.",
     "expected": EXPECTED_DR1},
    {"id": "DR2", "system": "drestaurant", "mode": "f1",
     "mesh": "inventory of every Axon event class: publishing repositories and handling repositories",
     "prompt": INTRO_DR + HANDLE_DR + "Make an inventory of every event class that is published or handled by at "
               "least one repository: for each, the repositories that publish it and the repositories that handle "
               "it, including a handler in the same repository as the publisher, and including an event that nobody "
               "publishes or nobody handles. Write one line per pair, as `EventClassName publish Repository` or "
               "`EventClassName handle Repository`.",
     "expected": EXPECTED_DR2},
]



def normalise(lines):
    """Case, backticks, bullets, a leading `./` and a trailing `/` are ignored; `raise` reads as `publish`."""
    out = set()
    for line in lines:
        words = " ".join(line.strip().lstrip("-*").replace("`", "").split()).rstrip("/").lower().split()
        words = ["publish" if w == "raise" else (w[2:] if w.startswith("./") else w.rstrip("/")) for w in words]
        if words:
            out.add(" ".join(words))
    return out


def verdict(task, text):
    """(ok, detail): detail has missing, extra and, for F1 tasks, precision, recall and f1."""
    want, got = normalise(task["expected"]), normalise(text.splitlines())
    hit = len(want & got)
    p, r = (hit / len(got) if got else 0.0), hit / len(want)
    f1 = 2 * p * r / (p + r) if p + r else 0.0
    detail = {"missing": sorted(want - got), "extra": sorted(got - want)}
    if task["mode"] == "exact":
        return want == got, detail
    return f1 >= F1_THRESHOLD, {**detail, "precision": round(p, 3), "recall": round(r, 3), "f1": round(f1, 3)}


def git(repo, *args, env=None):
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True,
                          env=env).stdout.strip()


def split(source, dest, system, name):
    """One upstream directory as a one-commit repository whose tree is the upstream tree."""
    sysd, path = SYSTEMS[system], SYSTEMS[system]["splits"][name]
    dest.mkdir(parents=True)
    archive = subprocess.Popen(["git", "-C", str(source), "archive", f"{sysd['commit']}:{path}"],
                               stdout=subprocess.PIPE)
    subprocess.run(["tar", "-x", "-C", str(dest)], stdin=archive.stdout, check=True)
    archive.stdout.close()
    if archive.wait():
        sys.exit(f"error: git archive failed for {path}")
    ident = {"GIT_AUTHOR_NAME": "ab-split", "GIT_AUTHOR_EMAIL": "ab-split@invalid", "GIT_AUTHOR_DATE": "2000-01-01T00:00:00Z",
             "GIT_COMMITTER_NAME": "ab-split", "GIT_COMMITTER_EMAIL": "ab-split@invalid",
             "GIT_COMMITTER_DATE": "2000-01-01T00:00:00Z"}
    env = {**os.environ, **ident, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull}
    git(dest, "init", "-q", "-b", "main", env=env)
    git(dest, "add", "-A", "-f", env=env)  # -f: the upstream .gitignore files must not drop tracked files
    git(dest, "commit", "-q", "-m", f"split of {sysd['clone']} {path} at {sysd['commit']}", env=env)
    upstream = git(source, "rev-parse", f"{sysd['commit']}:{path}")
    if git(dest, "rev-parse", "HEAD^{tree}") != upstream:
        sys.exit(f"error: {name}: tree {git(dest, 'rev-parse', 'HEAD^{tree}')} differs from upstream {upstream}")
    return git(dest, "rev-parse", "HEAD")


def prepare(workspace, clones, ids):
    ws = Path(workspace).resolve()
    commits, rows = {}, []
    for system, sysd in SYSTEMS.items():
        source = next((d / sysd["clone"] for d in clones if (d / sysd["clone"] / ".git").exists()), None)
        if source is None:
            sys.exit(f"error: no clone of {sysd['clone']} in {', '.join(map(str, clones))}")
        repos_dir = ws / system
        if repos_dir.exists():
            sys.exit(f"error: {repos_dir} exists (remove it: the workspace is rebuilt from scratch)")
        commits[system] = {n: split(source, repos_dir / n, system, n) for n in sysd["splits"]}
    if commits != SPLIT_COMMITS:
        sys.exit("error: the split differs from SPLIT_COMMITS:\n" + json.dumps(commits, indent=4))
    (ws / "cfg").mkdir(exist_ok=True)
    for t in TASKS:
        if t["id"] not in ids:
            continue
        repos_dir = ws / t["system"]
        cfg = ws / "cfg" / f"{t['id'].lower()}.toml"  # one config per task: only its own system's repositories
        roots = ", ".join(json.dumps(str(repos_dir / n)) for n in sorted(commits[t["system"]]))
        cfg.write_text(f'[workspace]\nname = "{t["id"].lower()}"\nversion = "1.0.0"\nroots = [{roots}]\n\n'
                       "[engines.contracts]\nenabled = true\n")
        rows.append({"id": t["id"], "prompt": t["prompt"] + FORMAT, "repo": str(repos_dir),
                     "repos": commits[t["system"]], "mesh_config": str(cfg),
                     "success_cmd": " ".join(map(shlex.quote, [sys.executable, str(Path(__file__).resolve()), "check",
                                                               t["id"]]))})
    (ws / "tasks.json").write_text(json.dumps({"tasks": rows}, indent=2) + "\n")
    print(f"{ws / 'tasks.json'}: {len(rows)} tasks over {sum(map(len, commits.values()))} repositories")


def selftest():
    assert [t["id"] for t in TASKS] == ["MM1", "MM2", "DR1", "DR2"]
    for t in TASKS:
        good = "\n".join(f"- `{x}`" for x in reversed(t["expected"])) + "\n\n"
        assert verdict(t, good)[0], t["id"]
        assert not verdict(t, "")[0], t["id"]
        assert len(normalise(t["expected"])) == len(t["expected"]), t["id"]
        assert "mesh" not in t["prompt"].lower(), t["id"]
        repos = set(SYSTEMS[t["system"]]["splits"])
        for item in t["expected"]:  # the repository words of every item are real repositories
            w = item.split()
            assert w[2] in repos and (t["mode"] != "exact" or w[0] in repos), item
    assert all(len(c) == 40 for s in SPLIT_COMMITS.values() for c in s.values())
    assert all(set(SPLIT_COMMITS[s]) == set(SYSTEMS[s]["splits"]) for s in SYSTEMS)
    print("selftest ok")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("prepare")
    p.add_argument("workspace")
    p.add_argument("--clones", nargs="+", type=Path, default=CLONES)
    p.add_argument("--tasks", nargs="+", choices=[t["id"] for t in TASKS], default=[t["id"] for t in TASKS])
    c = sub.add_parser("check")
    c.add_argument("task")
    c.add_argument("answer", nargs="?", default="ANSWER.txt")
    sub.add_parser("selftest")
    a = ap.parse_args()
    if a.cmd == "prepare":
        return prepare(a.workspace, a.clones, a.tasks)
    if a.cmd == "selftest":
        return selftest()
    task = next((t for t in TASKS if t["id"] == a.task), None)
    if task is None:
        sys.exit(f"unknown task {a.task}")
    path = Path(a.answer)
    ok, detail = verdict(task, path.read_text(errors="replace") if path.is_file() else "")
    print(json.dumps({"ok": ok, **detail}))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
