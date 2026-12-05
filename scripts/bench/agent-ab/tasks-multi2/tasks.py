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
# 0.95, not 0.9: with 0.9 an answer missing a whole family passed (ticket 82: MM2 pilot answer without the 17 Payments projector
# lines, F1 0.906). A task that does not need the family's lines must not pass on the others.
F1_THRESHOLD = 0.95

FORMAT = (" Answer by creating a file named ANSWER.txt in the current directory (the directory that contains the "
          "repositories), one item per line, nothing else in the file (no header, no explanation). Do not modify "
          "anything inside the repositories.")

INTRO_MM = ("The current directory contains the separate git repositories of one meetings-management application: "
            "each directory is one repository, either a business module (Administration, Meetings, Payments, "
            "Registrations, UserAccess) or the shared BuildingBlocks library. The modules react to each other's "
            "business events. ")

INTRO_DR = ("The current directory contains the separate git repositories of one restaurant-ordering application "
            "built on event sourcing: drestaurant-core-api (the shared API classes: commands, events and value "
            "objects of every context), the context libraries drestaurant-order, drestaurant-courier, "
            "drestaurant-customer, drestaurant-restaurant and drestaurant-accounting, and "
            "drestaurant-microservices-rest (the deployable application, with the read-model side of each "
            "service). ")

# Behavioural wording (no annotation, API or mechanism named): the same edge cases as the frozen truth, said by what the
# code does. `selftest` fails if a prompt names one of FORBIDDEN or spells a CamelCase class of three or more words.
EVENTS_DR = ("Here an event is a business fact that the code of a context records when something happened, as the "
             "outcome of a command (not the command itself). A repository produces an event when its own code "
             "records it; it reacts to an event when it has code that runs whenever that event happens, such as a "
             "process that coordinates other contexts or an updater of a read model. Code that merely rebuilds an "
             "aggregate's own state from its past events is not a reaction. Ignore tests; declaring an event class "
             "is neither producing nor reacting. ")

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
    "MeetingFeeCanceledDomainEvent handle Payments",
    "MeetingFeeCreatedDomainEvent handle Payments",
    "MeetingFeeCreatedDomainEvent raise Payments",
    "MeetingFeeExpiredDomainEvent handle Payments",
    "MeetingFeePaidDomainEvent handle Payments",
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
    "PayerCreatedDomainEvent handle Payments",
    "PayerCreatedDomainEvent raise Payments",
    "PriceListItemActivatedDomainEvent handle Payments",
    "PriceListItemActivatedDomainEvent raise Payments",
    "PriceListItemAttributesChangedDomainEvent handle Payments",
    "PriceListItemAttributesChangedDomainEvent raise Payments",
    "PriceListItemCreatedDomainEvent handle Payments",
    "PriceListItemCreatedDomainEvent raise Payments",
    "PriceListItemDeactivatedDomainEvent handle Payments",
    "PriceListItemDeactivatedDomainEvent raise Payments",
    "ReplyToMeetingCommentAddedDomainEvent raise Meetings",
    "SubscriptionCreatedDomainEvent handle Payments",
    "SubscriptionCreatedDomainEvent raise Payments",
    "SubscriptionCreatedNotification handle Payments",
    "SubscriptionExpirationDateChangedIntegrationEvent handle Meetings",
    "SubscriptionExpiredDomainEvent handle Payments",
    "SubscriptionExpiredDomainEvent raise Payments",
    "SubscriptionPaymentCreatedDomainEvent handle Payments",
    "SubscriptionPaymentCreatedDomainEvent raise Payments",
    "SubscriptionPaymentExpiredDomainEvent handle Payments",
    "SubscriptionPaymentExpiredDomainEvent raise Payments",
    "SubscriptionPaymentPaidDomainEvent handle Payments",
    "SubscriptionPaymentPaidDomainEvent raise Payments",
    "SubscriptionPaymentPaidNotification handle Payments",
    "SubscriptionRenewalPaymentCreatedDomainEvent handle Payments",
    "SubscriptionRenewalPaymentCreatedDomainEvent raise Payments",
    "SubscriptionRenewalPaymentPaidDomainEvent handle Payments",
    "SubscriptionRenewalPaymentPaidDomainEvent raise Payments",
    "SubscriptionRenewalPaymentPaidNotification handle Payments",
    "SubscriptionRenewedDomainEvent handle Payments",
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
     "mesh": "events sent to the other modules and the modules that react: 6 sent kinds, 3 reacting modules, 2 decoys",
     "prompt": INTRO_MM + "List every business event that one module announces to the other modules and that a "
               "different module reacts to. A module announces an event to the other modules when its own code sends "
               "a message meant for them (not an event that stays inside the module). A module reacts to it when it "
               "has registered its interest in that message and also has code that runs when the message arrives. "
               "Both sides must exist: a message that nobody sends, or an interest registered with no code behind it, "
               "does not count. Ignore tests and BuildingBlocks. Write one line per (announcing module, event, "
               "reacting module), as `AnnouncingModule EventClassName ReactingModule`.",
     "expected": EXPECTED_MM1},
    {"id": "MM2", "system": "mmddd", "mode": "f1",
     "mesh": "inventory by module: events recorded by the module's domain objects, classes its code reacts to",
     "prompt": INTRO_MM + "Make an inventory of what happens inside the five business modules (not BuildingBlocks; "
               "ignore tests). For each module list (a) every event class that the module's own domain objects "
               "(aggregates and entities) record when their state changes, to be dispatched afterwards, and (b) every "
               "event or notification class, whether recorded in this module or announced by another one, for which "
               "the module has code that runs when it occurs, such as an updater of a read model (commands and queries "
               "are not events); code that merely rebuilds the recording object's own state from its past events "
               "does not count. In (b) give the class that the reacting code is written to receive. Write one line per pair, as "
               "`EventClassName record Module` for (a) and `EventClassName react Module` for (b). The same class name "
               "may appear for two modules: one line for each.",
     "expected": EXPECTED_MM2},
    {"id": "DR1", "system": "drestaurant", "mode": "exact",
     "mesh": "events produced in one repository and reacted to in another, application repository included",
     "prompt": INTRO_DR + EVENTS_DR + "List every event that is produced by one repository and reacted to in a "
               "different repository; the application repository counts as a reactor. Write one line per (producer, "
               "event, reactor), as `ProducerRepository EventClassName ReactorRepository`.",
     "expected": EXPECTED_DR1},
    {"id": "DR2", "system": "drestaurant", "mode": "f1",
     "mesh": "inventory of every event class: producing repositories and reacting repositories",
     "prompt": INTRO_DR + EVENTS_DR + "Make an inventory of every event class that is produced or reacted to by at "
               "least one repository: for each, the repositories that produce it and the repositories that react to "
               "it, including a reactor in the same repository as the producer, and including an event that nobody "
               "produces or nobody reacts to. Write one line per pair, as `EventClassName produce Repository` or "
               "`EventClassName react Repository`.",
     "expected": EXPECTED_DR2},
]



VERBS = {"raise": "publish", "record": "publish", "produce": "publish", "announce": "publish", "react": "handle"}


def normalise(lines):
    """Case, backticks, bullets, a leading `./` and a trailing `/` are ignored; the answer verbs `raise`, `record`,
    `produce` and `announce` read as `publish` and `react` as `handle` (the prompts use the behavioural verbs)."""
    out = set()
    for line in lines:
        words = " ".join(line.strip().lstrip("-*").replace("`", "").split()).rstrip("/").lower().split()
        words = [VERBS.get(w) or (w[2:] if w.startswith("./") else w.rstrip("/")) for w in words]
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


# Mechanism words a prompt must not contain (matched case-sensitively).
FORBIDDEN = ("AddDomainEvent", "INotificationHandler", "EventHandler", "SagaEventHandler", "EventSourcingHandler",
             "MediatR", "IntegrationEvent", "IEventsBus", "Publish", "Subscribe", "apply(", "annotated", "annotation",
             "@", "AggregateLifecycle", "Axon")


# Case-insensitive (substring) bans: the truth's vocabulary that the README does not disclose. "notification",
# "aggregate" and "read model" are disclosed and allowed.
BANNED_WORDS = ("saga", "handler", "projector", "inotification", "domainevent", "ordersaga")


def banned_words(task):
    return [w for w in BANNED_WORDS if w in task["prompt"].lower()]


def named_classes(task):
    """CamelCase identifiers of three or more words the prompt spells out, except the answer-format placeholders."""
    ok = {"EventClassName", "AnnouncingModule", "ReactingModule", "ProducerRepository", "ReactorRepository",
          "BuildingBlocks"}
    return sorted(set(re.findall(r"\b(?:[A-Z][a-z0-9]+){3,}\b", task["prompt"])) - ok)


def selftest():
    assert [t["id"] for t in TASKS] == ["MM1", "MM2", "DR1", "DR2"]
    for t in TASKS:
        good = "\n".join(f"- `{x}`" for x in reversed(t["expected"])) + "\n\n"
        assert verdict(t, good)[0], t["id"]
        assert not verdict(t, "")[0], t["id"]
        assert len(normalise(t["expected"])) == len(t["expected"]), t["id"]
        assert "mesh" not in t["prompt"].lower(), t["id"]
        assert not [w for w in FORBIDDEN if w in t["prompt"]], (t["id"], [w for w in FORBIDDEN if w in t["prompt"]])
        assert not banned_words(t), (t["id"], banned_words(t))
        assert not named_classes(t), (t["id"], named_classes(t))  # behaviour, not class names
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
