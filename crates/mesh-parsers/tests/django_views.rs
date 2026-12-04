//! 9.0 T104a: Django and DRF view methods are request entries. Hand-written Python with invented
//! names; the entries carry `django-view VERB Name` (the path lives in `urls.py`, not read).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use mesh_core::{ContractGraph, FlowBounds, FlowDirection, FlowEntry, NodeKind};
use mesh_parsers::{MarkdownFormatter, PolyglotIndexer};
use std::path::{Path, PathBuf};

const TASKS: &str = "\
from celery import shared_task


@shared_task
def sow_seed(tray):
    pass
";

const VIEWS: &str = "\
from typing import Any
from rest_framework import decorators
from rest_framework.decorators import action, api_view
from rest_framework.generics import GenericAPIView
from rest_framework.viewsets import ModelViewSet
from greenhouse.tasks import sow_seed


class TrayViewSet(ModelViewSet[Tray]):
    def create(self, request):
        sow_seed.delay(request.data)

    def get_queryset(self):
        return []

    @action(detail=True, methods=[\"post\"])
    def water(self, request, pk=None):
        pass

    @decorators.action(detail=False)
    def census(self, request):
        pass

    def perform_destroy(self, instance):
        pass


class HarvestBase(GenericAPIView[Any]):
    pass


class HarvestHandler(HarvestBase):
    def post(self, request):
        self.helper()

    def list(self, request):
        pass

    def helper(self):
        sow_seed.delay(1)


@api_view([\"PUT\", \"PATCH\"])
def prune_row(request):
    pass


@api_view
def count_rows(request):
    pass


def plain_helper(request):
    pass
";

const NO_IMPORT: &str = "\
from pots.base import GenericView, GenericViewSet


class PotView(GenericView):
    def get(self, request):
        pass


class PotViewSet(GenericViewSet):
    def create(self, request):
        pass
";

fn index() -> ContractGraph {
    let mut g = ContractGraph::new();
    for (p, text) in [
        ("/w/greenhouse/tasks.py", TASKS),
        ("/w/greenhouse/views.py", VIEWS),
        ("/w/pots/views.py", NO_IMPORT),
    ] {
        let fi = PolyglotIndexer::extract(Path::new(p), text, 0);
        assert!(!fi.parse_failed, "{p} must parse");
        fi.apply(&mut g);
    }
    g.reconcile_edges();
    g
}

fn entries(g: &ContractGraph) -> Vec<(String, String)> {
    let mut v: Vec<(String, String)> = g
        .all_nodes()
        .filter(|n| n.kind == NodeKind::HttpEndpoint)
        .map(|n| {
            (
                n.name.to_string(),
                n.signature.as_deref().unwrap_or("").to_string(),
            )
        })
        .collect();
    v.sort();
    v
}

fn trace(g: &ContractGraph, entry: FlowEntry, direction: FlowDirection) -> String {
    let t = g.trace_flow(entry, direction, FlowBounds::default(), &|_| false);
    MarkdownFormatter::format_flow_trace(&t, &[PathBuf::from("/w")], &Default::default(), 0, 0)
}

fn sig(name: &str, verbs: &str) -> (String, String) {
    (name.to_string(), format!("django-view {verbs} {name}"))
}

#[test]
fn the_view_methods_and_api_view_functions_are_the_only_entries() {
    // Literal expectation: the decoys (`get_queryset`, `helper`, `list` on a plain APIView,
    // `count_rows` bare is GET, `plain_helper`, the unimported `PotView`) are absent.
    assert_eq!(
        entries(&index()),
        vec![
            sig("HarvestHandler.post", "POST"),
            sig("TrayViewSet.census", "GET"),
            sig("TrayViewSet.create", "POST"),
            sig("TrayViewSet.perform_destroy", "DELETE"),
            sig("TrayViewSet.water", "POST"),
            sig("count_rows", "GET"),
            sig("prune_row", "PATCH,PUT"),
        ]
    );
}

#[test]
fn a_view_entry_walks_to_its_produce_and_a_reverse_trace_starts_there() {
    let g = index();
    let fwd = trace(
        &g,
        FlowEntry::Handler("TrayViewSet.create"),
        FlowDirection::Forward,
    );
    assert!(fwd.contains("produce `sow_seed`"), "{fwd}");
    let rev = trace(&g, FlowEntry::Topic("sow_seed"), FlowDirection::Reverse);
    // Entry through in-file inheritance (`HarvestHandler` -> `HarvestBase` -> `GenericAPIView`):
    // the chain starts at its `post`, which reaches the publish through `self.helper()`.
    assert!(rev.contains("called by `HarvestHandler.post`"), "{rev}");
    assert!(rev.contains("route `HarvestHandler.post` at"), "{rev}");
    assert!(rev.contains("-> Chain starts here."), "{rev}");
    // `helper` is a plain method, not an entry.
    assert!(!rev.contains("route `HarvestHandler.helper`"), "{rev}");
    // A publish written directly in the view method: the producer is its own node at the call
    // line, so the entry (the method) is a different node and its route step is printed.
    assert!(
        rev.contains(
            "1. produce `sow_seed` at F1:11, in `TrayViewSet.create` (F1:10) [exact]\n2. route `TrayViewSet.create` at F1:10 [exact]\n-> Chain starts here."
        ),
        "{rev}"
    );
}

#[test]
fn a_file_without_the_import_has_no_entry() {
    let g = index();
    assert!(
        g.all_nodes()
            .filter(|n| n.file_path.ends_with("pots/views.py"))
            .all(|n| n.kind != NodeKind::HttpEndpoint),
        "{:?}",
        entries(&g)
    );
}

#[test]
fn a_view_entry_is_never_a_route_match() {
    // The signature does not start with a verb, so no `VERB /path` query can reach it.
    for n in index()
        .all_nodes()
        .filter(|n| n.kind == NodeKind::HttpEndpoint)
    {
        assert!(mesh_core::routes::node_route(n).is_none(), "{}", n.name);
    }
}

fn entries_of(code: &str) -> Vec<(String, String)> {
    let fi = PolyglotIndexer::extract(Path::new("/w/lab/views.py"), code, 0);
    assert!(!fi.parse_failed, "must parse");
    let mut v: Vec<(String, String)> = fi
        .nodes
        .iter()
        .filter(|n| n.kind == NodeKind::HttpEndpoint)
        .map(|n| {
            (
                n.name.to_string(),
                n.signature.as_deref().unwrap_or("").to_string(),
            )
        })
        .collect();
    v.sort();
    v
}

#[test]
fn the_verbs_of_api_view_and_action_are_read_from_either_argument_form() {
    let code = "\
from rest_framework.decorators import action, api_view
from rest_framework.viewsets import ViewSet


@api_view(http_method_names=[\"post\", \"put\"])
def sow_row(request):
    pass


@api_view([\"delete\"])
def pull_row(request):
    pass


class BedViewSet(ViewSet):
    @action([\"post\"], detail=True)
    def mulch(self, request, pk=None):
        pass

    @action(detail=True, methods=[\"patch\"])
    def prune(self, request, pk=None):
        pass

    @action(detail=False)
    def census(self, request):
        pass
";
    assert_eq!(
        entries_of(code),
        vec![
            sig("BedViewSet.census", "GET"),
            sig("BedViewSet.mulch", "POST"),
            sig("BedViewSet.prune", "PATCH"),
            sig("pull_row", "DELETE"),
            sig("sow_row", "POST,PUT"),
        ]
    );
}

#[test]
fn a_verb_that_is_not_a_plain_string_literal_makes_the_entry_all() {
    let code = "\
from rest_framework.decorators import api_view

VERB = \"post\"


@api_view([HTTPMethod.POST])
def by_member(request):
    pass


@api_view([VERB])
def by_name(request):
    pass


@api_view([r\"post\"])
def by_raw_string(request):
    pass


@api_view([\"get\", VERB])
def one_unreadable(request):
    pass


@api_view([\"post\"])
def plain(request):
    pass
";
    assert_eq!(
        entries_of(code),
        vec![
            sig("by_member", "ALL"),
            sig("by_name", "ALL"),
            sig("by_raw_string", "ALL"),
            sig("one_unreadable", "ALL"),
            sig("plain", "POST"),
        ]
    );
}

#[test]
fn only_the_rest_framework_and_django_views_modules_open_the_gate() {
    // Look-alike modules (`rest_framework_simplejwt`, `django.viewsets`, `djangoviews`) do not
    // open the gate; the import forms of `rest_framework` and `django.views` do (second loop).
    for import in [
        "import rest_framework_simplejwt",
        "from rest_framework_simplejwt.views import TokenObtainPairView",
        "from django.viewsets import X",
        "from djangoviews import X",
        "import django.viewsx",
    ] {
        let code = format!(
            "{import}\n\n\nclass LeafView(TokenObtainPairView):\n    def post(self, request):\n        pass\n"
        );
        assert_eq!(entries_of(&code), Vec::new(), "{import}");
    }
    for import in [
        "import rest_framework.views",
        "import django.views",
        "from django.views import View",
        "from rest_framework import views",
    ] {
        let code = format!(
            "{import}\n\n\nclass LeafView(TokenObtainPairView):\n    def post(self, request):\n        pass\n"
        );
        assert_eq!(
            entries_of(&code),
            vec![sig("LeafView.post", "POST")],
            "{import}"
        );
    }
}
