"""Execute the supplied synthetic resolution rules against truth files, not task.gold."""
from functools import lru_cache
import importlib.util
import sys
from rig.kitpaths import T1


@lru_cache
def engine():
    root = T1 / "synthetic-data"
    # gen_tasks' pure derive_gold function defines the kit's twelve resolution rules.
    # It does not read tasks.jsonl; only load_truth performs input I/O.
    def module(name, file):
        spec = importlib.util.spec_from_file_location(name, root / file)
        mod = importlib.util.module_from_spec(spec)
        sys.modules[name] = mod
        spec.loader.exec_module(mod)
        return mod
    rules = module("truth_rules", "truth_rules.py")
    resolver = module("a2_kit_resolution", "gen_tasks.py")
    return rules, resolver, resolver.load_truth(root / "truth")


def resolve(task):
    rules, resolver, truth = engine()
    template, params = task["template"], task["params"]
    answer = resolver.derive_gold(template, params, truth)
    # References in the supplied task are input provenance; validate their existence.
    sources = [s for s in task.get("supporting_doc_ids", []) if s in truth["documents"]]
    as_of = params.get("as_of") or "synthetic snapshot (date not specified in request)"
    return answer, {"asOf": as_of, "sources": sources,
                    "answerMethod": "synthetic truth_rules; stored gold not read"}
