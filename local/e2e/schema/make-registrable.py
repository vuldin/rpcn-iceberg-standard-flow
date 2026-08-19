#!/usr/bin/env python3
"""Derive a registrable schema from the reference baseline.

Redpanda Schema Registry (tested v25.2.5) cannot accept a JSON Schema that
declares a property named `$schema` or `$id` inside a `properties` map. It
treats them as the schema KEYWORDS rather than as property names:

    properties: { "$id": {"type":"string"} }      -> HTTP 422
        "bundled schema is invalid ... '/$id: Expected string, found object'"
    properties: { "$schema": {"type":"string"} }  -> HTTP 500 (opaque)
    properties: { "schemaUri": {"type":"string"} } -> accepted

the envelope declares BOTH in `header.properties`, with `$schema` in the
header's `required` list, so the baseline schema cannot be registered as-is.

This script removes only those two property DECLARATIONS (and drops them from
`required`). It does not change the messages on the wire: the header definitions
do not set `additionalProperties: false`, so records still carrying `$schema` and
`$id` validate as additional properties. That keeps the harness faithful to real
source records while letting the schema register.

Usage: make-registrable.py <in.json> <out.json>
"""
import json
import sys

STRIP = ("$schema", "$id")


def scrub(node, depth=0):
    """Remove $schema/$id property declarations anywhere under a properties map."""
    if isinstance(node, dict):
        props = node.get("properties")
        if isinstance(props, dict):
            for k in STRIP:
                props.pop(k, None)
            req = node.get("required")
            if isinstance(req, list):
                node["required"] = [r for r in req if r not in STRIP]
        for k, v in node.items():
            # Never descend into a properties map's keys as if they were schemas
            # at the top level; scrub handles nested schemas via the values.
            scrub(v, depth + 1)
    elif isinstance(node, list):
        for v in node:
            scrub(v, depth + 1)


def main() -> int:
    src, dst = sys.argv[1], sys.argv[2]
    doc = json.load(open(src))
    scrub(doc)
    # Keep the root $schema keyword: that one is legitimate and required.
    doc["$schema"] = "http://json-schema.org/draft-07/schema#"
    json.dump(doc, open(dst, "w"), indent=2)
    open(dst, "a").write("\n")
    print(f"wrote {dst}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
