#!/usr/bin/env python3
"""Generate redistower.v1-style protos from a Redis server's own command
metadata. Stretch milestone M7.

    redis-cli --json COMMAND DOCS > docs.json
    tools/protogen.py string < docs.json > tools/generated/string.proto
    tools/protogen.py --stats < docs.json

It applies only rules that need no knowledge of what a command means, so the
difference between its output and the hand-written protos is the part of the
contract that took a person. Its output is not part of the build. Standard
library only.

The rules:

    command or subcommand          one RPC, named one word per Redis token
    group                          one service
    key, string, pattern           bytes
    integer, unix-time             int64
    double                         double
    pure-token                     bool
    choice between bare tokens     enum
    any other choice               oneof
    block                          nested message
    flag `multiple`                repeated
    flag `optional`                optional
    `deprecated_since`             option deprecated = true
    reply                          Value, because the metadata has no replies
"""

import collections
import json
import re
import sys

SCALARS = {
    "key": "bytes",
    "string": "bytes",
    "pattern": "bytes",
    "integer": "int64",
    "double": "double",
    "unix-time": "int64",
    "pure-token": "bool",
}

# Words that are keywords in at least one of Python, Go, Rust, Java, C# or
# JavaScript. A field with one of these names is flagged, not renamed: a
# better name takes a person.
KEYWORDS = frozenset(
    """type match from to in is class def end import package range select
    default function interface new return var func go map chan struct enum
    async await yield ref mod use fn let loop move pub self super where while
    for if else not and or del pass with as try except lambda global object
    string bool float double int long short byte char void null true false
    case switch break continue do goto const static final private public
    protected this throw catch namespace operator delete""".split()
)


def words(text):
    return [word for word in re.split(r"[^A-Za-z0-9]+", text) if word]


def rpc_name(command):
    """One Redis token is one word (PLAN.md, D4): MGET is Mget."""
    return "".join(word.capitalize() for word in words(command))


def pascal(text):
    return "".join(word[:1].upper() + word[1:] for word in words(text))


def screaming(text):
    return re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", "_".join(words(text))).upper()


class Stats:
    def __init__(self):
        self.commands = 0
        self.no_arguments = 0
        self.flat = 0
        self.structured = 0
        self.enums = 0
        self.oneofs = 0
        self.messages = 0
        self.required_choices = 0
        self.rewritten_names = collections.Counter()
        self.duplicate_names = 0
        self.keyword_names = collections.Counter()
        self.replies_described = 0
        self.deprecated = 0


class Message:
    """One proto message being built: its fields and the types nested in it."""

    def __init__(self, name, stats):
        self.name = name
        self.stats = stats
        self.body = []  # lines, or nested Message and Enum values
        self.fields = []
        self.number = 0
        self.used = collections.Counter()
        self.structured = False

    # Names

    def field_name(self, argument):
        raw = argument["name"]
        name = "_".join(words(raw)).lower()
        if name != raw.lower().replace("-", "_"):
            # For example `yes/no`, which is the value's domain, not a name.
            self.stats.rewritten_names[raw] += 1
        self.used[name] += 1
        if self.used[name] > 1:
            self.stats.duplicate_names += 1
            name = f"{name}_{self.used[name]}"
        return name

    def remark(self, name, argument, with_token=True):
        remarks = []
        if with_token and argument.get("token"):
            remarks.append(f"token {argument['token']}")
        if name in KEYWORDS:
            self.stats.keyword_names[name] += 1
            remarks.append("NAME: a keyword in a common target language")
        return f"  // {'; '.join(remarks)}" if remarks else ""

    def field(self, label, proto, name, remark, depth=1, deprecated=False):
        self.number += 1
        option = " [deprecated = true]" if deprecated else ""
        self.fields.append(f"{'  ' * depth}{label}{proto} {name} = {self.number}{option};{remark}")

    # Types

    def type_of(self, argument):
        """The proto type of an argument that is not a scalar, declared here."""
        self.structured = True
        members = argument.get("arguments", [])
        name = pascal(self.name.removesuffix("Request") + " " + argument["name"])
        if argument["type"] == "oneof" and all(m["type"] == "pure-token" for m in members):
            self.stats.enums += 1
            self.body.append(Enum(name, [member["name"] for member in members]))
            return name
        self.stats.messages += 1
        nested = Message(name, self.stats)
        if argument["type"] == "oneof":
            nested.add({**argument, "flags": []})
        else:
            for member in members:
                nested.add(member)
        self.body.append(nested)
        return name

    def add(self, argument):
        kind = argument["type"]
        flags = argument.get("flags", [])
        label = "repeated " if "multiple" in flags else "optional " if "optional" in flags else ""

        if kind in SCALARS:
            if kind == "pure-token" and label == "optional ":
                label = ""  # absent and false are the same statement
            name = self.field_name(argument)
            remark = self.remark(name, argument, kind != "pure-token")
            self.field(label, SCALARS[kind], name, remark, deprecated="deprecated_since" in argument)
            return

        members = argument.get("arguments", [])
        bare_tokens = all(member["type"] == "pure-token" for member in members)
        if kind == "oneof" and not bare_tokens and "multiple" not in flags:
            self.structured = True
            self.stats.oneofs += 1
            if "optional" not in flags:
                # proto3 cannot require that one member is set.
                self.stats.required_choices += 1
            name = self.field_name(argument)
            self.fields.append(f"  oneof {name} {{")
            for member in members:
                repeated = "multiple" in member.get("flags", [])
                if member["type"] in SCALARS and not repeated:
                    proto = SCALARS[member["type"]]
                elif member["type"] in SCALARS:
                    # A oneof member cannot be repeated: wrap it.
                    proto = self.type_of({"name": member["name"], "type": "block", "arguments": [member]})
                else:
                    proto = self.type_of(member)
                member_name = self.field_name(member)
                remark = self.remark(member_name, member)
                self.field("", proto, member_name, remark, depth=2, deprecated="deprecated_since" in member)
            self.fields.append("  }")
            return

        proto = self.type_of(argument)
        if kind == "oneof" and label == "optional ":
            label = ""  # an enum has UNSPECIFIED for absence
        name = self.field_name(argument)
        self.field(label, proto, name, self.remark(name, argument), deprecated="deprecated_since" in argument)

    def render(self, depth=0):
        pad = "  " * depth
        lines = [f"{pad}message {self.name} {{"]
        for item in self.body:
            lines.append(item.render(depth + 1))
        lines.extend(pad + line for line in self.fields)
        lines.append(f"{pad}}}")
        return "\n".join(lines)


class Enum:
    def __init__(self, name, values):
        self.name = name
        self.values = values

    def render(self, depth=0):
        pad = "  " * depth
        prefix = screaming(self.name)
        lines = [f"{pad}enum {self.name} {{", f"{pad}  {prefix}_UNSPECIFIED = 0;"]
        seen = collections.Counter()
        for number, value in enumerate(self.values, start=1):
            value = screaming(value)
            seen[value] += 1
            suffix = f"_{seen[value]}" if seen[value] > 1 else ""
            lines.append(f"{pad}  {prefix}_{value}{suffix} = {number};")
        lines.append(f"{pad}}}")
        return "\n".join(lines)


def commands_of(docs):
    """Every command, and every subcommand in place of its container."""
    for name, doc in sorted(docs.items()):
        subcommands = doc.get("subcommands") or {}
        if not subcommands:
            yield name, doc
        yield from sorted(subcommands.items())


def generate(docs, group, stats):
    rpcs, messages = [], []
    for name, doc in commands_of(docs):
        if doc.get("group") != group:
            continue
        stats.commands += 1
        rpc = rpc_name(name)
        request = Message(f"{rpc}Request", stats)
        for argument in doc.get("arguments", []):
            request.add(argument)
        if not doc.get("arguments"):
            stats.no_arguments += 1
        elif request.structured:
            stats.structured += 1
        else:
            stats.flat += 1
        if any(key.startswith("reply") for key in doc):
            stats.replies_described += 1
        summary = doc.get("summary", "").strip()
        comment = f"  // {' '.join(name.upper().split('|'))}: {summary}\n"
        signature = f"  rpc {rpc}({rpc}Request) returns ({rpc}Response)"
        if "deprecated_since" in doc:
            stats.deprecated += 1
            replaced = doc.get("replaced_by", "").replace("`", "").replace("!", "")
            comment += f"  // Deprecated since {doc['deprecated_since']}. Use {replaced}.\n" if replaced else ""
            rpcs.append(f"{comment}{signature} {{\n    option deprecated = true;\n  }}")
        else:
            rpcs.append(f"{comment}{signature};")
        messages.append(request.render())
        messages.append(
            f"message {rpc}Response {{\n"
            "  // The server's metadata does not describe replies.\n"
            "  redistower.v1.Value reply = 1;\n"
            "}"
        )
    header = [
        "// GENERATED by tools/protogen.py from `COMMAND DOCS`. Not part of the build.",
        "// Compare with the hand-written file for the same group in proto/redistower/v1/.",
        'syntax = "proto3";',
        "",
        "package redistower.generated.v1;",
        "",
        'import "redistower/v1/common.proto";',
        "",
        f"service {pascal(group)} {{",
        "\n\n".join(rpcs),
        "}",
        "",
    ]
    return "\n".join(header) + "\n" + "\n\n".join(messages) + "\n"


def main():
    docs = json.load(sys.stdin)
    groups = sorted({doc.get("group") for _, doc in commands_of(docs)})
    if sys.argv[1:] == ["--stats"]:
        stats = Stats()
        for group in groups:
            generate(docs, group, stats)
        rows = [
            ("commands and subcommands", stats.commands),
            ("  no arguments", stats.no_arguments),
            ("  scalars and tokens only", stats.flat),
            ("  needed an enum, oneof or message", stats.structured),
            ("enums generated", stats.enums),
            ("oneofs generated", stats.oneofs),
            ("  of which one member is required", stats.required_choices),
            ("nested messages generated", stats.messages),
            ("names repeated within one message", stats.duplicate_names),
            ("names that are not identifiers", sum(stats.rewritten_names.values())),
            ("names that are keywords somewhere", sum(stats.keyword_names.values())),
            ("commands marked deprecated", stats.deprecated),
            ("replies described by the metadata", stats.replies_described),
        ]
        for label, value in rows:
            print(f"{label:<36}{value:>5}")
        print("keywords:", ", ".join(f"{k} x{v}" for k, v in stats.keyword_names.most_common()))
        print("not identifiers:", ", ".join(f"{k} x{v}" for k, v in stats.rewritten_names.most_common()))
        return
    if len(sys.argv) != 2 or sys.argv[1] not in groups:
        sys.exit(f"usage: protogen.py --stats | <group>\ngroups: {' '.join(groups)}")
    sys.stdout.write(generate(docs, sys.argv[1], Stats()))


if __name__ == "__main__":
    main()
