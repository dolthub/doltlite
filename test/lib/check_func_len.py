#!/usr/bin/env python3
"""#ifdef-aware C function-length checker for DoltLite-owned sources.

Scans owned .c files in a given source directory (doltlite*.c, prolly*.c,
chunk*.c, sortkey.c, pager_shim.c) and flags any top-level C function
definition whose length (signature start line to closing '}' line inclusive)
exceeds --max-lines (default: 200). Zero grandfather exceptions.

Comments (// and /* ... */), string literals ("..."), and char literals ('...')
are stripped while preserving exact line numbers and backslash continuations.
Preprocessor #if / #ifdef / #ifndef / #elif / #else / #endif stacks save and
restore parser state across branches so alternate opening/closing braces never
cause brace-depth drift.
"""
from __future__ import annotations

import argparse
import glob
import os
import re
import sys

OWNED_PATTERNS = (
    "doltlite*.c",
    "prolly*.c",
    "chunk*.c",
    "sortkey.c",
    "pager_shim.c",
)

# Match block comments, line comments (with \\\n continuations), double-quoted
# strings, and single-quoted char literals in a single left-to-right pass.
STRIP_RE = re.compile(
    r"/\*[\s\S]*?(?:\*/|$)"
    r"|//(?:\\(?:\r?\n)|[^\n])*"
    r'|"(?:\\(?:\r?\n|.)|[^"\\\n])*"?'
    r"|'(?:\\(?:\r?\n|.)|[^'\\\n])*'?"
)

# Replace every character except '\n' and a line-continuation '\' before \r?\n.
CONT_KEEP_RE = re.compile(r"[^\n\\]|\\(?!\r?\n)")

KEYWORDS_NOT_FUNC = frozenset({
    "if",
    "for",
    "while",
    "switch",
    "return",
    "sizeof",
    "case",
    "else",
    "do",
    "struct",
    "union",
    "enum",
    "typedef",
    "typeof",
    "__typeof__",
    "__attribute__",
    "__attribute",
    "__alignof__",
    "_Alignas",
    "_Static_assert",
})

IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
TOKEN_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*|[{}();=,*]")
PP_RE = re.compile(r"#\s*(ifdef|ifndef|if|elif|else|endif)\b(.*)")
ZERO_COND_RE = re.compile(r"^\(?\s*0\s*\)?$")


def strip_c_preserving_lines(text: str) -> str:
    """Strip C comments and string/char literals while preserving line numbers."""
    def repl(match: re.Match[str]) -> str:
        seg = match.group(0)
        if "\n" not in seg:
            return " "
        return CONT_KEEP_RE.sub(" ", seg)

    return STRIP_RE.sub(repl, text)


def parse_header_func(tokens: list[tuple[str, int]]) -> tuple[str, int] | None:
    """Identify a top-level C function definition header preceding '{'.

    Returns (func_name, signature_start_line), or None if the tokens describe a
    non-function block (struct/union/enum, variable/table initializer, etc.).
    """
    if not tokens:
        return None

    pdepth = 0
    paren_groups: list[tuple[int, int]] = []
    open_stack: list[int] = []
    for idx, (tok, _ln) in enumerate(tokens):
        if tok == "(":
            if pdepth == 0:
                open_stack.append(idx)
            pdepth += 1
        elif tok == ")":
            pdepth -= 1
            if pdepth < 0:
                return None
            if pdepth == 0 and open_stack:
                paren_groups.append((open_stack.pop(), idx))

    if pdepth != 0 or not paren_groups:
        return None

    # A C function header must end with ')' (parameter list or trailing attr).
    if paren_groups[-1][1] != len(tokens) - 1:
        return None

    # Find the parameter-list paren group, skipping trailing __attribute__((...)).
    param_group = None
    for oi, ci in reversed(paren_groups):
        if oi > 0 and tokens[oi - 1][0] in ("__attribute__", "__attribute"):
            continue
        param_group = (oi, ci)
        break
    if param_group is None:
        return None

    oi, _ci = param_group
    if oi == 0:
        return None

    name_idx = oi - 1
    name_tok = tokens[name_idx][0]
    sig_search_end = name_idx

    if name_tok == ")":
        # Handle function returning a function pointer: `ret (*name(args))(args2)`
        prev_groups = [g for g in paren_groups if g[1] == name_idx]
        if not prev_groups:
            return None
        goi, gci = prev_groups[0]
        found = None
        for k in range(goi + 1, gci - 1):
            if (
                tokens[k + 1][0] == "("
                and IDENT_RE.match(tokens[k][0])
                and tokens[k][0] not in KEYWORDS_NOT_FUNC
            ):
                found = tokens[k][0]
                break
        if found is None:
            return None
        name_tok = found
        sig_search_end = goi
    else:
        if not IDENT_RE.match(name_tok) or name_tok in KEYWORDS_NOT_FUNC:
            return None

    # Walk backwards from sig_search_end - 1 to locate the signature start line.
    # Stop at an unrelated ')' or ',' (e.g., an un-semicoloned top-level macro
    # invocation immediately preceding the function). Reject '=' or 'typedef'.
    sig_start = sig_search_end
    k = sig_search_end - 1
    while k >= 0:
        tok = tokens[k][0]
        if tok == ")":
            matching = [g for g in paren_groups if g[1] == k]
            if matching:
                goi = matching[0][0]
                if goi > 0 and tokens[goi - 1][0] in (
                    "__attribute__",
                    "__attribute",
                    "typeof",
                    "__typeof__",
                ):
                    sig_start = goi - 1
                    k = goi - 2
                    continue
            break
        if tok == ",":
            break
        if tok in ("=", "typedef"):
            return None
        sig_start = k
        k -= 1

    # Require at least one return-type / storage-class specifier before name.
    if sig_start >= sig_search_end:
        return None

    return (name_tok, tokens[sig_start][1])


def scan_file(path: str) -> list[tuple[str, str, int, int, int]]:
    """Return list of (path, name, start_line, end_line, length) for path."""
    with open(path, encoding="utf-8", errors="replace") as fh:
        raw = fh.read()

    clean = strip_c_preserving_lines(raw)
    lines = clean.splitlines()

    depth = 0
    in_func: tuple[str, int] | None = None
    header_toks: list[tuple[str, int]] = []
    # Each entry: [entry_state, branch_end_states, is_dead_branch]
    pp_stack: list[list] = []
    dead_count = 0
    in_pp_cont = False
    funcs: list[tuple[str, str, int, int, int]] = []

    def save_state():
        return (depth, in_func, list(header_toks))

    def restore_state(st):
        nonlocal depth, in_func, header_toks
        depth, in_func, header_toks = st[0], st[1], list(st[2])

    for lineno, line in enumerate(lines, 1):
        if in_pp_cont:
            in_pp_cont = line.rstrip().endswith("\\")
            continue

        stripped = line.lstrip()
        if not stripped:
            continue

        if stripped[0] == "#":
            in_pp_cont = line.rstrip().endswith("\\")
            m = PP_RE.match(stripped)
            if m:
                kw, rest = m.group(1), m.group(2).strip()
                if kw in ("if", "ifdef", "ifndef"):
                    dead_now = kw == "if" and ZERO_COND_RE.match(rest) is not None
                    if dead_now:
                        dead_count += 1
                    pp_stack.append([save_state(), [], dead_now])
                elif kw in ("elif", "else") and pp_stack:
                    entry = pp_stack[-1]
                    if not entry[2]:
                        entry[1].append(save_state())
                    else:
                        dead_count -= 1
                    dead_now = kw == "elif" and ZERO_COND_RE.match(rest) is not None
                    if dead_now:
                        dead_count += 1
                    entry[2] = dead_now
                    restore_state(entry[0])
                elif kw == "endif" and pp_stack:
                    entry = pp_stack.pop()
                    if not entry[2]:
                        entry[1].append(save_state())
                    else:
                        dead_count -= 1
                    ends = entry[1]
                    if not ends:
                        restore_state(entry[0])
                    else:
                        chosen = ends[0]
                        if (
                            all(e[0] == chosen[0] for e in ends)
                            and chosen[1] is not None
                        ):
                            starts = [e[1][1] for e in ends if e[1] is not None]
                            if starts:
                                chosen = (
                                    chosen[0],
                                    (chosen[1][0], min(starts)),
                                    chosen[2],
                                )
                        restore_state(chosen)
            continue

        if dead_count:
            continue

        # Fast path inside function/struct bodies when depth cannot hit 0 on this line.
        if depth > 0:
            if "{" not in stripped and "}" not in stripped:
                continue
            n_open = stripped.count("{")
            n_close = stripped.count("}")
            if depth - n_close > 0:
                depth += n_open - n_close
                continue

        for m in TOKEN_RE.finditer(stripped):
            tok = m.group(0)
            if tok == "{":
                if depth == 0:
                    res = parse_header_func(header_toks)
                    if res is not None:
                        in_func = res
                    header_toks = []
                depth += 1
            elif tok == "}":
                if depth > 0:
                    depth -= 1
                    if depth == 0:
                        if in_func is not None:
                            name, start_ln = in_func
                            funcs.append(
                                (path, name, start_ln, lineno, lineno - start_ln + 1)
                            )
                            in_func = None
                        header_toks = []
            elif tok == ";":
                if depth == 0:
                    header_toks = []
            else:
                if depth == 0:
                    header_toks.append((tok, lineno))

    return funcs


def collect_files(srcdir: str) -> list[str]:
    base = srcdir.rstrip("/") or "/"
    found: set[str] = set()
    for pat in OWNED_PATTERNS:
        for path in glob.glob(os.path.join(base, pat)):
            if os.path.isfile(path):
                found.add(path)
    return sorted(found)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        description="Check C function lengths in owned DoltLite sources."
    )
    parser.add_argument(
        "srcdir",
        nargs="?",
        default="src",
        help="Source directory to scan (default: src)",
    )
    parser.add_argument(
        "--max-lines",
        type=int,
        default=200,
        help="Maximum allowed lines per function inclusive (default: 200)",
    )
    parser.add_argument(
        "--top",
        type=int,
        default=0,
        help="Diagnostic mode: print the top N longest functions and exit 0",
    )
    args = parser.parse_args(argv)

    if not os.path.isdir(args.srcdir):
        print(f"check_func_len.py: not a directory: {args.srcdir}", file=sys.stderr)
        return 2

    files = collect_files(args.srcdir)
    all_funcs: list[tuple[str, str, int, int, int]] = []
    for path in files:
        all_funcs.extend(scan_file(path))

    if args.top > 0:
        ranked = sorted(all_funcs, key=lambda x: (-x[4], x[0], x[2]))
        for path, name, start_ln, end_ln, length in ranked[: args.top]:
            print(f"{length:4d}  {path}:{start_ln}-{end_ln}  {name}")
        return 0

    violations = [f for f in all_funcs if f[4] > args.max_lines]
    for path, name, start_ln, end_ln, length in violations:
        print(
            f"{path}:{start_ln}-{end_ln}: function {name} is {length} lines"
            f" \u2014 must stay at or below {args.max_lines} lines"
        )

    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
