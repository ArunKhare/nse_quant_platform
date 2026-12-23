from pathlib import Path


def bundle_tests_to_md(
    tests_dir: str = "tests",
    output_file: str = "tests_bundle.md",
) -> None:
    root = Path(tests_dir)
    if not root.exists():
        raise FileNotFoundError(f"Directory not found: {root.resolve()}")

    excluded_dirs = {"__pycache__", ".pytest_cache", ".ruff_cache", ".mypy_cache"}

    py_files = sorted(path for path in root.rglob("*.py") if not any(part in excluded_dirs for part in path.parts))

    lines: list[str] = [
        "# Tests Bundle",
        "",
        f"Total files: {len(py_files)}",
        "",
        "## File Index",
        "",
    ]

    for file_path in py_files:
        rel_path = file_path.as_posix()
        lines.append(f"- `{rel_path}`")

    lines.append("")

    for file_path in py_files:
        rel_path = file_path.as_posix()
        content = file_path.read_text(encoding="utf-8", errors="replace")

        lines.extend(
            [
                "---",
                "",
                f"## `{rel_path}`",
                "",
                "```python",
                content.rstrip(),
                "```",
                "",
            ]
        )

    Path(output_file).write_text("\n".join(lines), encoding="utf-8")
    print(f"Created {output_file} with {len(py_files)} Python files.")


if __name__ == "__main__":
    bundle_tests_to_md()
