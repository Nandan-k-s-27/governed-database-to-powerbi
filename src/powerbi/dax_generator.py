"""DAX measure formatting & TMDL syntax utilities."""

from __future__ import annotations

from src.modeling.specs import FactMeasureSpec


def tmdl_quote_name(name: str) -> str:
    """Quote TMDL identifiers that contain spaces, punctuation, or reserved tokens."""
    if all(c.isalnum() or c == "_" for c in name) and name and not name[0].isdigit():
        return name
    escaped = name.replace("'", "''")
    return f"'{escaped}'"


def render_measure_tmdl(measure: FactMeasureSpec) -> str:
    """Render a single DAX measure block with valid TMDL indentation."""
    q_name = tmdl_quote_name(measure.name)
    expr_lines = measure.dax_expression.strip().splitlines()
    lines: list[str] = []
    if measure.description:
        lines.append(f"\t/// {measure.description.strip()}")
    if len(expr_lines) == 1:
        lines.append(f"\tmeasure {q_name} = {expr_lines[0]}")
    else:
        lines.append(f"\tmeasure {q_name} =")
        for el in expr_lines:
            lines.append(f"\t\t\t{el}")
    if measure.format_string:
        lines.append(f"\t\tformatString: {measure.format_string}")
    if measure.display_folder:
        lines.append(f"\t\tdisplayFolder: {measure.display_folder}")
    lines.append("")
    return "\n".join(lines)
