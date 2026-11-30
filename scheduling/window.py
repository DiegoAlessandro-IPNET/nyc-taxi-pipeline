from __future__ import annotations

from datetime import date


def previous_month(today: date | None = None) -> str:
    """Devolve o mês civil anterior a `today`, no formato YYYY-MM."""
    raise NotImplementedError("Calcule o mês anterior para a execução agendada.")
