"""Deterministic synthetic data used for smoke tests and demos.

The generated ZIPs mimic the layout, encoding and member naming of the official
Receita Federal files closely enough to exercise every transformation,
including rejected rows, a duplicate partner, an orphan establishment and
foreign partners.
"""

from __future__ import annotations

import csv
import io
import zipfile
from pathlib import Path
from typing import Any

from .config import Settings
from .logging import get_logger

logger = get_logger(__name__)

N_COMPANIES = 200
PORTES = ("03", "01", "05", "00", "03")
ZIP_DATE = (2023, 5, 13, 15, 18, 0)
GOLD_MEMBER_NAMES = {
    "empresas": "K3241.K03200Y0.D30513.EMPRECSV",
    "socios": "K3241.K03200Y0.D30513.SOCIOCSV",
    "estabelecimentos": "K3241.K03200Y0.D30513.ESTABELE",
}


def _brl(value_cents: int) -> str:
    reais, cents = divmod(value_cents, 100)
    return f"{reais:,}".replace(",", ".") + f",{cents:02d}"


def _establishment_tail() -> list[str]:
    """The 27 establishment columns this pipeline does not need."""
    return [""] * 27


def build_sample() -> dict[str, Any]:
    """Build the in-memory sample rows plus the expected gold result."""

    empresas: list[list[str]] = []
    socios: list[list[str]] = []
    estabelecimentos: list[list[str]] = []

    expected_gold: dict[str, dict[str, Any]] = {}
    foreign_roots: set[str] = set()

    for index in range(1, N_COMPANIES + 1):
        root = f"{index:08d}"
        porte = PORTES[(index - 1) % len(PORTES)]
        natureza = "2062" if index % 2 else "2135"
        qualificacao = "49" if index % 2 else "50"
        capital = _brl(index * 123_456)
        razao = f"EMPRESA {index:03d} LTDA"
        if index == 1:
            razao = "ALFA; COMERCIO LTDA"
        elif index == 2:
            razao = 'EMPRESA "BETA" SERVICOS LTDA'

        empresas.append([root, razao, natureza, qualificacao, capital, porte, ""])

        base_partners = index % 4
        has_foreign = index % 7 == 0
        partner_count = base_partners + (1 if has_foreign else 0)
        if has_foreign:
            foreign_roots.add(root)

        for partner in range(base_partners):
            if partner % 3 == 0:
                document = f"***{(index * 7919 + partner) % 1_000_000:06d}**"
                tipo = "2"
                name = "JOSÉ DA SILVA" if index == 1 else f"SOCIO PF {index:03d}-{partner}"
            elif partner % 3 == 1:
                document = f"{index:08d}0001{(index % 90) + 10:02d}"
                tipo = "1"
                name = f"EMPRESA SOCIA {index:03d}-{partner} LTDA"
            else:
                document = f"{(index * 104_729 + partner) % 10**11:011d}"
                tipo = "2"
                name = f"SOCIO CPF {index:03d}-{partner}"

            socios.append(
                [
                    root,
                    tipo,
                    name,
                    document,
                    "49",
                    "20200101",
                    "",
                    "***000000**",
                    "",
                    "00",
                    "5",
                ]
            )

        if has_foreign:
            socios.append(
                [
                    root,
                    "3",
                    f"FOREIGN HOLDING {index:03d} LTD",
                    "",
                    "37",
                    "20190101",
                    "249",
                    "***999999**",
                    "JOHN DOE",
                    "17",
                    "0",
                ]
            )

        establishments_for_company = 1 + (index % 3)
        for order in range(1, establishments_for_company + 1):
            full_cnpj = f"{root}{order:04d}00"
            estabelecimentos.append([root, f"{order:04d}", "00", *_establishment_tail()])
            expected_gold[full_cnpj] = {
                "cnpj_basico": root,
                "qtde_socios": partner_count,
                "flag_socio_estrangeiro": has_foreign,
                "doc_alvo": porte == "03" and partner_count > 1,
            }

    # Exact duplicate partner row: silver must remove it before aggregation.
    socios.append(list(socios[0]))
    socios.append(["00000001", "9", "TIPO INVALIDO", "", "00", "", "", "", "", "00", "0"])

    # Company without any establishment: it must not appear in gold.
    empresas.append(["00000201", "SEM ESTABELECIMENTO LTDA", "2062", "49", "1000,00", "03", ""])

    # Invalid company: rejected in silver, so it contributes nothing to gold.
    empresas.append(["99999998", "PORTE INVALIDO LTDA", "2062", "49", "100,00", "09", ""])

    # Orphan establishment (no matching Empresas row).
    orphan_cnpj = "99999999000100"
    estabelecimentos.append(["99999999", "0001", "00", *_establishment_tail()])

    # Invalid DV: rejected in silver.
    estabelecimentos.append(["00000002", "0009", "XX", *_establishment_tail()])

    doc_alvo_true = sum(1 for item in expected_gold.values() if item["doc_alvo"])
    foreign_true = sum(1 for item in expected_gold.values() if item["flag_socio_estrangeiro"])

    return {
        "rows": {
            "empresas": empresas,
            "socios": socios,
            "estabelecimentos": estabelecimentos,
        },
        "expected": {
            "gold": expected_gold,
            "gold_rows": len(expected_gold),
            "doc_alvo_true": doc_alvo_true,
            "flag_socio_estrangeiro_true": foreign_true,
            "orphan_cnpjs": [orphan_cnpj],
            "foreign_roots": sorted(foreign_roots),
            "rejected": {"empresas": 1, "socios": 1, "estabelecimentos": 1},
            "duplicate_socios_removed": 1,
        },
    }


def _write_zip(path: Path, member: str, rows: list[list[str]]) -> None:
    buffer = io.StringIO()
    writer = csv.writer(
        buffer,
        delimiter=";",
        quotechar='"',
        quoting=csv.QUOTE_ALL,
        lineterminator="\r\n",
    )
    writer.writerows(rows)
    payload = buffer.getvalue().encode("latin-1")

    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".part")
    with zipfile.ZipFile(temporary, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        info = zipfile.ZipInfo(member, date_time=ZIP_DATE)
        info.compress_type = zipfile.ZIP_DEFLATED
        info.external_attr = 0o644 << 16
        archive.writestr(info, payload)
    temporary.replace(path)


def generate_sample(settings: Settings) -> dict[str, Any]:
    """Write sample ZIPs into the configured local source directory."""

    sample = build_sample()
    settings.source_dir.mkdir(parents=True, exist_ok=True)
    for dataset, rows in sample["rows"].items():
        filename = f"{dataset.capitalize()}0.zip"
        path = settings.source_dir / filename
        _write_zip(path, GOLD_MEMBER_NAMES[dataset], rows)
        logger.info(
            "sample file written",
            extra={"dataset": dataset, "path": str(path), "rows": len(rows)},
        )
    expected = sample["expected"]
    return {
        "source_dir": str(settings.source_dir),
        "files": {
            dataset: str(settings.source_dir / f"{dataset.capitalize()}0.zip")
            for dataset in sample["rows"]
        },
        "row_counts": {dataset: len(rows) for dataset, rows in sample["rows"].items()},
        "expected": {
            "gold_rows": expected["gold_rows"],
            "doc_alvo_true": expected["doc_alvo_true"],
            "flag_socio_estrangeiro_true": expected["flag_socio_estrangeiro_true"],
            "orphan_cnpjs": expected["orphan_cnpjs"],
            "rejected": expected["rejected"],
            "duplicate_socios_removed": expected["duplicate_socios_removed"],
        },
    }
