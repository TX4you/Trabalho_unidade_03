"""Gera evidencias.pdf na raiz do projeto a partir de evidencias reais validadas via ReportLab."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import textwrap
from pathlib import Path
from typing import Any

from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER, TA_JUSTIFY, TA_LEFT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import cm
from reportlab.lib.utils import ImageReader
from reportlab.pdfgen import canvas
from reportlab.platypus import (
    Image,
    PageBreak,
    Paragraph,
    Preformatted,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_MANIFEST = ROOT_DIR / "docs" / "evidencias" / "manifest.json"
DEFAULT_OUTPUT = ROOT_DIR / "evidencias.pdf"

APPID_UNMASKED_RE = re.compile(r"(?i)appid=(?!\*\*\*)[^\s&\"']{6,}")
MAX_LOG_LINES = 85
MAX_LINE_WIDTH = 102


class NumberedCanvas(canvas.Canvas):
    """Canvas com cabecalho discreto e paginacao 'Pagina X de Y' a partir da pagina 2."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._saved_page_states: list[dict[str, Any]] = []

    def showPage(self) -> None:
        self._saved_page_states.append(dict(self.__dict__))
        self._startPage()

    def save(self) -> None:
        total_pages = len(self._saved_page_states)
        for state in self._saved_page_states:
            self.__dict__.update(state)
            self._draw_chrome(total_pages)
            super().showPage()
        super().save()

    def _draw_chrome(self, total_pages: int) -> None:
        page_num = self._pageNumber
        if page_num <= 1:
            return
        width, height = A4
        self.saveState()
        self.setStrokeColor(colors.HexColor("#CCCCCC"))
        self.setLineWidth(0.5)
        self.line(1.8 * cm, height - 1.5 * cm, width - 1.8 * cm, height - 1.5 * cm)
        self.line(1.8 * cm, 1.5 * cm, width - 1.8 * cm, 1.5 * cm)
        self.setFont("Helvetica", 8)
        self.setFillColor(colors.HexColor("#555555"))
        self.drawString(1.8 * cm, height - 1.3 * cm, "Calango Agro — Atividade 03 (Prefect 3.7.6)")
        self.drawRightString(width - 1.8 * cm, 1.0 * cm, f"Página {page_num} de {total_pages}")
        self.restoreState()


def _load_env_secrets() -> list[str]:
    """Carrega segredos locais do .env (se existir) apenas para bloqueio de vazamento."""
    secrets: list[str] = []
    env_path = ROOT_DIR / ".env"
    keys = (
        "OPENWEATHER_API_KEY",
        "CALANGO_DB_PASSWORD",
        "PREFECT_DB_PASSWORD",
        "POSTGRES_PASSWORD",
        "PREFECT_SERVER_ENCRYPTION_KEY",
    )
    for key in keys:
        val = os.getenv(key, "").strip()
        if len(val) >= 6 and not val.upper().startswith("TROCAR_"):
            secrets.append(val)

    if env_path.is_file():
        for raw_line in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            v = v.strip().strip('"').strip("'")
            if k in keys and len(v) >= 6 and not v.upper().startswith("TROCAR_"):
                secrets.append(v)

    return sorted(set(secrets))


def _check_secret_leak(content: str, label: str, secrets: list[str], errors: list[str]) -> None:
    if APPID_UNMASKED_RE.search(content):
        errors.append(f"[SEGURANCA] Padrao 'appid=' nao mascarado encontrado em {label}.")
    for secret in secrets:
        if secret in content:
            errors.append(f"[SEGURANCA] Credencial sensivel detectada em {label}.")


def validate_manifest(manifest: dict[str, Any], root_dir: Path) -> list[str]:
    """Valida presenca de todas as evidencias obrigatorias, metadados e ausencia de segredos."""
    errors: list[str] = []
    secrets = _load_env_secrets()

    cenarios = manifest.get("cenarios") or {}
    for key in ("coleta_real", "falha_chave_invalida"):
        cen = cenarios.get(key) or {}
        run_id = str(cen.get("coleta_run_id", "")).strip()
        data_ref = str(cen.get("data_referencia", "")).strip()
        if not run_id or run_id.upper() == "PENDENTE":
            errors.append(f"Cenario obrigatorio '{key}' sem 'coleta_run_id' preenchido no manifest.json.")
        if not data_ref or data_ref.upper() == "PENDENTE":
            errors.append(f"Cenario obrigatorio '{key}' sem 'data_referencia' preenchida no manifest.json.")

    coleta_real = cenarios.get("coleta_real") or {}
    ind_id = str(coleta_real.get("indenizacao_run_id", "")).strip()
    if not ind_id or ind_id.upper() == "PENDENTE":
        errors.append("Cenario obrigatorio 'coleta_real' sem 'indenizacao_run_id' preenchido.")

    grupos = manifest.get("grupos_evidencia") or []
    if len(grupos) < 7:
        errors.append(f"Manifesto deve conter os 7 grupos obrigatorios (encontrados: {len(grupos)}).")

    _check_secret_leak(json.dumps(manifest, ensure_ascii=False), "manifest.json", secrets, errors)

    for grupo in grupos:
        gid = grupo.get("id", "?")
        for shot in grupo.get("screenshots", []):
            rel = shot.get("arquivo", "")
            path = root_dir / rel
            if shot.get("obrigatorio", True):
                if not path.is_file() or path.stat().st_size == 0:
                    errors.append(f"[{gid}] Screenshot obrigatorio ausente ou vazio: {rel}")
                    continue
                try:
                    ImageReader(str(path)).getSize()
                except Exception as exc:
                    errors.append(f"[{gid}] Screenshot invalido ({rel}): {exc}")

        for art in grupo.get("artefatos_texto", []):
            rel = art.get("arquivo", "")
            path = root_dir / rel
            if art.get("obrigatorio", True):
                if not path.is_file() or path.stat().st_size == 0:
                    errors.append(f"[{gid}] Artefato textual obrigatorio ausente ou vazio: {rel}")
                    continue
                text = path.read_text(encoding="utf-8", errors="replace")
                _check_secret_leak(text, rel, secrets, errors)

    return errors


def _format_log_excerpt(raw_text: str) -> str:
    wrapped_lines: list[str] = []
    for line in raw_text.splitlines():
        if not line:
            wrapped_lines.append("")
            continue
        wrapped_lines.extend(
            textwrap.wrap(
                line,
                width=MAX_LINE_WIDTH,
                replace_whitespace=False,
                drop_whitespace=False,
            )
            or [""]
        )
    if len(wrapped_lines) > MAX_LOG_LINES:
        head = wrapped_lines[:60]
        tail = wrapped_lines[-20:]
        omitted = len(wrapped_lines) - len(head) - len(tail)
        wrapped_lines = head + [f"... [{omitted} linhas omitidas para legibilidade — vide artefato completo] ..."] + tail
    return "\n".join(wrapped_lines)


def _scaled_image(path: Path, max_width: float, max_height: float) -> Image:
    reader = ImageReader(str(path))
    img_w, img_h = reader.getSize()
    scale = min(max_width / float(img_w), max_height / float(img_h), 1.0)
    return Image(str(path), width=img_w * scale, height=img_h * scale)


def build_pdf(manifest: dict[str, Any], output_path: Path, root_dir: Path) -> None:
    styles = getSampleStyleSheet()
    title_style = ParagraphStyle(
        "CoverTitle",
        parent=styles["Title"],
        fontSize=22,
        leading=28,
        alignment=TA_CENTER,
        textColor=colors.HexColor("#1B365D"),
        spaceAfter=14,
    )
    subtitle_style = ParagraphStyle(
        "CoverSubtitle",
        parent=styles["Heading2"],
        fontSize=13,
        leading=18,
        alignment=TA_CENTER,
        textColor=colors.HexColor("#444444"),
        spaceAfter=24,
    )
    h1_style = ParagraphStyle(
        "SectionH1",
        parent=styles["Heading1"],
        fontSize=14,
        leading=18,
        textColor=colors.HexColor("#1B365D"),
        spaceBefore=10,
        spaceAfter=6,
    )
    h2_style = ParagraphStyle(
        "SectionH2",
        parent=styles["Heading2"],
        fontSize=11,
        leading=14,
        textColor=colors.HexColor("#2C5282"),
        spaceBefore=8,
        spaceAfter=4,
    )
    body_style = ParagraphStyle(
        "BodyTextPT",
        parent=styles["BodyText"],
        fontSize=9.5,
        leading=13.5,
        alignment=TA_JUSTIFY,
        spaceAfter=6,
    )
    caption_style = ParagraphStyle(
        "Caption",
        parent=styles["Italic"],
        fontSize=8.5,
        leading=11,
        alignment=TA_CENTER,
        textColor=colors.HexColor("#4A5568"),
        spaceBefore=4,
        spaceAfter=10,
    )
    code_style = ParagraphStyle(
        "CodeBlock",
        parent=styles["Code"],
        fontName="Courier",
        fontSize=7.0,
        leading=8.8,
        alignment=TA_LEFT,
        backColor=colors.HexColor("#F7FAFC"),
        borderColor=colors.HexColor("#CBD5E0"),
        borderWidth=0.5,
        borderPadding=6,
    )

    doc = SimpleDocTemplate(
        str(output_path),
        pagesize=A4,
        leftMargin=1.8 * cm,
        rightMargin=1.8 * cm,
        topMargin=2.0 * cm,
        bottomMargin=2.0 * cm,
        title=manifest.get("metadata", {}).get("titulo", "Evidências — Calango Agro"),
    )

    story: list[Any] = []
    meta = manifest.get("metadata", {})

    # 1. Capa academica
    story.append(Spacer(1, 3.2 * cm))
    story.append(Paragraph(meta.get("instituicao", ""), subtitle_style))
    story.append(Paragraph(meta.get("disciplina", ""), subtitle_style))
    story.append(Spacer(1, 1.0 * cm))
    story.append(Paragraph(meta.get("titulo", ""), title_style))
    story.append(Paragraph(meta.get("subtitulo", ""), subtitle_style))
    story.append(Spacer(1, 2.2 * cm))

    cover_rows = [
        ["Aluno(a)", meta.get("aluno", "")],
        ["Turma", meta.get("turma", "")],
        ["Data", meta.get("data_geracao", "")],
        ["Repositório", meta.get("repositorio_url", "")],
    ]
    cover_table = Table(cover_rows, colWidths=[3.8 * cm, 13.2 * cm])
    cover_table.setStyle(
        TableStyle(
            [
                ("FONTNAME", (0, 0), (0, -1), "Helvetica-Bold"),
                ("FONTNAME", (1, 0), (1, -1), "Helvetica"),
                ("FONTSIZE", (0, 0), (-1, -1), 10),
                ("TEXTCOLOR", (0, 0), (0, -1), colors.HexColor("#1B365D")),
                ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#CBD5E0")),
                ("BACKGROUND", (0, 0), (0, -1), colors.HexColor("#EDF2F7")),
                ("PADDING", (0, 0), (-1, -1), 7),
            ]
        )
    )
    story.append(cover_table)
    story.append(PageBreak())

    # 2. Arquitetura resumida e tabela de cenarios
    story.append(Paragraph("Arquitetura Resumida da Solução", h1_style))
    for bullet in manifest.get("arquitetura_resumo", []):
        story.append(Paragraph(f"• {bullet}", body_style))

    story.append(Spacer(1, 0.4 * cm))
    story.append(Paragraph("Identificação dos Cenários Executados", h1_style))
    cenarios = manifest.get("cenarios", {})
    cen_rows = [["Cenário", "Origem", "Data Ref.", "coleta_run_id", "indenizacao_run_id"]]
    for cname, cdata in cenarios.items():
        cen_rows.append(
            [
                cname,
                str(cdata.get("origem_cenario", "")),
                str(cdata.get("data_referencia", "")),
                str(cdata.get("coleta_run_id", "")),
                str(cdata.get("indenizacao_run_id", "")),
            ]
        )
    cen_table = Table(cen_rows, colWidths=[3.1 * cm, 2.8 * cm, 2.2 * cm, 4.6 * cm, 4.6 * cm])
    cen_table.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1B365D")),
                ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                ("FONTSIZE", (0, 0), (-1, -1), 7.5),
                ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#CBD5E0")),
                ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
                ("PADDING", (0, 0), (-1, -1), 5),
            ]
        )
    )
    story.append(cen_table)
    story.append(PageBreak())

    # 3. Secoes das 7 evidencias obrigatorias
    usable_width = A4[0] - 3.6 * cm
    max_img_height = 11.5 * cm

    for idx, grupo in enumerate(manifest.get("grupos_evidencia", []), start=1):
        story.append(Paragraph(grupo.get("titulo", f"Grupo {idx}"), h1_style))
        story.append(
            Paragraph(
                f"<b>Requisito do enunciado:</b> {grupo.get('requisito_pdf', '')}",
                body_style,
            )
        )

        cenario_key = grupo.get("cenario", "coleta_real")
        cinfo = cenarios.get(cenario_key, {})
        story.append(
            Paragraph(
                f"<b>Cenário:</b> {cinfo.get('origem_cenario', cenario_key)} | "
                f"<b>Data:</b> {cinfo.get('data_referencia', '-')} | "
                f"<b>Coleta Run ID:</b> {cinfo.get('coleta_run_id', '-')} | "
                f"<b>Indenização Run ID:</b> {cinfo.get('indenizacao_run_id', '-')}",
                body_style,
            )
        )

        for shot in grupo.get("screenshots", []):
            shot_path = root_dir / shot["arquivo"]
            if shot_path.is_file():
                story.append(Spacer(1, 0.2 * cm))
                story.append(_scaled_image(shot_path, usable_width, max_img_height))
                story.append(
                    Paragraph(
                        f"Figura ({grupo['id']}): {shot.get('legenda', shot['arquivo'])}",
                        caption_style,
                    )
                )

        for art in grupo.get("artefatos_texto", []):
            art_path = root_dir / art["arquivo"]
            if art_path.is_file():
                story.append(Paragraph(art.get("titulo", art["arquivo"]), h2_style))
                raw = art_path.read_text(encoding="utf-8", errors="replace")
                story.append(Preformatted(_format_log_excerpt(raw), code_style))
                story.append(Spacer(1, 0.3 * cm))

        story.append(PageBreak())

    # 4. Conclusao
    story.append(Paragraph("Conclusão", h1_style))
    story.append(Paragraph(manifest.get("conclusao", ""), body_style))

    doc.build(story, canvasmaker=NumberedCanvas)


def main() -> int:
    parser = argparse.ArgumentParser(description="Gera evidencias.pdf validando evidencias reais.")
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()

    if not args.manifest.is_file():
        print(f"[ERRO] Manifesto nao encontrado: {args.manifest}", file=sys.stderr)
        return 1

    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    errors = validate_manifest(manifest, ROOT_DIR)
    if errors:
        print(
            "[BLOQUEADO] Nao e possivel gerar evidencias.pdf definitivo com evidencias obrigatorias ausentes ou violacoes de seguranca:",
            file=sys.stderr,
        )
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    build_pdf(manifest, args.output, ROOT_DIR)
    print(f"[OK] PDF definitivo gerado com sucesso: {args.output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

