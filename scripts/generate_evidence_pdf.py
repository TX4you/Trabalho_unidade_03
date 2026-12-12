"""Gera evidencias.pdf na raiz do projeto a partir de evidencias reais validadas via ReportLab."""

from __future__ import annotations

import argparse
import io
import json
import math
import os
import re
import sys
import textwrap
from pathlib import Path
from typing import Any

from PIL import Image as PILImage
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER, TA_JUSTIFY, TA_LEFT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import cm
from reportlab.lib.utils import ImageReader
from reportlab.pdfgen import canvas
from reportlab.platypus import (
    Image,
    KeepTogether,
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
PLACEHOLDER_RE = re.compile(r"\b(PENDENTE|PREENCHER_[A-Z0-9_]+)\b")
MAX_LOG_LINES = 85
MAX_LINE_WIDTH = 102

# Limite de razao altura/largura acima do qual a apresentacao da captura e dividida em fatias consecutivas
LONG_IMAGE_RATIO_THRESHOLD = 1.8
SLICE_TARGET_RATIO = 1.05
SLICE_OVERLAP_PX = 36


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
    """Valida evidencias obrigatorias, ausencia de placeholders e protecao contra vazamento."""
    errors: list[str] = []
    secrets = _load_env_secrets()

    manifest_raw = json.dumps(manifest, ensure_ascii=False)
    _check_secret_leak(manifest_raw, "manifest.json", secrets, errors)

    placeholder_match = PLACEHOLDER_RE.search(manifest_raw)
    if placeholder_match:
        errors.append(
            f"Placeholder pendente detectado em manifest.json: '{placeholder_match.group(0)}'."
        )

    cenarios = manifest.get("cenarios") or {}
    for key in ("coleta_real", "falha_parcial_controlada", "falha_chave_invalida", "teste_alerta"):
        cen = cenarios.get(key)
        if not isinstance(cen, dict):
            errors.append(f"Cenario obrigatorio '{key}' ausente no manifest.json.")
            continue
        if not str(cen.get("coleta_run_id") or "").strip():
            errors.append(f"Cenario '{key}' sem 'coleta_run_id' preenchido.")
        if not str(cen.get("data_referencia") or "").strip():
            errors.append(f"Cenario '{key}' sem 'data_referencia' preenchida.")
        if key != "falha_chave_invalida" and not str(cen.get("indenizacao_run_id") or "").strip():
            errors.append(f"Cenario '{key}' sem 'indenizacao_run_id' preenchido.")

    grupos = manifest.get("grupos_evidencia") or []
    if len(grupos) < 7:
        errors.append(f"Manifesto deve conter ao menos 7 grupos (encontrados: {len(grupos)}).")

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
            if art.get("obrigatorio", False):
                if not path.is_file() or path.stat().st_size == 0:
                    errors.append(f"[{gid}] Artefato textual obrigatorio ausente ou vazio: {rel}")
                    continue
            if path.is_file() and path.stat().st_size > 0:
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
        wrapped_lines = (
            head
            + [f"... [{omitted} linhas omitidas para legibilidade — vide artefato completo] ..."]
            + tail
        )
    return "\n".join(wrapped_lines)


def _build_image_blocks(
    path: Path,
    grupo_id: str,
    legenda: str,
    categoria: str,
    usable_width: float,
    badge_style: ParagraphStyle,
    caption_style: ParagraphStyle,
) -> list[Any]:
    """Cria blocos KeepTogether de imagem+legenda.

    Capturas muito longas (ex.: 05b_indenizacao_disparada_logs.png) sao divididas
    em memoria em partes consecutivas legiveis, preservando o arquivo original intacto.
    """
    blocks: list[Any] = []
    with PILImage.open(path) as img:
        img_w, img_h = img.size
        ratio = img_h / float(img_w)

        if ratio <= LONG_IMAGE_RATIO_THRESHOLD:
            max_h = 13.5 * cm if ratio > 1.0 else 9.8 * cm
            scale = min(usable_width / float(img_w), max_h / float(img_h), 1.0)
            rl_img = Image(str(path), width=img_w * scale, height=img_h * scale)
            rl_img.hAlign = "CENTER"
            items = [
                Paragraph(f"<b>{categoria}</b>", badge_style),
                rl_img,
                Paragraph(f"Figura ({grupo_id}): {legenda}", caption_style),
                Spacer(1, 0.25 * cm),
            ]
            blocks.append(KeepTogether(items))
            return blocks

        # Divisao em memoria para capturas verticais longas (sem alterar o PNG original)
        target_slice_h = int(img_w * SLICE_TARGET_RATIO)
        num_parts = max(2, math.ceil(img_h / float(target_slice_h)))
        step = math.ceil(img_h / float(num_parts))

        for part_idx in range(num_parts):
            top = max(0, part_idx * step - (SLICE_OVERLAP_PX if part_idx > 0 else 0))
            bottom = min(img_h, (part_idx + 1) * step)
            cropped = img.crop((0, top, img_w, bottom))

            buf = io.BytesIO()
            cropped.save(buf, format="PNG")
            buf.seek(0)

            cw, ch = cropped.size
            max_h = 19.5 * cm
            scale = min(usable_width / float(cw), max_h / float(ch), 1.0)
            rl_img = Image(buf, width=cw * scale, height=ch * scale)
            rl_img.hAlign = "CENTER"

            part_label = f" (Parte {part_idx + 1}/{num_parts})"
            items = [
                Paragraph(f"<b>{categoria}</b> — Visualização contínua{part_label}", badge_style),
                rl_img,
                Paragraph(f"Figura ({grupo_id}): {legenda}{part_label}", caption_style),
                Spacer(1, 0.25 * cm),
            ]
            blocks.append(KeepTogether(items))

    return blocks


def _fmt_metric(val: Any) -> str:
    return "—" if val is None else str(val)


def build_pdf(manifest: dict[str, Any], output_path: Path, root_dir: Path) -> None:
    styles = getSampleStyleSheet()
    title_style = ParagraphStyle(
        "CoverTitle",
        parent=styles["Title"],
        fontSize=21,
        leading=27,
        alignment=TA_CENTER,
        textColor=colors.HexColor("#1B365D"),
        spaceAfter=12,
    )
    subtitle_style = ParagraphStyle(
        "CoverSubtitle",
        parent=styles["Heading2"],
        fontSize=12.5,
        leading=17,
        alignment=TA_CENTER,
        textColor=colors.HexColor("#444444"),
        spaceAfter=16,
    )
    h1_style = ParagraphStyle(
        "SectionH1",
        parent=styles["Heading1"],
        fontSize=13.5,
        leading=17.5,
        textColor=colors.HexColor("#1B365D"),
        spaceBefore=6,
        spaceAfter=6,
    )
    h2_style = ParagraphStyle(
        "SectionH2",
        parent=styles["Heading2"],
        fontSize=10.5,
        leading=14,
        textColor=colors.HexColor("#2C5282"),
        spaceBefore=8,
        spaceAfter=4,
    )
    body_style = ParagraphStyle(
        "BodyTextPT",
        parent=styles["BodyText"],
        fontSize=9.2,
        leading=13.2,
        alignment=TA_JUSTIFY,
        spaceAfter=5,
    )
    note_style = ParagraphStyle(
        "NotePT",
        parent=styles["BodyText"],
        fontSize=8.3,
        leading=11.5,
        alignment=TA_JUSTIFY,
        textColor=colors.HexColor("#4A5568"),
        spaceBefore=4,
        spaceAfter=6,
    )
    badge_style = ParagraphStyle(
        "Badge",
        parent=styles["BodyText"],
        fontSize=8.0,
        leading=10.5,
        alignment=TA_LEFT,
        textColor=colors.HexColor("#2B6CB0"),
        spaceBefore=4,
        spaceAfter=3,
    )
    caption_style = ParagraphStyle(
        "Caption",
        parent=styles["Italic"],
        fontSize=8.3,
        leading=11,
        alignment=TA_CENTER,
        textColor=colors.HexColor("#4A5568"),
        spaceBefore=4,
        spaceAfter=6,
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
    cell_style = ParagraphStyle(
        "TableCell",
        parent=styles["BodyText"],
        fontSize=7.2,
        leading=9.2,
        alignment=TA_LEFT,
    )

    doc = SimpleDocTemplate(
        str(output_path),
        pagesize=A4,
        leftMargin=1.8 * cm,
        rightMargin=1.8 * cm,
        topMargin=2.0 * cm,
        bottomMargin=1.9 * cm,
        title=manifest.get("metadata", {}).get("titulo", "Evidências — Calango Agro"),
    )

    story: list[Any] = []
    meta = manifest.get("metadata", {})

    # 1. Capa academica
    story.append(Spacer(1, 2.8 * cm))
    story.append(Paragraph(meta.get("instituicao", ""), subtitle_style))
    story.append(Paragraph(meta.get("disciplina", ""), subtitle_style))
    story.append(Spacer(1, 0.8 * cm))
    story.append(Paragraph(meta.get("titulo", ""), title_style))
    story.append(Paragraph(meta.get("subtitulo", ""), subtitle_style))
    story.append(Spacer(1, 1.8 * cm))

    cover_fields = [
        ("Aluno", meta.get("aluno")),
        ("Instituição", meta.get("instituicao")),
        ("Disciplina", meta.get("disciplina")),
        ("Trabalho", meta.get("trabalho")),
        ("Projeto", meta.get("projeto")),
        ("Turma", meta.get("turma")),
        ("Data", meta.get("data_geracao")),
        ("Repositório", meta.get("repositorio_url")),
    ]
    cover_rows = [[label, str(val)] for label, val in cover_fields if val and str(val).strip()]
    cover_table = Table(cover_rows, colWidths=[3.8 * cm, 13.4 * cm])
    cover_table.setStyle(
        TableStyle(
            [
                ("FONTNAME", (0, 0), (0, -1), "Helvetica-Bold"),
                ("FONTNAME", (1, 0), (1, -1), "Helvetica"),
                ("FONTSIZE", (0, 0), (-1, -1), 9.8),
                ("TEXTCOLOR", (0, 0), (0, -1), colors.HexColor("#1B365D")),
                ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#CBD5E0")),
                ("BACKGROUND", (0, 0), (0, -1), colors.HexColor("#EDF2F7")),
                ("PADDING", (0, 0), (-1, -1), 6.5),
            ]
        )
    )
    story.append(cover_table)
    story.append(PageBreak())

    # 2. Arquitetura, cenarios homologados e auditoria consolidada
    story.append(Paragraph("Arquitetura Resumida da Solução", h1_style))
    for bullet in manifest.get("arquitetura_resumo", []):
        story.append(Paragraph(f"• {bullet}", body_style))

    story.append(Spacer(1, 0.3 * cm))
    story.append(Paragraph("Resultados Homologados por Cenário (2026-12-12)", h1_style))

    cenarios = manifest.get("cenarios", {})
    cen_order = ("coleta_real", "falha_parcial_controlada", "falha_chave_invalida", "teste_alerta")
    res_rows = [
        [
            "Cenário",
            "Tipo",
            "OK",
            "Susp.",
            "Falhas",
            "Inden.",
            "Alert.",
            "Manual",
            "Normal",
            "Valor (não somável)",
        ]
    ]
    for key in cen_order:
        c = cenarios.get(key, {})
        res_rows.append(
            [
                Paragraph(f"<b>{c.get('origem_cenario', key)}</b>", cell_style),
                str(c.get("tipo", "")),
                _fmt_metric(c.get("ok")),
                _fmt_metric(c.get("suspeitos")),
                _fmt_metric(c.get("falhas")),
                _fmt_metric(c.get("indenizacoes")),
                _fmt_metric(c.get("alertas")),
                _fmt_metric(c.get("manual")),
                _fmt_metric(c.get("normal")),
                str(c.get("valor_indenizacao_exibicao", "—")),
            ]
        )
    res_table = Table(
        res_rows,
        colWidths=[
            3.3 * cm,
            1.9 * cm,
            0.9 * cm,
            1.0 * cm,
            1.1 * cm,
            1.1 * cm,
            1.0 * cm,
            1.2 * cm,
            1.2 * cm,
            4.5 * cm,
        ],
    )
    res_table.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1B365D")),
                ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                ("FONTSIZE", (0, 0), (-1, -1), 7.2),
                ("ALIGN", (2, 0), (8, -1), "RIGHT"),
                ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#CBD5E0")),
                ("BACKGROUND", (0, 1), (-1, 1), colors.HexColor("#EBF8FF")),
                ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
                ("PADDING", (0, 0), (-1, -1), 4.5),
            ]
        )
    )
    story.append(res_table)
    story.append(
        Paragraph(
            "<b>Nota financeira:</b> Apenas o cenário <b>REAL</b> (R$ 293.550,00 em 11 apólices) "
            "representa o resultado financeiro real do dia. Os valores de <b>TESTE_FALHA_PARCIAL</b> "
            "e <b>TESTE_ALERTA</b> pertencem a cenários controlados isolados e <b>não devem ser somados</b> "
            "como resultado financeiro real.",
            note_style,
        )
    )

    story.append(Paragraph("Identificadores Homologados (UUIDs das Execuções)", h2_style))
    uuid_rows = [["Cenário", "Tipo", "coleta_run_id", "indenizacao_run_id"]]
    for key in cen_order:
        c = cenarios.get(key, {})
        ind_val = c.get("indenizacao_run_id")
        uuid_rows.append(
            [
                Paragraph(f"<b>{c.get('origem_cenario', key)}</b>", cell_style),
                str(c.get("tipo", "")),
                Paragraph(str(c.get("coleta_run_id", "—")), cell_style),
                Paragraph(str(ind_val) if ind_val else "Nenhuma (sem disparo)", cell_style),
            ]
        )
    uuid_table = Table(uuid_rows, colWidths=[3.4 * cm, 2.0 * cm, 5.9 * cm, 5.9 * cm])
    uuid_table.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#2C5282")),
                ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                ("FONTSIZE", (0, 0), (-1, -1), 7.2),
                ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#CBD5E0")),
                ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
                ("PADDING", (0, 0), (-1, -1), 4.5),
            ]
        )
    )
    story.append(uuid_table)

    aud = manifest.get("auditoria_postgresql") or {}
    if aud:
        story.append(Spacer(1, 0.25 * cm))
        story.append(Paragraph("Auditoria Consolidada no PostgreSQL (calango_agro)", h2_style))
        aud_rows = [
            [
                "Coletas",
                "Snapshots",
                "Reg. Municipais",
                "Exec. Indenização",
                "Decisões",
                "Hashes Distintos",
                "Divergências",
            ],
            [
                str(aud.get("coletas", "-")),
                str(aud.get("snapshots", "-")),
                str(aud.get("registros_municipais", "-")),
                str(aud.get("execucoes_indenizacao", "-")),
                str(aud.get("decisoes", "-")),
                str(aud.get("hashes_distintos", "-")),
                str(aud.get("hashes_divergentes", "-")),
            ],
        ]
        aud_table = Table(aud_rows, colWidths=[2.0 * cm, 2.3 * cm, 2.8 * cm, 3.0 * cm, 2.2 * cm, 2.7 * cm, 2.2 * cm])
        aud_table.setStyle(
            TableStyle(
                [
                    ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1B365D")),
                    ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                    ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                    ("FONTSIZE", (0, 0), (-1, -1), 7.5),
                    ("ALIGN", (0, 0), (-1, -1), "CENTER"),
                    ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#CBD5E0")),
                    ("PADDING", (0, 0), (-1, -1), 4.5),
                ]
            )
        )
        story.append(aud_table)
        if aud.get("nota_sha256"):
            story.append(Paragraph(f"<b>Integridade SHA-256:</b> {aud['nota_sha256']}", note_style))

    # 3. Secoes das evidencias (G01..G08)
    usable_width = A4[0] - 3.6 * cm
    grupos = manifest.get("grupos_evidencia", [])

    for idx, grupo in enumerate(grupos, start=1):
        story.append(PageBreak())
        gid = grupo.get("id", f"G{idx:02d}")
        gcat = grupo.get("categoria", "")

        header_block: list[Any] = [
            Paragraph(grupo.get("titulo", f"Grupo {idx}"), h1_style),
            Paragraph(
                f"<b>Classificação:</b> {gcat} | <b>Requisito:</b> {grupo.get('requisito_pdf', '')}",
                body_style,
            ),
        ]

        cenario_key = grupo.get("cenario")
        if cenario_key and cenario_key in cenarios:
            cinfo = cenarios[cenario_key]
            ind_str = cinfo.get("indenizacao_run_id") or "Nenhuma (sem disparo)"
            header_block.append(
                Paragraph(
                    f"<b>Referência principal ({cinfo.get('origem_cenario', cenario_key)} — {cinfo.get('tipo', '')}):</b> "
                    f"Data {cinfo.get('data_referencia', '-')} | "
                    f"Coleta: <font name='Courier' size='8'>{cinfo.get('coleta_run_id', '-')}</font> | "
                    f"Indenização: <font name='Courier' size='8'>{ind_str}</font>",
                    note_style,
                )
            )

        screenshots = grupo.get("screenshots", [])
        rendered_first_with_header = False

        for shot in screenshots:
            shot_path = root_dir / shot["arquivo"]
            if not shot_path.is_file():
                continue

            shot_cat = shot.get("categoria") or gcat or "EVIDÊNCIA"
            shot_blocks = _build_image_blocks(
                path=shot_path,
                grupo_id=gid,
                legenda=shot.get("legenda", shot["arquivo"]),
                categoria=shot_cat,
                usable_width=usable_width,
                badge_style=badge_style,
                caption_style=caption_style,
            )

            if not rendered_first_with_header and shot_blocks:
                # Mantem o cabecalho da secao junto da primeira figura para evitar titulo orfao
                first_block = shot_blocks[0]
                combined = KeepTogether(header_block + list(first_block._content))
                story.append(combined)
                story.extend(shot_blocks[1:])
                rendered_first_with_header = True
            else:
                story.extend(shot_blocks)

        if not rendered_first_with_header:
            story.extend(header_block)

        for art in grupo.get("artefatos_texto", []):
            art_path = root_dir / art["arquivo"]
            if art_path.is_file() and art_path.stat().st_size > 0:
                story.append(Paragraph(art.get("titulo", art["arquivo"]), h2_style))
                raw = art_path.read_text(encoding="utf-8", errors="replace")
                story.append(Preformatted(_format_log_excerpt(raw), code_style))
                story.append(Spacer(1, 0.25 * cm))

    # 4. Conclusao
    story.append(PageBreak())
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
