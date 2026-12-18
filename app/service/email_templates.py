"""Render transactional emails from the shared layout plus per-language message catalogs.

The layout files (`_base.html`, `_base.txt`, `_styles.css`) hold structure and styling, while
`_messages_<language>.json` supplies all display copy for every supported email kind. Adding a
language only requires dropping a new catalog next to the templates.
"""

from __future__ import annotations

from collections.abc import Mapping
import json
from pathlib import Path
from typing import Any, cast

from app.path import STATIC_DIR

from jinja2 import Environment, FileSystemLoader, Template, select_autoescape
from markupsafe import escape

DEFAULT_LANGUAGE = "en"
EMAIL_TEMPLATE_DIR = STATIC_DIR / "templates" / "email"
HTML_TEMPLATE_NAME = "_base.html"
TEXT_TEMPLATE_NAME = "_base.txt"
MESSAGE_FILE_PATTERN = "_messages_{language}.json"


def _format_tree(value: Any, placeholders: Mapping[str, Any], *, html: bool) -> Any:
    """Format placeholders recursively and mark text safe for the target template."""
    if isinstance(value, str):
        formatted = value.format_map(placeholders)
        # Messages are plain text; user-supplied placeholders are escaped only for HTML output.
        return escape(formatted) if html else formatted
    if isinstance(value, list):
        return [_format_tree(item, placeholders, html=html) for item in value]
    if isinstance(value, dict):
        return {key: _format_tree(item, placeholders, html=html) for key, item in value.items()}
    return value


class EmailTemplateRenderer:
    """Render localized emails by combining shared templates with message catalogs."""

    def __init__(self, template_dir: Path = EMAIL_TEMPLATE_DIR) -> None:
        self.template_dir = Path(template_dir)
        self.env = Environment(
            loader=FileSystemLoader(str(self.template_dir)),
            # HTML templates are autoescaped; plain-text templates (and the included CSS) are not.
            autoescape=select_autoescape(enabled_extensions=("html", "htm", "xml")),
            trim_blocks=True,
            lstrip_blocks=True,
        )
        self._message_cache: dict[str, tuple[int, dict[str, Any]]] = {}

    def available_languages(self) -> list[str]:
        """Return language codes that have a message catalog."""
        return sorted(path.stem.removeprefix("_messages_") for path in self.template_dir.glob("_messages_*.json"))

    def get_messages(self, language: str) -> dict[str, Any]:
        """Load a message catalog, reloading it when the file changes on disk."""
        path = self.template_dir / MESSAGE_FILE_PATTERN.format(language=language)
        if not path.is_file():
            raise FileNotFoundError(f"Message catalog not found for language: {language}")
        mtime = path.stat().st_mtime_ns
        cached = self._message_cache.get(language)
        if cached is not None and cached[0] == mtime:
            return cached[1]
        with path.open(encoding="utf-8") as file:
            messages: dict[str, Any] = json.load(file)
        self._message_cache[language] = (mtime, messages)
        return messages

    def available_kinds(self) -> list[str]:
        """Return email kinds defined in the default language catalog."""
        return list(self.get_messages(DEFAULT_LANGUAGE)["emails"])

    def _messages_for(
        self,
        kind: str,
        language: str,
        context: Mapping[str, Any],
        *,
        html: bool,
    ) -> dict[str, Any]:
        catalog = self.get_messages(language)
        try:
            email_messages = catalog["emails"][kind]
        except KeyError as e:
            raise KeyError(f"Email kind '{kind}' is not defined in language catalog '{language}'") from e
        placeholders = dict(context)
        placeholders["minutes"] = str(context.get("expiry_minutes", ""))
        combined = {
            "html_lang": catalog["html_lang"],
            "footer": catalog["footer"],
            **email_messages,
        }
        return cast(dict[str, Any], _format_tree(combined, placeholders, html=html))

    def render_html(self, kind: str, language: str, context: Mapping[str, Any]) -> str:
        """Render the HTML body of an email kind."""
        messages = self._messages_for(kind, language, context, html=True)
        template: Template = self.env.get_template(HTML_TEMPLATE_NAME)
        return template.render(
            messages=messages,
            code=context.get("code", ""),
            server_name=context.get("server_name", ""),
        )

    def render_text(self, kind: str, language: str, context: Mapping[str, Any]) -> str:
        """Render the plain-text body of an email kind."""
        messages = self._messages_for(kind, language, context, html=False)
        template: Template = self.env.get_template(TEXT_TEMPLATE_NAME)
        return template.render(
            messages=messages,
            code=context.get("code", ""),
            server_name=context.get("server_name", ""),
        )

    def render_subject(self, kind: str, language: str, context: Mapping[str, Any]) -> str:
        """Render the subject line of an email kind."""
        messages = self._messages_for(kind, language, context, html=False)
        return str(messages["subject"])
