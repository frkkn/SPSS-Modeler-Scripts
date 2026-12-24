# -*- coding: utf-8 -*-
"""Export ODBC source/target tables used by SPSS Modeler streams to CSV.

Run this file inside SPSS Modeler (for example with ``execfile``).  The script
walks a repository folder, opens each stream through the Modeler API, and
writes one row per ODBC import/export table or query-referenced table.

Query-mode ODBC import nodes are parsed with ``sql_table_parser.extract_tables``
(the old regex-based ``sorgudaki_tablolar`` helper has been removed).

Output files are UTF-8, semicolon-separated CSV with proper CSV quoting.
"""

import codecs
import os
import re
import sys

try:
    _text_type = unicode
    _unichr = unichr
except NameError:  # CPython 3
    _text_type = str
    _unichr = chr

# SPSS Modeler Java APIs.  Guarded so the pure helper functions can also be
# imported/tested outside Modeler.
try:
    from com.spss.clementine.session.util import ReadTaskSettings, Files
    from com.spss.clementine.component.persist import FileType
    from com.spss.psapi.core import FileFormat
    _MODELER_API_AVAILABLE = True
except ImportError:
    ReadTaskSettings = None
    Files = None
    FileType = None
    FileFormat = None
    _MODELER_API_AVAILABLE = False


# ---------------------------------------------------------------------------
# Configuration -- edit these values for your Modeler environment.
# ---------------------------------------------------------------------------
REPOSITORY_DIRECTORY = "/Prod/YGDB102_JOBS"
OUTPUT_CSV_PATH = "z:/saveFile.csv"
SKIPPED_CSV_PATH = "z:/skipped.csv"

OUTPUT_HEADER = [
    "PATH",
    "STREAM NAME",
    "LAST MODIFIED BY",
    "LAST MODIFIED DATE",
    "NODE TYPE",
    "NODE ID",
    "DATASOURCE",
    "OWNER",
    "TABLE",
]

SOURCE_NODE_TYPE = "KAYNAK"
TARGET_NODE_TYPE = "HEDEF"


def _script_directory():
    """Return the directory containing this script, including under execfile."""
    try:
        return os.path.dirname(os.path.abspath(__file__))
    except NameError:
        # execfile() does not define __file__ in Jython.
        try:
            return os.path.dirname(
                os.path.abspath(sys._getframe().f_code.co_filename))
        except Exception:
            # Last-resort fallback: edit this path if Modeler cannot locate the
            # executing script's filename.
            return r"C:\path\to\project1"


_SCRIPT_DIR = _script_directory()
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)

from sql_table_parser import extract_tables


# ---------------------------------------------------------------------------
# General text / CSV helpers
# ---------------------------------------------------------------------------
def _as_text(value):
    """Convert Jython/Java values to unicode without raising on non-ASCII."""
    if value is None:
        return u""
    if isinstance(value, _text_type):
        return value
    try:
        return _text_type(value)
    except Exception:
        pass
    try:
        if isinstance(value, str):
            return value.decode("utf-8")
        return _text_type(str(value))
    except Exception:
        try:
            return str(value)
        except Exception:
            return u""


def _safe_print(message):
    """Print without aborting the export on legacy Jython ASCII consoles."""
    text = _as_text(message)
    try:
        print(text)
    except Exception:
        try:
            print(text.encode("ascii", "replace"))
        except Exception:
            pass


def _csv_field(value):
    """Quote a field only when it contains the delimiter, quote, or newline."""
    text = _as_text(value)
    if (u";" in text or u'"' in text or
            u"\n" in text or u"\r" in text):
        return u'"' + text.replace(u'"', u'""') + u'"'
    return text


def _csv_line(fields):
    return u";".join([_csv_field(field) for field in fields]) + u"\n"


def _split_qualified_name(name):
    """Split a qualified name on dots outside "", `` and [] quotes."""
    parts = []
    current = []
    quote = None
    for ch in _as_text(name):
        if quote is not None:
            current.append(ch)
            if (quote == "[" and ch == "]") or (quote != "[" and ch == quote):
                quote = None
            continue
        if ch == '"' or ch == "`" or ch == "[":
            quote = ch
            current.append(ch)
            continue
        if ch == ".":
            parts.append(u"".join(current))
            current = []
            continue
        current.append(ch)
    parts.append(u"".join(current))
    if len(parts) == 1 and parts[0] == u"":
        return []
    return parts


def _split_owner_table(table_name):
    """Return (owner, table) using the same 3/2/1-part convention as before."""
    text = _as_text(table_name).strip()
    if not text:
        return u"", u""
    parts = _split_qualified_name(text)
    if len(parts) == 3:
        return parts[0].strip(), parts[2].strip()
    if len(parts) == 2:
        return parts[0].strip(), parts[1].strip()
    if len(parts) == 1:
        return u"", parts[0].strip()
    return u"", text


# ---------------------------------------------------------------------------
# Stream XML parsing helpers
# ---------------------------------------------------------------------------
# Modeler stream XML can represent nodes either as <ODBCImportNode ...> or as
# <node ... type="ODBCImportNode"> (the node type inside another opening tag),
# so match the opening tag that contains the type name, not just a tag whose
# name is the type.
_ODBC_NODE_RE = re.compile(
    r"<(?!/)[^>]*\b(ODBCImportNode|ODBCExportNode)\b[^>]*>.*?</properties>",
    re.DOTALL)
# Fallback for unusual stream XML where the type name is not inside an opening
# tag; mirrors the original script's permissive match.
_ODBC_NODE_FALLBACK_RE = re.compile(
    r"(ODBCImportNode|ODBCExportNode)\b.*?</properties>", re.DOTALL)
_UID_RE = re.compile(r'\buid="([^"]*)"')
_TAG_RE_CACHE = {}
_XML_ENTITY_RE = re.compile(
    r"&(#x[0-9A-Fa-f]+|#[0-9]+|lt|gt|amp|quot|apos);")


def _replace_xml_entity(match):
    entity = match.group(1)
    if entity == "lt":
        return u"<"
    if entity == "gt":
        return u">"
    if entity == "amp":
        return u"&"
    if entity == "quot":
        return u'"'
    if entity == "apos":
        return u"'"
    try:
        if entity.startswith("#x") or entity.startswith("#X"):
            return _unichr(int(entity[2:], 16))
        if entity.startswith("#"):
            return _unichr(int(entity[1:], 10))
    except Exception:
        pass
    return match.group(0)


def _unescape_xml(text):
    try:
        return _XML_ENTITY_RE.sub(_replace_xml_entity, text)
    except Exception:
        return text


def _clean_xml_text(value):
    """Strip CDATA wrappers and decode common XML entities."""
    text = _as_text(value).strip()
    if text.startswith(u"<![CDATA[") and text.endswith(u"]]>"):
        return text[9:-3].strip()
    return _unescape_xml(text)


def _tag_text(block, tag):
    pattern = _TAG_RE_CACHE.get(tag)
    if pattern is None:
        pattern = re.compile(
            r"<%s(?:\s[^>]*)?>(.*?)</%s>" % (tag, tag), re.DOTALL)
        _TAG_RE_CACHE[tag] = pattern
    match = pattern.search(block)
    if match is None:
        return u""
    return _clean_xml_text(match.group(1))


def _uid_of(block):
    match = _UID_RE.search(block)
    if match is None:
        return u""
    return match.group(1)


def _modified_date(stream):
    try:
        return _as_text(stream.getLastModifiedDate().toInstant())[:10]
    except Exception:
        return u""


def _modified_by(stream):
    try:
        return _as_text(stream.getLastModifiedBy())
    except Exception:
        return u""


def _full_path(stream):
    try:
        return _as_text(
            stream.getParentFolderPathFromFullPath(stream.getFullPathName()))
    except Exception:
        return u""


def build_stream_rows(xml_text, full_path_name, stream_name, last_saved_by,
                      last_saved_date):
    """Build CSV rows for all ODBC import/export nodes in one stream XML."""
    xml_text = _as_text(xml_text)
    matches = list(_ODBC_NODE_RE.finditer(xml_text))
    if not matches:
        matches = list(_ODBC_NODE_FALLBACK_RE.finditer(xml_text))

    import_blocks = []
    export_blocks = []
    for match in matches:
        if match.group(1) == "ODBCImportNode":
            import_blocks.append(match.group(0))
        else:
            export_blocks.append(match.group(0))

    rows = []

    for block in import_blocks:
        node_id = _uid_of(block)
        import_mode = _tag_text(block, "importMode")
        data_source = _tag_text(block, "datasource")

        if import_mode == "table":
            table_name = _tag_text(block, "tableName")
            owner, table = _split_owner_table(table_name)
            rows.append([
                full_path_name, stream_name, last_saved_by, last_saved_date,
                SOURCE_NODE_TYPE, node_id, data_source, owner, table,
            ])

        elif import_mode == "query":
            query_text = _tag_text(block, "queryText")
            # with_statement=False keeps the original 9-column CSV schema.
            tables = extract_tables(query_text, with_statement=False)
            for table_name in tables:
                owner, table = _split_owner_table(table_name)
                rows.append([
                    full_path_name, stream_name, last_saved_by,
                    last_saved_date, SOURCE_NODE_TYPE, node_id, data_source,
                    owner, table,
                ])

    for block in export_blocks:
        node_id = _uid_of(block)
        table_name = _tag_text(block, "tableName")
        data_source = _tag_text(block, "datasource")
        owner, table = _split_owner_table(table_name)
        rows.append([
            full_path_name, stream_name, last_saved_by, last_saved_date,
            TARGET_NODE_TYPE, node_id, data_source, owner, table,
        ])

    return rows


# ---------------------------------------------------------------------------
# Modeler repository / stream access
# ---------------------------------------------------------------------------
def dizindeki_akislar(repository_handle, directory):
    """Return all stream file objects below a Modeler repository folder."""
    streams = []
    folders = [repository_handle.getFolder(directory)]

    while folders:
        folder = folders.pop()

        for file_object in folder.getFileObjects():
            mime_type = file_object.getMimeType()
            if (mime_type is not None and
                    mime_type.getSubType() == "x-vnd.spss-clementine-stream"):
                streams.append(file_object)

        for child_folder in folder.getFolders():
            folders.append(child_folder)

    return streams


def _read_stream_xml(session, uri, file_type):
    rts = ReadTaskSettings(uri, "")
    local_file = None
    try:
        local_file = session.getAsLocalFile(rts, file_type)
        return _as_text(Files.readStreamDocument(session, None,
                                                local_file, ""))
    finally:
        if local_file is not None:
            try:
                local_file.delete()
            except Exception:
                pass


def export_streams(directory, output_path, skipped_path):
    """Walk streams and write the table inventory and skipped-stream files."""
    if not _MODELER_API_AVAILABLE:
        raise RuntimeError(
            "export-stream-as-xml.py must be run inside SPSS Modeler")

    session = modeler.script.session()
    repository_handle = session.getRepository().getRepositoryHandle()
    file_type = FileType.getFileTypeForFileFormat(FileFormat.PROCESSOR_STREAM)

    output = codecs.open(output_path, "w", "utf-8")
    skipped = codecs.open(skipped_path, "w", "utf-8")

    try:
        output.write(_csv_line(OUTPUT_HEADER))

        streams = dizindeki_akislar(repository_handle, directory)
        _safe_print("Toplam akis sayisi: " + str(len(streams)))
        if not streams:
            _safe_print("UYARI: Klasorde akis bulunamadi: " + directory)

        remaining = len(streams)
        written_rows = 0
        skipped_streams = 0
        empty_streams = 0
        for stream in streams:
            stream_name = _as_text(stream.getName())
            _safe_print("%d : %s" % (remaining, stream_name))
            remaining -= 1

            uri = stream.toURI()
            try:
                xml_text = _read_stream_xml(session, uri, file_type)
            except Exception:
                _safe_print(stream_name + " skipped.")
                skipped.write(_as_text(uri) + u"\n")
                skipped_streams += 1
                continue

            last_saved_by = _modified_by(stream)
            last_saved_date = _modified_date(stream)
            full_path_name = _full_path(stream)

            rows = build_stream_rows(
                xml_text, full_path_name, stream_name,
                last_saved_by, last_saved_date)

            if not rows:
                empty_streams += 1
            for row in rows:
                output.write(_csv_line(row))
                written_rows += 1
            output.flush()

        _safe_print("Yazilan satir sayisi: " + str(written_rows))
        _safe_print("Atlanan akis sayisi: " + str(skipped_streams))
        _safe_print("ODBC dugumu olmayan akis sayisi: " + str(empty_streams))

    finally:
        try:
            output.close()
        finally:
            skipped.close()


def main():
    export_streams(REPOSITORY_DIRECTORY, OUTPUT_CSV_PATH, SKIPPED_CSV_PATH)


# Run automatically inside Modeler (even if execfile changes __name__), and
# also when executed directly from a Jython command line.
if _MODELER_API_AVAILABLE or __name__ == "__main__":
    main()
