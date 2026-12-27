use std::collections::HashMap;
use std::io::{Read, Seek};
use std::path::{Component, Path};

use roxmltree::{Document, Node, ParsingOptions};
use thiserror::Error;
use tracing::warn;
use zip::ZipArchive;

/// Maximum uncompressed bytes permitted for `META-INF/container.xml` (256 KiB).
pub const MAX_CONTAINER_XML_BYTES: u64 = 256 * 1024;
/// Maximum uncompressed bytes permitted for the OPF package document (4 MiB).
pub const MAX_OPF_XML_BYTES: u64 = 4 * 1024 * 1024;
/// Maximum number of entries allowed in an EPUB ZIP central directory.
pub const MAX_ZIP_ENTRIES: usize = 50_000;
/// Maximum XML AST nodes parsed per XML file to guard against entity expansion bombs.
const MAX_XML_NODES: u32 = 50_000;

const DC_NS: &str = "http://purl.org/dc/elements/1.1/";

#[derive(Debug, Error)]
pub enum EpubError {
    #[error("failed to open EPUB file: {0}")]
    Io(#[from] std::io::Error),

    #[error("invalid EPUB ZIP archive: {0}")]
    Zip(#[from] zip::result::ZipError),

    #[error("EPUB archive has too many entries ({count} > {max})")]
    TooManyEntries { count: usize, max: usize },

    #[error("EPUB entry `{entry}` exceeds size limit ({limit} bytes)")]
    EntryTooLarge { entry: String, limit: u64 },

    #[error("missing `META-INF/container.xml` in EPUB archive")]
    MissingContainerXml,

    #[error("missing or unsafe OPF rootfile path in `META-INF/container.xml`")]
    InvalidRootfilePath,

    #[error("OPF package `{0}` not found in EPUB archive")]
    MissingOpfPackage(String),

    #[error("disallowed DTD entity declaration in `{entry}`")]
    DisallowedXmlEntity { entry: String },

    #[error("malformed XML in `{entry}`: {source}")]
    Xml {
        entry: String,
        source: roxmltree::Error,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EpubMetadata {
    pub title: Option<String>,
    pub authors: Vec<String>,
    pub isbn: Option<String>,
    pub identifier: Option<String>,
}

impl EpubMetadata {
    pub fn author_display(&self) -> Option<String> {
        if self.authors.is_empty() {
            None
        } else {
            Some(self.authors.join(", "))
        }
    }
}

/// Inspect an EPUB from any `Read + Seek` source with strict zip-bomb and XML-bomb guards.
///
/// Structural failures (invalid ZIP, oversized entries, missing `container.xml`/OPF, disallowed
/// DTD entities, or non-XML OPF payloads) return `Err`. Minor real-world XML syntax quirks inside
/// an otherwise structurally valid OPF (such as unescaped `&` or HTML entities in `<dc:description>`)
/// log a warning and return `Ok(None)` so Calibre/CWA's recovering parser can still ingest the book.
pub fn inspect_epub_reader<R: Read + Seek>(reader: R) -> Result<Option<EpubMetadata>, EpubError> {
    inspect_epub_reader_with_limits(reader, MAX_CONTAINER_XML_BYTES, MAX_OPF_XML_BYTES)
}

fn inspect_epub_reader_with_limits<R: Read + Seek>(
    reader: R,
    max_container_bytes: u64,
    max_opf_bytes: u64,
) -> Result<Option<EpubMetadata>, EpubError> {
    let mut archive = ZipArchive::new(reader)?;
    if archive.len() > MAX_ZIP_ENTRIES {
        return Err(EpubError::TooManyEntries {
            count: archive.len(),
            max: MAX_ZIP_ENTRIES,
        });
    }

    let container_xml = read_zip_entry_bounded(
        &mut archive,
        "META-INF/container.xml",
        max_container_bytes,
        true,
    )?
    .ok_or(EpubError::MissingContainerXml)?;

    let opf_rel_path = parse_container_rootfile_path(&container_xml)?;

    let opf_xml = match read_zip_entry_bounded(&mut archive, &opf_rel_path, max_opf_bytes, false)? {
        Some(xml) => xml,
        None => {
            let decoded = sanitize_internal_zip_path(&percent_decode_basic(&opf_rel_path))?;
            read_zip_entry_bounded(&mut archive, &decoded, max_opf_bytes, true)?
                .ok_or_else(|| EpubError::MissingOpfPackage(opf_rel_path.clone()))?
        }
    };

    match parse_opf_metadata(&opf_xml, &opf_rel_path) {
        Ok(meta) => Ok(Some(meta)),
        Err(EpubError::Xml { entry, source }) if looks_like_xml_document(&opf_xml) => {
            warn!(
                opf_entry = %entry,
                error = %source,
                "OPF metadata XML has syntax issues (e.g. unescaped entity); allowing CWA recovering parser to ingest with filename fallback"
            );
            Ok(None)
        }
        Err(err) => Err(err),
    }
}

fn looks_like_xml_document(s: &str) -> bool {
    let trimmed = s.trim_start();
    trimmed.starts_with('<') && !trimmed.contains('\0')
}

fn read_zip_entry_bounded<R: Read + Seek>(
    archive: &mut ZipArchive<R>,
    target_name: &str,
    max_bytes: u64,
    case_insensitive_fallback: bool,
) -> Result<Option<String>, EpubError> {
    let resolved_index = match archive.index_for_name(target_name) {
        Some(idx) => Some(idx),
        None if case_insensitive_fallback => {
            let mut found = None;
            for i in 0..archive.len() {
                if let Some(Ok(name)) = archive.name_for_index(i) {
                    if name.eq_ignore_ascii_case(target_name) {
                        found = Some(i);
                        break;
                    }
                }
            }
            found
        }
        None => None,
    };

    let Some(index) = resolved_index else {
        return Ok(None);
    };

    let entry = archive.by_index(index)?;
    let entry_name = entry.name()?.into_owned();

    // Guard 1: Check declared uncompressed size in ZIP header.
    if entry.size() > max_bytes {
        return Err(EpubError::EntryTooLarge {
            entry: entry_name,
            limit: max_bytes,
        });
    }

    // Guard 2: Never trust forged ZIP headers — cap actual decompressed stream bytes.
    let cap = usize::try_from(max_bytes.saturating_add(1)).unwrap_or(usize::MAX);
    let initial_cap = usize::try_from(entry.size().min(64 * 1024)).unwrap_or(4096);
    let mut buf = Vec::with_capacity(initial_cap);
    entry
        .take(max_bytes.saturating_add(1))
        .read_to_end(&mut buf)?;

    if buf.len() >= cap || (buf.len() as u64) > max_bytes {
        return Err(EpubError::EntryTooLarge {
            entry: entry_name,
            limit: max_bytes,
        });
    }

    // Decode UTF-8 (lossily handling occasional Latin-1 stray bytes) and strip UTF-8 BOM.
    let text = String::from_utf8(buf)
        .unwrap_or_else(|e| String::from_utf8_lossy(&e.into_bytes()).into_owned());
    let cleaned = text.strip_prefix('\u{FEFF}').unwrap_or(&text).to_string();
    Ok(Some(cleaned))
}

pub fn parse_container_rootfile_path(container_xml: &str) -> Result<String, EpubError> {
    let doc = parse_xml_safe(container_xml, "META-INF/container.xml")?;

    let mut fallback_path: Option<String> = None;
    for node in doc.descendants().filter(|n| n.is_element()) {
        if node.tag_name().name() == "rootfile" {
            if let Some(full_path) = node.attribute("full-path") {
                let sanitized = sanitize_internal_zip_path(full_path)?;
                let media_type = node.attribute("media-type").unwrap_or("");
                if media_type.eq_ignore_ascii_case("application/oebps-package+xml") {
                    return Ok(sanitized);
                }
                if fallback_path.is_none() {
                    fallback_path = Some(sanitized);
                }
            }
        }
    }

    fallback_path.ok_or(EpubError::InvalidRootfilePath)
}

fn sanitize_internal_zip_path(raw: &str) -> Result<String, EpubError> {
    let trimmed = raw.trim().trim_start_matches('/');
    if trimmed.is_empty() || trimmed.contains('\\') || trimmed.contains('\0') {
        return Err(EpubError::InvalidRootfilePath);
    }
    for comp in Path::new(trimmed).components() {
        match comp {
            Component::Normal(_) => {}
            _ => return Err(EpubError::InvalidRootfilePath),
        }
    }
    Ok(trimmed.to_string())
}

pub fn parse_opf_metadata(opf_xml: &str, entry_label: &str) -> Result<EpubMetadata, EpubError> {
    let doc = parse_xml_safe(opf_xml, entry_label)?;
    let root = doc.root_element();
    let unique_id_ref = root
        .attribute("unique-identifier")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let Some(metadata_node) = doc
        .descendants()
        .find(|n| n.is_element() && n.tag_name().name() == "metadata")
    else {
        return Ok(EpubMetadata::default());
    };

    // Collect EPUB 3 `<meta refines="#target" property="...">value</meta>` map.
    // Key: (target_id, property_name) -> lowercase trimmed value.
    let mut refinements: HashMap<(String, String), String> = HashMap::new();
    for node in metadata_node.children().filter(|n| n.is_element()) {
        if node.tag_name().name() == "meta" {
            if let (Some(refines), Some(prop)) =
                (node.attribute("refines"), node.attribute("property"))
            {
                let target_id = refines.trim().trim_start_matches('#').to_string();
                let prop_name = prop.trim().to_ascii_lowercase();
                if let Some(val) = normalized_node_text(node) {
                    refinements.insert((target_id, prop_name), val.to_ascii_lowercase());
                }
            }
        }
    }

    let title = extract_title(metadata_node, &refinements);
    let authors = extract_authors(metadata_node, &refinements);
    let (isbn, identifier) =
        extract_identifiers(metadata_node, unique_id_ref.as_deref(), &refinements);

    Ok(EpubMetadata {
        title,
        authors,
        isbn,
        identifier,
    })
}

fn extract_title(
    metadata_node: Node<'_, '_>,
    refinements: &HashMap<(String, String), String>,
) -> Option<String> {
    let mut first_title: Option<String> = None;

    for node in metadata_node
        .descendants()
        .filter(|n| is_dc_tag(*n, "title"))
    {
        let Some(text) = normalized_node_text(node) else {
            continue;
        };
        if let Some(id) = node.attribute("id").map(str::trim) {
            if let Some(title_type) = refinements.get(&(id.to_string(), "title-type".to_string())) {
                if title_type == "main" {
                    return Some(text);
                }
            }
        }
        if first_title.is_none() {
            first_title = Some(text);
        }
    }

    first_title
}

fn extract_authors(
    metadata_node: Node<'_, '_>,
    refinements: &HashMap<(String, String), String>,
) -> Vec<String> {
    let mut explicit_authors = Vec::new();
    let mut unroled_creators = Vec::new();

    for node in metadata_node
        .descendants()
        .filter(|n| is_dc_tag(*n, "creator"))
    {
        let Some(name) = normalized_node_text(node) else {
            continue;
        };

        let opf_role = find_attr_by_local_name(node, "role").map(|r| r.to_ascii_lowercase());
        let refined_role = node
            .attribute("id")
            .map(str::trim)
            .and_then(|id| refinements.get(&(id.to_string(), "role".to_string())))
            .cloned();

        match opf_role.or(refined_role).as_deref() {
            Some("aut") | Some("author") => push_unique(&mut explicit_authors, name),
            None => push_unique(&mut unroled_creators, name),
            Some(_) => {}
        }
    }

    if !explicit_authors.is_empty() {
        explicit_authors
    } else {
        unroled_creators
    }
}

fn extract_identifiers(
    metadata_node: Node<'_, '_>,
    unique_id_ref: Option<&str>,
    refinements: &HashMap<(String, String), String>,
) -> (Option<String>, Option<String>) {
    let mut hinted_or_valid_isbn: Option<String> = None;
    let mut fallback_isbn: Option<String> = None;
    let mut unique_identifier: Option<String> = None;
    let mut first_identifier: Option<String> = None;

    for node in metadata_node
        .descendants()
        .filter(|n| is_dc_tag(*n, "identifier"))
    {
        let Some(raw_val) = normalized_node_text(node) else {
            continue;
        };

        let elem_id = node.attribute("id").map(str::trim);
        let scheme = find_attr_by_local_name(node, "scheme").map(|s| s.to_ascii_lowercase());
        let id_type = elem_id
            .and_then(|id| refinements.get(&(id.to_string(), "identifier-type".to_string())))
            .cloned();

        if first_identifier.is_none() {
            first_identifier = Some(raw_val.clone());
        }
        if let (Some(uid), Some(eid)) = (unique_id_ref, elem_id) {
            if uid == eid && unique_identifier.is_none() {
                unique_identifier = Some(raw_val.clone());
            }
        }

        if hinted_or_valid_isbn.is_none() {
            let hinted_isbn = scheme.as_deref().is_some_and(|s| s.contains("isbn"))
                || elem_id.is_some_and(|id| id.to_ascii_lowercase().contains("isbn"))
                || id_type
                    .as_deref()
                    .is_some_and(|t| t == "15" || t.contains("isbn"));

            if let Some((isbn, high_confidence)) = try_extract_isbn(&raw_val, hinted_isbn) {
                if high_confidence {
                    hinted_or_valid_isbn = Some(isbn);
                } else if fallback_isbn.is_none() {
                    fallback_isbn = Some(isbn);
                }
            }
        }
    }

    let found_isbn = hinted_or_valid_isbn.or(fallback_isbn);
    let primary_identifier = found_isbn
        .clone()
        .or(unique_identifier)
        .or(first_identifier);

    (found_isbn, primary_identifier)
}

fn try_extract_isbn(raw: &str, hinted_isbn: bool) -> Option<(String, bool)> {
    let trimmed = raw.trim();
    let lower = trimmed.to_ascii_lowercase();

    let stripped_prefix = if let Some(rest) = lower.strip_prefix("urn:isbn:") {
        Some(&trimmed[trimmed.len() - rest.len()..])
    } else {
        lower
            .strip_prefix("isbn:")
            .map(|rest| &trimmed[trimmed.len() - rest.len()..])
    };

    let candidate = stripped_prefix.unwrap_or(trimmed).trim();

    // Strip hyphens and spaces to validate ISBN-10 / ISBN-13 structure.
    let compact: String = candidate
        .chars()
        .filter(|c| !matches!(c, '-' | ' '))
        .collect();

    if is_plausible_isbn13(&compact) {
        let high_conf =
            hinted_isbn || stripped_prefix.is_some() || has_valid_isbn13_checksum(&compact);
        return Some((compact.to_ascii_uppercase(), high_conf));
    }
    if is_plausible_isbn10(&compact) {
        let high_conf =
            hinted_isbn || stripped_prefix.is_some() || has_valid_isbn10_checksum(&compact);
        return Some((compact.to_ascii_uppercase(), high_conf));
    }

    if (hinted_isbn || stripped_prefix.is_some()) && !candidate.is_empty() {
        return Some((candidate.to_string(), true));
    }

    None
}

fn is_plausible_isbn13(s: &str) -> bool {
    s.len() == 13
        && (s.starts_with("978") || s.starts_with("979"))
        && s.chars().all(|c| c.is_ascii_digit())
}

fn has_valid_isbn13_checksum(s: &str) -> bool {
    if !is_plausible_isbn13(s) {
        return false;
    }
    let sum: u32 = s
        .bytes()
        .enumerate()
        .map(|(i, b)| {
            let d = u32::from(b - b'0');
            if i % 2 == 0 {
                d
            } else {
                d * 3
            }
        })
        .sum();
    sum.is_multiple_of(10)
}

fn is_plausible_isbn10(s: &str) -> bool {
    if s.len() != 10 {
        return false;
    }
    let bytes = s.as_bytes();
    bytes[..9].iter().all(|b| b.is_ascii_digit())
        && (bytes[9].is_ascii_digit() || bytes[9] == b'X' || bytes[9] == b'x')
}

fn has_valid_isbn10_checksum(s: &str) -> bool {
    if !is_plausible_isbn10(s) {
        return false;
    }
    let sum: u32 = s
        .bytes()
        .enumerate()
        .map(|(i, b)| {
            let val = if b == b'X' || b == b'x' {
                10
            } else {
                u32::from(b - b'0')
            };
            val * (10 - i as u32)
        })
        .sum();
    sum.is_multiple_of(11)
}

fn is_dc_tag(node: Node<'_, '_>, local_name: &str) -> bool {
    if !node.is_element() || !node.tag_name().name().eq_ignore_ascii_case(local_name) {
        return false;
    }
    match node.tag_name().namespace() {
        Some(ns) => ns == DC_NS || ns.contains("purl.org/dc"),
        None => true,
    }
}

fn find_attr_by_local_name<'a>(node: Node<'a, '_>, local_name: &str) -> Option<&'a str> {
    node.attributes()
        .find(|attr| attr.name().eq_ignore_ascii_case(local_name))
        .map(|attr| attr.value().trim())
        .filter(|v| !v.is_empty())
}

fn normalized_node_text(node: Node<'_, '_>) -> Option<String> {
    let mut parts = Vec::new();
    for text_node in node.descendants().filter(|n| n.is_text()) {
        if let Some(t) = text_node.text() {
            parts.push(t);
        }
    }
    let joined = parts.join(" ");
    let collapsed = joined.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        None
    } else {
        Some(collapsed)
    }
}

fn push_unique(vec: &mut Vec<String>, item: String) {
    if !vec.iter().any(|existing| existing == &item) {
        vec.push(item);
    }
}

fn contains_entity_declaration(xml: &str) -> bool {
    xml.as_bytes()
        .windows(8)
        .any(|w| w.eq_ignore_ascii_case(b"<!entity"))
}

fn parse_xml_safe<'a>(xml: &'a str, entry: &str) -> Result<Document<'a>, EpubError> {
    if contains_entity_declaration(xml) {
        return Err(EpubError::DisallowedXmlEntity {
            entry: entry.to_string(),
        });
    }
    Document::parse_with_options(
        xml,
        ParsingOptions {
            allow_dtd: true,
            nodes_limit: MAX_XML_NODES,
            ..ParsingOptions::default()
        },
    )
    .map_err(|source| EpubError::Xml {
        entry: entry.to_string(),
        source,
    })
}

fn percent_decode_basic(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Cursor, Write};
    use zip::write::SimpleFileOptions;
    use zip::CompressionMethod;

    fn build_test_epub(files: &[(&str, &[u8])]) -> Vec<u8> {
        let mut cursor = Cursor::new(Vec::new());
        {
            let mut zip = zip::ZipWriter::new(&mut cursor);
            let stored = SimpleFileOptions::default().compression_method(CompressionMethod::Stored);
            let deflated =
                SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);

            zip.start_file("mimetype", stored).unwrap();
            zip.write_all(b"application/epub+zip").unwrap();

            for (name, data) in files {
                zip.start_file(*name, deflated).unwrap();
                zip.write_all(data).unwrap();
            }
            zip.finish().unwrap();
        }
        cursor.into_inner()
    }

    #[test]
    fn parses_epub2_metadata_with_doctype_and_isbn() {
        let container = br#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE container PUBLIC "-//OASIS//DTD OEBPS 1.2 Container//EN" "container.dtd">
<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container">
  <rootfiles>
    <rootfile full-path="OEBPS/content.opf" media-type="application/oebps-package+xml"/>
  </rootfiles>
</container>"#;

        let opf = br#"<?xml version="1.0" encoding="UTF-8"?>
<package xmlns="http://www.idpf.org/2007/opf" unique-identifier="BookId" version="2.0">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/" xmlns:opf="http://www.idpf.org/2007/opf">
    <dc:title>  Dune  </dc:title>
    <dc:creator opf:role="aut">Frank Herbert</dc:creator>
    <dc:creator opf:role="bkp">calibre (7.0.0)</dc:creator>
    <dc:identifier id="BookId" opf:scheme="UUID">urn:uuid:12345678-1234-1234-1234-123456789abc</dc:identifier>
    <dc:identifier>1234567890</dc:identifier>
    <dc:identifier opf:scheme="ISBN">978-0-441-17271-9</dc:identifier>
  </metadata>
</package>"#;

        let bytes = build_test_epub(&[
            ("META-INF/container.xml", container),
            ("OEBPS/content.opf", opf),
        ]);

        let meta = inspect_epub_reader(Cursor::new(bytes))
            .expect("EPUB 2 should parse")
            .expect("metadata should be extracted");
        assert_eq!(meta.title.as_deref(), Some("Dune"));
        assert_eq!(meta.authors, vec!["Frank Herbert"]);
        assert_eq!(meta.isbn.as_deref(), Some("9780441172719"));
        assert_eq!(meta.identifier.as_deref(), Some("9780441172719"));
    }

    #[test]
    fn parses_epub3_refinements_and_multiple_authors() {
        let container = br#"<?xml version="1.0"?>
<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container">
  <rootfiles>
    <rootfile full-path="EPUB/package%20doc.opf" media-type="application/oebps-package+xml"/>
  </rootfiles>
</container>"#;

        let opf = br##"<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0" unique-identifier="pub-id">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:title id="t-sub">The Nice and Accurate Prophecies of Agnes Nutter, Witch</dc:title>
    <dc:title id="t-main">Good Omens</dc:title>
    <meta refines="#t-sub" property="title-type">subtitle</meta>
    <meta refines="#t-main" property="title-type">main</meta>
    <dc:creator id="c1">Neil Gaiman</dc:creator>
    <dc:creator id="c2">Terry Pratchett</dc:creator>
    <dc:identifier id="pub-id">urn:isbn:0-06-085398-0</dc:identifier>
  </metadata>
</package>"##;

        let bytes = build_test_epub(&[
            ("META-INF/container.xml", container),
            ("EPUB/package doc.opf", opf),
        ]);

        let meta = inspect_epub_reader(Cursor::new(bytes))
            .expect("EPUB 3 should parse")
            .expect("metadata should be extracted");
        assert_eq!(meta.title.as_deref(), Some("Good Omens"));
        assert_eq!(
            meta.author_display().as_deref(),
            Some("Neil Gaiman, Terry Pratchett")
        );
        assert_eq!(meta.isbn.as_deref(), Some("0060853980"));
    }

    #[test]
    fn rejects_path_traversal_in_container_xml_including_percent_encoded() {
        let container = r#"<container version="1.0">
            <rootfiles><rootfile full-path="../../etc/passwd" media-type="application/oebps-package+xml"/></rootfiles>
        </container>"#;
        assert!(matches!(
            parse_container_rootfile_path(container),
            Err(EpubError::InvalidRootfilePath)
        ));

        let encoded_container = br#"<container version="1.0">
            <rootfiles><rootfile full-path="%2e%2e/secret.opf" media-type="application/oebps-package+xml"/></rootfiles>
        </container>"#;
        let bytes = build_test_epub(&[("META-INF/container.xml", encoded_container)]);
        assert!(matches!(
            inspect_epub_reader(Cursor::new(bytes)),
            Err(EpubError::InvalidRootfilePath)
        ));
    }

    #[test]
    fn rejects_xml_entity_expansion_declarations() {
        let container = br#"<container version="1.0">
          <rootfiles><rootfile full-path="content.opf" media-type="application/oebps-package+xml"/></rootfiles>
        </container>"#;
        let bomb_opf = br#"<?xml version="1.0"?>
<!DOCTYPE package [
  <!ENTITY a "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA">
]>
<package><metadata><dc:title>&a;&a;&a;</dc:title></metadata></package>"#;

        let bytes = build_test_epub(&[
            ("META-INF/container.xml", container),
            ("content.opf", bomb_opf),
        ]);
        let err = inspect_epub_reader(Cursor::new(bytes))
            .expect_err("DTD ENTITY declarations must be rejected");
        assert!(matches!(err, EpubError::DisallowedXmlEntity { .. }));
    }

    #[test]
    fn degrades_gracefully_on_messy_opf_xml_but_rejects_non_xml_garbage() {
        let container = br#"<container version="1.0">
          <rootfiles><rootfile full-path="content.opf" media-type="application/oebps-package+xml"/></rootfiles>
        </container>"#;
        let messy_opf = br#"<?xml version="1.0"?>
<package xmlns="http://www.idpf.org/2007/opf" version="2.0">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:title>Tom & Jerry</dc:title>
    <dc:description>Classic cartoon &mdash; uncut.</dc:description>
  </metadata>
</package>"#;

        let messy_bytes = build_test_epub(&[
            ("META-INF/container.xml", container),
            ("content.opf", messy_opf),
        ]);
        let meta = inspect_epub_reader(Cursor::new(messy_bytes))
            .expect("messy XML OPF should fall back cleanly instead of failing ingest");
        assert!(meta.is_none());

        let garbage_bytes = build_test_epub(&[
            ("META-INF/container.xml", container),
            ("content.opf", b"\x00\x01NOT_XML_BINARY_GARBAGE"),
        ]);
        assert!(matches!(
            inspect_epub_reader(Cursor::new(garbage_bytes)),
            Err(EpubError::Xml { .. })
        ));
    }

    #[test]
    fn guards_against_oversized_and_forged_header_zip_entries() {
        let container = br#"<container version="1.0">
          <rootfiles><rootfile full-path="content.opf" media-type="application/oebps-package+xml"/></rootfiles>
        </container>"#;
        let huge_opf = vec![b' '; 4096];

        let bytes = build_test_epub(&[
            ("META-INF/container.xml", container),
            ("content.opf", &huge_opf),
        ]);

        // Guard 1: declared uncompressed size exceeds limit.
        let err = inspect_epub_reader_with_limits(Cursor::new(bytes.clone()), 1024, 512)
            .expect_err("should reject oversized OPF entry");
        assert!(matches!(err, EpubError::EntryTooLarge { .. }));

        // Guard 2: forge uncompressed size in both local and central headers down to 10 bytes.
        let mut forged = bytes;
        let real_len = (huge_opf.len() as u32).to_le_bytes();
        let fake_len = 10u32.to_le_bytes();
        let mut patched = 0usize;
        for i in 0..forged.len().saturating_sub(4) {
            if forged[i..i + 4] == real_len {
                forged[i..i + 4].copy_from_slice(&fake_len);
                patched += 1;
            }
        }
        assert!(
            patched >= 2,
            "expected to forge both local and central ZIP size headers"
        );

        let err2 = inspect_epub_reader_with_limits(Cursor::new(forged), 1024, 512)
            .expect_err("forged-header zip bomb must be rejected");
        assert!(
            matches!(
                err2,
                EpubError::EntryTooLarge { .. } | EpubError::Io(_) | EpubError::Zip(_)
            ),
            "unexpected error for forged zip header: {err2:?}"
        );
    }
}
