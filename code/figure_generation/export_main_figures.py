"""Export the figures actually embedded in a DOCX, preserving their image bytes."""
from __future__ import annotations

import argparse
import hashlib
import json
import posixpath
import re
from pathlib import Path
from xml.etree import ElementTree as ET
from zipfile import ZipFile


NS = {
    'w': 'http://schemas.openxmlformats.org/wordprocessingml/2006/main',
    'a': 'http://schemas.openxmlformats.org/drawingml/2006/main',
    'r': 'http://schemas.openxmlformats.org/officeDocument/2006/relationships',
}


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def export(document, output, expected_count=9):
    document, output = Path(document), Path(output)
    original_bytes = document.read_bytes()
    output.mkdir(parents=True, exist_ok=True)
    records = []
    with ZipFile(document) as archive:
        relations = {r.get('Id'): posixpath.normpath(posixpath.join('word', r.get('Target')))
                     for r in ET.fromstring(archive.read('word/_rels/document.xml.rels'))
                     if r.get('TargetMode') != 'External'}
        paragraphs = ET.fromstring(archive.read('word/document.xml')).findall('.//w:body/w:p', NS)
        for index, paragraph in enumerate(paragraphs):
            images = paragraph.findall('.//a:blip', NS)
            if not images:
                continue
            if len(images) != 1:
                raise ValueError('The expected manuscript places one complete figure in each paragraph.')
            following = [''.join(x.text or '' for x in p.findall('.//w:t', NS)).strip()
                         for p in paragraphs[index+1:index+4]]
            captions = [t for t in following if re.match(r'^Fig\.\s+\d+\s', t)]
            if not captions:
                raise ValueError(f'No caption follows image paragraph {index}.')
            caption = captions[0]
            figure_number = int(re.match(r'^Fig\.\s+(\d+)', caption).group(1))
            relationship = images[0].get('{'+NS['r']+'}embed')
            member = relations[relationship]
            content = archive.read(member)
            if not content.startswith(b'\x89PNG\r\n\x1a\n'):
                raise ValueError(f'Figure {figure_number} is not an embedded PNG.')
            name = f'main_figure{figure_number:02d}.png'
            destination = output / name
            if destination.exists() and destination.read_bytes() != content:
                raise FileExistsError('Do not overwrite an export from a different document: '+name)
            destination.write_bytes(content)
            records.append({'figure': figure_number, 'file': name, 'caption': caption,
                            'image_sha256': sha256(content), 'document_media_member': member})
    if len(records) != expected_count or [r['figure'] for r in records] != list(range(1, expected_count+1)):
        raise ValueError('Figure sequence differs from the expected complete manuscript.')
    if document.read_bytes() != original_bytes:
        raise ValueError('The document changed during export.')
    index = {
        'schema': 'revision018-embedded-main-figures/v1',
        'document': document.name, 'document_sha256': sha256(original_bytes),
        'image_transformation': 'none; byte-identical embedded PNGs',
        'exporter_sha256': sha256(Path(__file__).read_bytes()), 'figures': records,
    }
    (output / 'MAIN_FIGURE_INDEX.json').write_text(json.dumps(index, indent=2)+'\n')
    (output / 'MAIN_FIGURE_INDEX.md').write_text(
        '# Main manuscript figure index\n\n'
        'These PNG files are exact copies of the figures embedded in the final manuscript. '
        'Captions are extracted from that document without editorial changes. '
        'The accompanying JSON index records document and image hashes.\n\n'+
        '\n\n'.join(f"**{r['file']}**\n\n{r['caption']}" for r in records)+'\n')
    print(json.dumps({'figures_exported': len(records), 'document_sha256': index['document_sha256']}, indent=2))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('document', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--expected-count', type=int, default=9)
    arguments = parser.parse_args()
    export(arguments.document, arguments.output, arguments.expected_count)
