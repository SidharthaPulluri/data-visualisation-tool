"""Read-only structural profile of a UTF-8 delimited file. Standard library only."""
import argparse
from collections import Counter
import csv
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
import re


def likely_type(values):
    present = [v.strip() for v in values if v.strip()]
    if not present:
        return 'empty'
    # Leading zeros can carry meaning, even when a value parses as a number.
    if any(re.fullmatch(r'[+-]?0\d+(?:\.\d+)?', v) for v in present):
        return 'text (leading-zero identifier candidate)'
    number = r'[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?'
    if not all(re.fullmatch(number, v) for v in present):
        return 'text'
    try:
        if all(Decimal(v).is_finite() for v in present):
            return 'numeric candidate'
    except InvalidOperation:
        pass
    return 'text'


def profile(path, delimiter=','):
    if len(delimiter) != 1:
        raise ValueError('Delimiter must be one character.')
    with Path(path).open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.reader(stream, delimiter=delimiter, strict=True)
        try:
            header = next(reader)
        except StopIteration:
            raise ValueError('The file is empty; a header row is required.') from None
        if not header:
            raise ValueError('The header row is empty.')
        raw_rows = list(reader)
    # Do not ignore empty records: they may indicate a malformed export.
    malformed = [{'record': i, 'fields': len(row)}
                 for i, row in enumerate(raw_rows, 1) if len(row) != len(header)]
    good = [row for row in raw_rows if len(row) == len(header)]
    normalized_header = [h.strip() for h in header]
    counts = Counter(normalized_header)
    columns = []
    for i, name in enumerate(header):
        values = [row[i] for row in good]
        columns.append({
            'index': i, 'name': name,
            'missing': sum(not v.strip() for v in values),
            'nonempty_distinct': len({v for v in values if v.strip()}),
            'likely_type': likely_type(values),
        })
    return {
        'delimiter': '\\t' if delimiter == '\t' else delimiter,
        'records': len(raw_rows), 'columns_count': len(header),
        'well_formed_records': len(good),
        'malformed_records': malformed,
        'duplicate_headers': sorted(h for h, count in counts.items() if count > 1),
        'blank_header_indexes': [i for i, h in enumerate(normalized_header) if not h],
        'exact_duplicate_records': len(good) - len({tuple(row) for row in good}),
        'columns': columns,
        'notes': [
            'Column statistics exclude malformed records.',
            'Record numbers start at 1 after the header, not physical line numbers.',
            'Source values are never changed; types are suggestions only.',
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('path')
    parser.add_argument('--delimiter', default=',', help='Single character, or tab')
    args = parser.parse_args()
    delimiter = '\t' if args.delimiter == 'tab' else args.delimiter
    try:
        result = profile(args.path, delimiter)
    except (OSError, ValueError, csv.Error, UnicodeError) as exc:
        parser.exit(2, f'Cannot profile input: {exc}\n')
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == '__main__':
    main()
