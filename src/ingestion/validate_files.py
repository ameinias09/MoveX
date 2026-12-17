from collections import Counter
import csv
import os

def inspect_csv(file_path, schema):
    file_status = ""
    has_blank_col = False
    has_BOM = False
    invalid_schema = True
    try:
        file_size = os.path.getsize(file_path)
    except:
        return "FAILED", {'error': 'No file detected.'}

    with open(file_path, mode='r', newline='', encoding='utf-8') as file:
        reader = csv.reader(file)
        try:
            headers = next(reader)
        except StopIteration:
            return "FAILED", {'error': 'The CSV file is completely empty.'}

        num_columns = len(headers)

        has_BOM = headers[0].startswith("\ufeff")
        headers[0] = headers[0].removeprefix("\ufeff")

        for col in headers :
            if(col.strip() == ""):
                has_blank_col = True
                break

        header_counts = Counter(headers)
        duplicate_headers = [
            col for col, count in header_counts.items() if count > 1
        ]
        print(headers)

        malformed_rows = 0
        data_rows = 0

        for row in reader:
            data_rows += 1
            # A row is malformed if its column count doesn't match the header
            if len(row) != num_columns:
                malformed_rows += 1

    if (headers == schema):
        invalid_schema = False

    if(file_size <= 0 or len(duplicate_headers) != 0 or malformed_rows != 0 or has_blank_col or invalid_schema):
        file_status = "FAILED"
    else:
        file_status = "PASSED"

    return file_status, {
        'file_size_bytes': file_size,
        'headers': headers,
        'number_of_columns': num_columns,
        'duplicate_headers': duplicate_headers,
        'malformed_row_count': malformed_rows,
        'data_row_count': data_rows,
        "invalid_schema": invalid_schema
    }
