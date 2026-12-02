"""S3 trigger: converts every .xlsx under landing/ into CSV next to it (one CSV per sheet), then
deletes the .xlsx. The bucket is versioned, so the original can still be restored from S3."""
import csv
import io
import urllib.parse

import boto3
from openpyxl import load_workbook

s3 = boto3.client("s3")


def xlsx_to_csvs(data, base):
    """Returns {key: csv_text}; a single-sheet book keeps its name, others get __<sheet>."""
    wb = load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    sheets = wb.worksheets
    out = {}
    for ws in sheets:
        buf = io.StringIO()
        writer = csv.writer(buf)
        for row in ws.iter_rows(values_only=True):
            writer.writerow(["" if v is None else v for v in row])
        key = f"{base}.csv" if len(sheets) == 1 else f"{base}__{ws.title}.csv"
        out[key] = buf.getvalue()
    wb.close()
    return out


def handler(event, context):
    written = []
    for record in event["Records"]:
        bucket = record["s3"]["bucket"]["name"]
        key = urllib.parse.unquote_plus(record["s3"]["object"]["key"])
        data = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        for target, text in xlsx_to_csvs(data, key.rsplit(".", 1)[0]).items():
            s3.put_object(Bucket=bucket, Key=target, Body=text.encode("utf-8"), ContentType="text/csv")
            written.append(target)
        # Only after every CSV is written, so a failed run keeps the source to retry
        s3.delete_object(Bucket=bucket, Key=key)
    print({"written": written})
    return {"written": written}
