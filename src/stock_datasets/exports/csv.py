"""带BOM的UTF-8 CSV写入。"""

import csv


class CsvPart:
    def __init__(self, path, headers):
        self.stream = path.open("w", encoding="utf-8-sig", newline="")
        self.writer = csv.writer(self.stream)
        self.writer.writerow(headers)

    def write(self, row):
        self.writer.writerow(row)

    def close(self):
        self.stream.close()

    def abort(self):
        self.stream.close()
