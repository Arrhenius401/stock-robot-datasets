"""流式Excel写入，文本按字符串保存并拒绝静默截断。"""


class XlsxPart:
    def __init__(self, path, headers):
        from openpyxl import Workbook

        self.path = path
        self.workbook = Workbook(write_only=True)
        self.sheet = self.workbook.create_sheet("Data")
        self.write(headers)

    def write(self, row):
        from openpyxl.cell import WriteOnlyCell

        cells = []
        for value in row:
            cell = WriteOnlyCell(self.sheet, value=value)
            if isinstance(value, str):
                if len(value) > 32767:
                    raise ValueError(
                        "An XLSX cell exceeds its text capacity. Export this raw table as CSV."
                    )
                cell.data_type = "s"
            cells.append(cell)
        self.sheet.append(cells)

    def close(self):
        self.workbook.save(self.path)
        self.workbook.close()

    def abort(self):
        for sheet in self.workbook.worksheets:
            if not sheet.closed:
                sheet.close()
        self.workbook.close()
