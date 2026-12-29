"""Small valid PDFs for offline tests that exercise actual PDF parsing."""

from io import BytesIO

from pypdf import PdfWriter


def blank_pdf(
    label: str | None = None, *, pages: int = 1, password: str | None = None
) -> bytes:
    writer = PdfWriter()
    for _ in range(pages):
        writer.add_blank_page(width=595, height=842)
    if label is not None:
        writer.add_metadata({"/Title": label})
    if password is not None:
        writer.encrypt(password, algorithm="RC4-128")
    output = BytesIO()
    writer.write(output)
    return output.getvalue()
