# Apache Tika sample files

Small files with known content, read by `0037-apache-tika-local-content`,
`0037-apache-tika-local-metadata` and `0037-apache-tika-local-formats` (the Xml and HTML
output formats of the HTML, Word and PDF samples). Every file was written for these tests,
so the expected text can be checked line by line.

| File | Made with | Checks |
| --- | --- | --- |
| `tika-sample.docx` | POI 5.5.1 (XWPF) | paragraphs, a table, title and author |
| `tika-encrypted.docx` | POI 5.5.1, agile encryption | decryption with the `TIKA_PASSWORD` parameter (`hop-tika-secret`) |
| `tika-sample.xlsx` | POI 5.5.1 (XSSF) | two sheets, numbers, a cached `SUM` formula result |
| `tika-sample.xls` | POI 5.5.1 (HSSF) | the same workbook in the binary format |
| `tika-sample.pptx` | POI 5.5.1 (XSLF) | two slides, title |
| `tika-sample.pdf` | PDFBox 3.0.8 | two pages, title, author, page count |
| `tika-sample.html` | by hand | text of the body, without the script and style |
| `tika-sample.eml` | by hand | mail body, subject and a text attachment |
| `tika-archive.zip` | `java.util.zip` | text of the files inside an archive |
| `tika-sample-utf8.txt` | by hand | UTF-8 text outside Latin-1 |

The files were written once and are kept as they are: rewriting them with a later POI or
PDFBox would change what the tests check.
