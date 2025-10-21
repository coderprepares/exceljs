/* eslint-disable no-await-in-loop */

'use strict';

const {expect} = require('chai');
const JSZip = require('jszip');

const ExcelJS = require('../../lib/exceljs.nodejs');

async function readableToBuffer(stream) {
  const reader = stream.getReader();
  const chunks = [];
  let total = 0;
  // eslint-disable-next-line no-constant-condition
  while (true) {
    const {done, value} = await reader.read();
    if (done) {
      break;
    }
    const buffer = Buffer.from(value);
    chunks.push(buffer);
    total += buffer.length;
  }
  return Buffer.concat(chunks, total);
}

describe('XLSX WHATWG stream writer', () => {
  it('produces a ReadableStream containing a valid XLSX archive', async () => {
    const workbook = new ExcelJS.Workbook();
    const sheet = workbook.addWorksheet('Data');
    sheet.addRow(['id', 'name', 'score']);
    for (let i = 0; i < 10; i++) {
      sheet.addRow([i + 1, `User ${i + 1}`, Math.round(Math.random() * 100)]);
    }

    const readable = await workbook.xlsx.writeReadableStream({
      useSharedStrings: true,
    });
    expect(readable).to.have.property('getReader');

    const buffer = await readableToBuffer(readable);
    expect(buffer.length).to.be.greaterThan(0);

    const zip = await JSZip.loadAsync(buffer);
    expect(zip.file('[Content_Types].xml')).to.not.equal(null);
    expect(zip.file('xl/workbook.xml')).to.not.equal(null);
    expect(zip.file('xl/worksheets/sheet1.xml')).to.not.equal(null);

    const worksheetXml = await zip
      .file('xl/worksheets/sheet1.xml')
      .async('string');
    expect(worksheetXml).to.include('<worksheet');

    const sharedStrings = await zip
      .file('xl/sharedStrings.xml')
      .async('string');
    expect(sharedStrings).to.include('User 1');
  });
});
