'use strict';

/* eslint-disable no-await-in-loop */
/* eslint-disable no-bitwise */
/* eslint-disable node/no-unsupported-features/node-builtins */
/* eslint-disable node/no-unsupported-features/es-builtins */

const EventEmitter = require('events');

const ChunkQueue = require('./chunk-queue');
const {crc32} = require('./crc32');

const globalObject = (() => {
  if (typeof globalThis !== 'undefined') {
    return globalThis;
  }
  if (typeof global !== 'undefined') {
    return global;
  }
  try {
    // eslint-disable-next-line no-new-func
    return Function('return this')();
  } catch (error) {
    return {};
  }
})();

function encodeUtf8(text) {
  if (globalObject.TextEncoder) {
    if (!encodeUtf8.encoder) {
      encodeUtf8.encoder = new globalObject.TextEncoder();
    }
    return encodeUtf8.encoder.encode(text);
  }
  if (typeof Buffer !== 'undefined') {
    return new Uint8Array(Buffer.from(text, 'utf8'));
  }
  throw new Error('TextEncoder is not available in this environment');
}

function getReadableStream() {
  if (globalObject.ReadableStream) {
    return globalObject.ReadableStream;
  }
  try {
    const {ReadableStream: NodeReadableStream} = require('stream/web');
    if (NodeReadableStream) {
      return NodeReadableStream;
    }
  } catch (error) {
    // ignore; will throw below
  }
  throw new Error('ReadableStream is not available in this environment');
}

function getCompressionStream() {
  if (globalObject.CompressionStream) {
    return globalObject.CompressionStream;
  }
  try {
    // eslint-disable-next-line global-require
    const {CompressionStream: NodeCompressionStream} = require('stream/web');
    if (NodeCompressionStream) {
      return NodeCompressionStream;
    }
  } catch (error) {
    // ignore; throw below
  }
  throw new Error('CompressionStream is not available in this environment');
}

let readableStreamCtor;
let compressionStreamCtor;

function ensureReadableStream() {
  if (!readableStreamCtor) {
    readableStreamCtor = getReadableStream();
  }
  return readableStreamCtor;
}

function ensureCompressionStream() {
  if (!compressionStreamCtor) {
    compressionStreamCtor = getCompressionStream();
  }
  return compressionStreamCtor;
}

function toUint8Array(data) {
  if (data instanceof Uint8Array) {
    return data;
  }
  if (ArrayBuffer.isView(data)) {
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  }
  if (data instanceof ArrayBuffer) {
    return new Uint8Array(data);
  }
  if (typeof data === 'string') {
    return encodeUtf8(data);
  }
  throw new TypeError('Unsupported data type for ZIP entry');
}

function createReadableFromValue(value) {
  const ReadableStreamImpl = ensureReadableStream();
  if (value instanceof ReadableStreamImpl) {
    return value;
  }
  if (value && typeof value.getReader === 'function' && typeof value.tee === 'function') {
    return value;
  }
  if (value && typeof value[Symbol.asyncIterator] === 'function') {
    const iterator = value[Symbol.asyncIterator]();
    return new ReadableStreamImpl({
      async pull(controller) {
        const result = await iterator.next();
        if (result.done) {
          controller.close();
        } else {
          controller.enqueue(toUint8Array(result.value));
        }
      },
      cancel() {
        if (iterator && typeof iterator.return === 'function') {
          iterator.return();
        }
      },
    });
  }
  const chunk = toUint8Array(value);
  return new ReadableStreamImpl({
    start(controller) {
      controller.enqueue(chunk);
      controller.close();
    },
  });
}

function decodeBase64(data) {
  if (typeof data !== 'string') {
    throw new TypeError('Base64 ZIP entry data must be a string');
  }
  if (typeof globalObject.atob === 'function') {
    const binary = globalObject.atob(data);
    const array = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i++) {
      array[i] = binary.charCodeAt(i);
    }
    return array;
  }
  const {Buffer} = require('buffer');
  return new Uint8Array(Buffer.from(data, 'base64'));
}

class WhatwgZipWriter extends EventEmitter {
  constructor(options) {
    super();
    this.options = Object.assign({compression: 'deflate-raw'}, options);
    this._entries = [];
    this._appendChain = Promise.resolve();
    this._finalized = false;
    this._offset = 0;
    this._queue = new ChunkQueue();
    const ReadableStreamImpl = ensureReadableStream();
    this.readable = new ReadableStreamImpl({
      pull: async controller => {
        const {value, done} = await this._queue.next();
        if (done) {
          controller.close();
        } else {
          controller.enqueue(value);
        }
      },
      cancel: reason => {
        this._queue.reject(reason instanceof Error ? reason : new Error('Readable stream cancelled'));
      },
    });
  }

  pipeTo(writableStream, options) {
    return this.readable.pipeTo(writableStream, options);
  }

  pipe(destination) {
    if (!destination || typeof destination.getWriter !== 'function') {
      throw new Error('Destination must be a WritableStream');
    }
    return this.pipeTo(destination);
  }

  append(data, options) {
    if (!options || !options.name) {
      throw new Error('ZIP entries require a name');
    }
    const entryOptions = Object.assign({}, options);
    this._appendChain = this._appendChain.then(() => this._appendInternal(data, entryOptions));
    return this._appendChain;
  }

  async finalize() {
    if (this._finalized) {
      return;
    }
    try {
      await this._appendChain;
      this._finalized = true;
      const startOfCentralDirectory = this._offset;
      for (const entry of this._entries) {
        await this._writeCentralDirectoryHeader(entry);
      }
      const centralDirectorySize = this._offset - startOfCentralDirectory;
      await this._writeEndOfCentralDirectory({
        entryCount: this._entries.length,
        centralDirectorySize,
        centralDirectoryOffset: startOfCentralDirectory,
      });
      this._queue.close();
      this.emit('finish');
    } catch (error) {
      this._queue.reject(error);
      throw error;
    }
  }

  async _appendInternal(data, options) {
    if (this._finalized) {
      throw new Error('Cannot append to a finalized ZIP archive');
    }

    let source = data;
    if (options.base64) {
      source = decodeBase64(source);
    }

    const nameBytes = encodeUtf8(options.name);
    const localHeaderOffset = this._offset;
    const header = new DataView(new ArrayBuffer(30));
    const generalPurposeBitFlag = 0x0808; // UTF-8 (bit 11) + data descriptor (bit 3)
    const method = options.store ? 0 : 8;

    header.setUint32(0, 0x04034b50, true);
    header.setUint16(4, 20, true);
    header.setUint16(6, generalPurposeBitFlag, true);
    header.setUint16(8, method, true);
    header.setUint16(10, 0, true);
    header.setUint16(12, 0, true);
    header.setUint32(14, 0, true);
    header.setUint32(18, 0, true);
    header.setUint32(22, 0, true);
    header.setUint16(26, nameBytes.length, true);
    header.setUint16(28, 0, true);

    await this._writeChunk(new Uint8Array(header.buffer));
    await this._writeChunk(nameBytes);

    const readable = createReadableFromValue(source);
    const reader = readable.getReader();

    let crc = 0;
    let uncompressedSize = 0;
    let compressedSize = 0;

    if (method === 8) {
      const CompressionStreamImpl = ensureCompressionStream();
      const compression = new CompressionStreamImpl('deflate-raw');
      const compressionWriter = compression.writable.getWriter();
      const compressionReader = compression.readable.getReader();

      const pumpSource = (async () => {
        // eslint-disable-next-line no-constant-condition
        while (true) {
          const {value, done} = await reader.read();
          if (done) break;
          const chunk = toUint8Array(value);
          crc = crc32(crc, chunk);
          uncompressedSize += chunk.byteLength;
          await compressionWriter.write(chunk);
        }
        await compressionWriter.close();
      })();

      const pumpCompressed = (async () => {
        // eslint-disable-next-line no-constant-condition
        while (true) {
          const {value, done} = await compressionReader.read();
          if (done) break;
          const chunk = toUint8Array(value);
          compressedSize += chunk.byteLength;
          await this._writeChunk(chunk);
        }
      })();

      await Promise.all([pumpSource, pumpCompressed]);
    } else {
      // eslint-disable-next-line no-constant-condition
      while (true) {
        const {value, done} = await reader.read();
        if (done) break;
        const chunk = toUint8Array(value);
        crc = crc32(crc, chunk);
        uncompressedSize += chunk.byteLength;
        compressedSize += chunk.byteLength;
        await this._writeChunk(chunk);
      }
    }

    const descriptor = new DataView(new ArrayBuffer(16));
    descriptor.setUint32(0, 0x08074b50, true);
    descriptor.setUint32(4, crc >>> 0, true);
    descriptor.setUint32(8, compressedSize >>> 0, true);
    descriptor.setUint32(12, uncompressedSize >>> 0, true);
    await this._writeChunk(new Uint8Array(descriptor.buffer));

    this._entries.push({
      nameBytes,
      method,
      flags: generalPurposeBitFlag,
      crc: crc >>> 0,
      compressedSize: compressedSize >>> 0,
      uncompressedSize: uncompressedSize >>> 0,
      localHeaderOffset,
    });
  }

  async _writeCentralDirectoryHeader(entry) {
    const header = new DataView(new ArrayBuffer(46));
    header.setUint32(0, 0x02014b50, true);
    header.setUint16(4, 0x0014, true);
    header.setUint16(6, 0x0014, true);
    header.setUint16(8, entry.flags, true);
    header.setUint16(10, entry.method, true);
    header.setUint16(12, 0, true);
    header.setUint16(14, 0, true);
    header.setUint32(16, entry.crc >>> 0, true);
    header.setUint32(20, entry.compressedSize >>> 0, true);
    header.setUint32(24, entry.uncompressedSize >>> 0, true);
    header.setUint16(28, entry.nameBytes.length, true);
    header.setUint16(30, 0, true);
    header.setUint16(32, 0, true);
    header.setUint16(34, 0, true);
    header.setUint16(36, 0, true);
    header.setUint32(38, 0, true);
    header.setUint32(42, entry.localHeaderOffset >>> 0, true);

    await this._writeChunk(new Uint8Array(header.buffer));
    await this._writeChunk(entry.nameBytes);
  }

  async _writeEndOfCentralDirectory(summary) {
    const footer = new DataView(new ArrayBuffer(22));
    footer.setUint32(0, 0x06054b50, true);
    footer.setUint16(4, 0, true);
    footer.setUint16(6, 0, true);
    footer.setUint16(8, summary.entryCount, true);
    footer.setUint16(10, summary.entryCount, true);
    footer.setUint32(12, summary.centralDirectorySize >>> 0, true);
    footer.setUint32(16, summary.centralDirectoryOffset >>> 0, true);
    footer.setUint16(20, 0, true);
    await this._writeChunk(new Uint8Array(footer.buffer));
  }

  async _writeChunk(chunk) {
    const data = toUint8Array(chunk);
    this._queue.enqueue(data);
    this._offset += data.byteLength;
  }
}

module.exports = WhatwgZipWriter;
