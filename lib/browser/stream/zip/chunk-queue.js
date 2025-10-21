'use strict';

class ChunkQueue {
  constructor() {
    this.items = [];
    this.waiters = [];
    this.closed = false;
    this.error = null;
  }

  enqueue(chunk) {
    if (this.closed) {
      throw new Error('Cannot enqueue chunk on a closed queue');
    }
    if (this.waiters.length) {
      const {resolve} = this.waiters.shift();
      resolve({value: chunk, done: false});
    } else {
      this.items.push(chunk);
    }
  }

  close() {
    if (this.closed) {
      return;
    }
    this.closed = true;
    while (this.waiters.length) {
      const {resolve} = this.waiters.shift();
      resolve({value: undefined, done: true});
    }
  }

  reject(error) {
    this.error = error;
    while (this.waiters.length) {
      const {reject} = this.waiters.shift();
      reject(error);
    }
  }

  next() {
    if (this.error) {
      return Promise.reject(this.error);
    }
    if (this.items.length) {
      return Promise.resolve({value: this.items.shift(), done: false});
    }
    if (this.closed) {
      return Promise.resolve({value: undefined, done: true});
    }
    return new Promise((resolve, reject) => {
      this.waiters.push({resolve, reject});
    });
  }
}

module.exports = ChunkQueue;
