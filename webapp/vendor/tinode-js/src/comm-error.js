/**
 * @file Throwable error with numeric error code.
 *
 * @copyright 2015-2023 Tinode LLC.
 */
'use strict';

/**
 * Throwable error with a numeric error code, as returned by the server.
 * @class CommError
 * @extends Error
 * @memberof Tinode
 *
 * @param {string} message - Human-readable error description.
 * @param {number} code - Numeric error code (mirrors HTTP status codes).
 */
export default class CommError extends Error {
  static isAttachRequired(err) {
    return err.code === 409 && err.params?.what !== 'cmid' && err.params?.what !== 'instance' && /must attach first/i.test(err.text || err.message);
  }

  static isDefiniteFailure(err) {
    return !err.transport && err.code >= 400 && err.code < 500 && err.code !== 429 &&
      !CommError.isAttachRequired(err);
  }

  constructor(message, code, params) {
    super(`${message} (${code})`);
    this.name = 'CommError';
    this.code = code;
    this.text = message;
    this.params = params;
  }
}
