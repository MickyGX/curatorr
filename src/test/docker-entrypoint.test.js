import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';

test('Docker entrypoint retains a Linux-compatible shebang on every platform', () => {
  const entrypoint = fs.readFileSync(new URL('../../docker-entrypoint.sh', import.meta.url), 'utf8');
  assert(entrypoint.startsWith('#!/bin/sh\n'), 'The Linux kernel must receive an LF-terminated interpreter path');
  assert(!entrypoint.includes('\r'), 'The executable shell script must use LF line endings');
});
